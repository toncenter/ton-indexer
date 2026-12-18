"""Cross-check state at B by natural keys, including payloads and heights."""
import json
import os
import re
import subprocess
import sys


prefix = sys.argv[1]
if not re.fullmatch("[a-z][a-z0-9_]{0,32}", prefix):
    raise ValueError("invalid scratch database prefix")
a, b = int(os.environ["A"]), int(os.environ["B"])


def sql(suffix, query):
    return subprocess.check_output(["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", prefix + "_" + suffix,
                                    "-c", query], text=True).splitlines()


def rows(db, table):
    result = {}
    for raw in sql(db, f"SELECT to_jsonb(t)-'id' FROM {table} t"):
        row = json.loads(raw)
        if table == "vesting_whitelist":
            key = (row["vesting_contract_address"], row["wallet_address"])
        elif table == "latest_account_states":
            key = row["account"]
        elif table in ("account_codes", "contract_methods"):
            key = row["code_hash"]
        elif table in ("dns_entries", "dns_wallet_writers"):
            key = row["nft_item_address"]
        else:
            key = row["address"]
        assert key not in result, (table, key)
        result[key] = row
    return result


def compare(table, left, right):
    assert left.keys() == right.keys(), (table, len(left), len(right), list(left.keys() ^ right.keys())[:5])
    for key, row in left.items():
        assert row == right[key], (table, key, [k for k in row if row[k] != right[key].get(k)])


# An independent source for row versions. Matching all three schedules
# would not detect a height bug shared by all of them.
archive = subprocess.check_output(
    ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-p", os.environ["ARCHIVE_PORT"], "-d", os.environ["ARCHIVE_DB"],
     "-c", f"""SELECT account::text, max(mc_block_seqno) FROM transactions
                WHERE mc_block_seqno > {a} AND mc_block_seqno <= {b} GROUP BY account"""], text=True)
heights = {key: int(mc) for key, mc in (line.split("|") for line in archive.splitlines())}
assert sql("single", "SELECT height FROM test_commits ORDER BY height") == [str(i) for i in range(a + 1, b + 1)]
assert sql("batch", "SELECT height FROM test_commits") == [str(b)]
tables = ("latest_account_states", "account_codes", "contract_methods", "jetton_masters", "jetton_wallets",
          "nft_collections", "nft_items", "dns_entries", "getgems_nft_sales", "getgems_nft_auctions",
          "multisig", "multisig_orders", "vesting_contracts", "vesting_whitelist", "telemint_nft_items",
          "dex_pools", "nominator_pools", "dns_wallet_writers")
for table in tables:
    live = rows("single", table)
    for db in ("batch", "random"):
        compare(table, live, rows(db, table))
    print(table, len(live))
    if table == "dns_wallet_writers":
        continue  # authors are historical, verified separately by the writer integration test
    if table not in ("account_codes", "contract_methods"):
        for key, row in live.items():
            address = key[0] if table == "vesting_whitelist" else key
            assert row["source_mc_seqno"] == heights[address], (table, key, row["source_mc_seqno"], heights[address])
    snapshot = rows("final", table)
    if table in ("account_codes", "contract_methods"):
        # Append-only dictionaries can also contain code that disappeared before B.
        live = {key: value for key, value in live.items() if key in snapshot}
    for group in (live, snapshot):
        for row in group.values():
            row.pop("source_mc_seqno", None)
            if table == "latest_account_states":
                row.pop("timestamp")  # shard snapshot time vs last change
    compare(table, live, snapshot)
print("All batch schedules and reconstructible rows at the final snapshot match")
