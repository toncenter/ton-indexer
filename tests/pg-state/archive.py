"""Compare an end-of-range snapshot with the corresponding v1.3 archive worker."""
import json
import os
import subprocess
import sys


def read(reference, table, key="address"):
    db, port = (("REFERENCE_DB", "REFERENCE_PORT") if reference else ("PGDATABASE", "PGPORT"))
    sql = f"SELECT to_jsonb(t) FROM {table} t"
    if not reference and table == "latest_account_states":
        sql = """SELECT to_jsonb(t) || jsonb_build_object('code_boc', c.code_boc)
                 FROM latest_account_states t LEFT JOIN account_codes c USING (code_hash)"""
    rows = subprocess.check_output(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
                                    "-p", os.environ[port], "-d", os.environ[db], "-c", sql], text=True)
    result = {}
    for row in map(json.loads, rows.splitlines()):
        row.pop("id", None)
        if reference and row.pop("destroyed", False):
            continue
        if not reference and table != "contract_methods":
            assert row.pop("source_mc_seqno") == int(os.environ["B"])
        if table == "jetton_wallets":
            for field in list(row):
                if field.startswith("mintless_"):
                    del row[field]
        if not reference and table == "latest_account_states" and row["balance_extra_currencies"] is None:
            row["balance_extra_currencies"] = {}
        if reference and table == "latest_account_states":
            row.pop("timestamp")
            if row["account_status"] == "nonexist":
                continue
        assert row[key] not in result
        result[row[key]] = row
    return result


for table, key in [("latest_account_states", "account"), ("contract_methods", "code_hash"),
                   ("jetton_wallets", "address"), ("jetton_masters", "address"),
                   ("nft_items", "address"), ("nft_collections", "address"),
                   ("dns_entries", "nft_item_address"), ("getgems_nft_sales", "address"),
                   ("getgems_nft_auctions", "address")]:
    if "--interfaces-only" in sys.argv and table in ("latest_account_states", "contract_methods"):
        continue
    expected, actual = read(True, table, key), read(False, table, key)
    assert expected.keys() == actual.keys(), (table, len(expected), len(actual))
    for address, row in expected.items():
        if actual[address] != row:
            fields = [f for f in row.keys() | actual[address].keys() if row.get(f) != actual[address].get(f)]
            raise AssertionError((table, address, fields, row.keys() ^ actual[address].keys()))
    print(table, len(actual))
