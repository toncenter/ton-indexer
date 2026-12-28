"""Compare two isolated archive loads of exactly the reference interval."""
import base64
from collections import Counter
from hashlib import sha256
import json
import os
import subprocess

ZERO_HASH = base64.b64encode(bytes(32)).decode()
EMPTY = base64.b64encode(sha256(b"\x00\x00").digest()).decode()
REFERENCE = (os.environ["REFERENCE_DB"], os.environ["REFERENCE_PORT"])
COLD = (os.environ["PGDATABASE"], os.environ["PGPORT"])


def query(db, sql):
    result = subprocess.run(["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db[0], "-p", db[1],
                             "-c", sql], check=True, capture_output=True, text=True)
    return result.stdout.splitlines()


def read(db, table):
    return [json.loads(line) for line in query(db, f"SELECT to_jsonb(t) FROM {table} t")]


def compare(table, left, right):
    def rows(values):
        return Counter(json.dumps(v, sort_keys=True) for v in values)

    old, new = rows(left), rows(right)
    if old != new:
        raise AssertionError(f"{table}: missing {sum((old-new).values())}, extra {sum((new-old).values())}"
                             f"\n{next(iter(old-new), '')[:500]}\n{next(iter(new-old), '')[:500]}")
    print(table, len(right))


def restore_currencies(row, field, present=True):
    if present and row[field] is None:
        row[field] = {}


def restore_transaction(tx):
    if tx["compute_skipped"] is False:
        for field in ("compute_vm_init_state_hash", "compute_vm_final_state_hash"):
            if tx[field] is None:
                tx[field] = ZERO_HASH
    restore_currencies(tx, "total_fees_extra_currencies")
    restore_currencies(tx, "credit_extra_currencies", tx["credit"] is not None)
    for side in ("before", "after"):
        known = tx[f"account_state_status_{side}"] is not None
        restore_currencies(tx, f"account_state_balance_extra_currencies_{side}", known)


def check_states(transactions):
    # v1.3 stored one post-state per changed account per shard-block. Check
    # both sides whenever their hash exists there, including earlier blocks.
    states = {row["hash"]: row for row in read(REFERENCE, "account_states")}
    names = ("balance", "balance_extra_currencies", "status", "frozen_hash", "data_hash", "code_hash")
    missing = {"before": Counter(), "after": Counter()}
    hits = Counter()
    observed = set()
    for tx in transactions:
        for side in missing:
            h = tx[f"account_state_hash_{side}"]
            values = {k: tx.pop(f"account_state_{k}_{side}") for k in names}
            assert h
            if h in states:
                ref = states[h]
                assert tx["account"] == ref["account"]
                assert values == {k: ref["account_status" if k == "status" else k] for k in names}, h
                observed.add(h)
                hits[side] += 1
            if values["status"] is None:
                assert all(value is None for value in values.values())
                key = (tx["account"], tx["block_shard"], tx["block_seqno"], h,
                       tx["prev_trans_lt"] if side == "before" else tx["lt"])
                missing[side][key] += 1
            else:
                assert values["balance"] is not None and values["balance_extra_currencies"] is not None
                assert values["status"] == tx["orig_status" if side == "before" else "end_status"]
    assert observed == states.keys()
    assert missing["before"] == missing["after"]
    print("state matches", dict(hits), "missing intermediate pairs", sum(missing["before"].values()))


def check_action_accounts():
    # Include multiplicity and verify the full key and both sorting axes.
    assert query(COLD, """
        WITH expected AS (
            SELECT a.trace_id, action_id, trace_mc_seqno_end, account, type,
                   trace_end_lt, a.end_lt, trace_end_utime, a.end_utime, account = t.root_account
            FROM actions a LEFT JOIN traces t ON t.trace_id=a.trace_id AND t.mc_seqno_end=a.trace_mc_seqno_end
            CROSS JOIN unnest(a.accounts) AS u(account)
        ), actual AS (
            SELECT trace_id, action_id, trace_mc_seqno_end, account, type,
                   trace_end_lt, action_end_lt, trace_end_utime, action_end_utime, is_trace_initiator FROM action_accounts
        )
        (TABLE expected EXCEPT ALL TABLE actual) UNION ALL (TABLE actual EXCEPT ALL TABLE expected)
        LIMIT 1""") == []
    assert query(COLD, """
        SELECT action_id FROM actions a WHERE accounts IS DISTINCT FROM
            ARRAY(SELECT addr FROM unnest(a.accounts) AS addr GROUP BY addr ORDER BY addr::text COLLATE "C")
        LIMIT 1""") == []


def compare_classification():
    check_action_accounts()
    for table in ("actions", "action_accounts"):
        left, right = read(REFERENCE, table), read(COLD, table)
        for row in right:
            if table == "actions":
                row.pop("accounts")
            else:
                row.pop("type")
                row.pop("is_trace_initiator")
        if table == "actions":
            for action in right:
                restore_currencies(action, "value_extra_currencies")
            columns = set(right[0]) if right else set()
            assert len(columns) == 30 and all(row["payload"] for row in right)
            assert all(k.endswith("_data") or k == "extra" for k in set(left[0]) - columns)
            left = [{k: row[k] for k in columns} for row in left]
            compare("unknown", [a for a in left if a["type"] == "unknown"],
                    [a for a in right if a["type"] == "unknown"])
        compare(table, left, right)
    assert not read(COLD, "_classifier_tasks")


def compare_live(mch):
    # Live can commit past B before the test stops it. Compare only the
    # completed interval against an uninterrupted 1.4 archive.
    control = (os.environ["LIVE_CONTROL_DB"], os.getenv("LIVE_CONTROL_PORT", COLD[1]))
    bounds = (int(os.environ["A"]), int(os.environ["B"]))
    keys = {"blocks": "mc_block_seqno", "transactions": "mc_block_seqno",
            "messages": "mc_seqno", "traces": "mc_seqno_end", "dns_auction_events": "mc_seqno",
            "validator_events": "mc_seqno", "validator_round_results": "unfreeze_mc_seqno",
            "validator_cycles": "source_mc_seqno", "validator_cycle_members": "source_mc_seqno"}
    if mch:
        keys.update(actions="trace_mc_seqno_end", action_accounts="trace_mc_seqno_end")
    for table, column in keys.items():
        sql = f"SELECT to_jsonb(t) FROM {table} t WHERE {column} BETWEEN {bounds[0]} AND {bounds[1]}"
        compare(table, [json.loads(line) for line in query(control, sql)],
                [json.loads(line) for line in query(COLD, sql)])
    # A snapshot overwritten beyond B cannot be reconstructed by filtering its source.
    interval = "SELECT min(seqno), max(seqno) FROM blocks WHERE workchain=-1"
    if all(query(db, interval) == [f"{bounds[0]}|{bounds[1]}"] for db in (control, COLD)):
        for table in ("validator_elections", "validator_election_participants", "validator_complaints"):
            compare(table, read(control, table), read(COLD, table))


def main():
    for table in ("blocks", "shard_state", "transactions", "messages", "message_contents", "traces",
                  "jetton_transfers", "jetton_burns", "nft_transfers", "jetton_wallet_states", "nft_item_states",
                  "nominator_pool_events", "nominator_pool_validator_events", "validator_events",
                  "validator_elections", "validator_election_participants", "validator_cycles",
                  "validator_cycle_members", "validator_complaints", "validator_round_results", "pq_key_publications"):
        left, right = read(REFERENCE, table), read(COLD, table)
        if table.startswith("validator_"):
            if control := os.environ.get("COLD_CONTROL_DB"):
                compare("v1.4 " + table, read((control, COLD[1]), table), right)
            for row in left:
                for field in ("validator_pubkey", "adnl_addr", "complaint_hash", "vset_id", "vset_hash"):
                    if value := row.get(field):
                        row[field] = base64.b64encode(bytes.fromhex(value)).decode()
        if table == "blocks":
            seqnos = sorted(b["seqno"] for b in right if b["workchain"] == -1)
            assert seqnos == list(range(int(os.environ["A"]), int(os.environ["B"]) + 1))
        elif table == "transactions":
            # In v1.3 most pre-states predate the interval. Compare these
            # new fields against a separate cold run as well.
            if control := os.environ.get("COLD_CONTROL_DB"):
                compare("dns_auction_events", read((control, COLD[1]), "dns_auction_events"), read(COLD, "dns_auction_events"))
                compare("all transaction fields", read((control, COLD[1]), table), right)
            for tx in right:
                restore_transaction(tx)
            check_states(right)
        elif table == "traces":
            assert query(COLD, """
                SELECT t.trace_id FROM traces t WHERE NOT EXISTS (
                    SELECT FROM transactions tx WHERE tx.hash=t.trace_id AND tx.account=t.root_account
                        AND tx.mc_block_seqno=t.mc_seqno_start
                ) LIMIT 1""") == []
            for t in right:
                t.pop("root_account")
            left = [t for t in left if t.pop("state") == "complete"]
            for t in left:
                t["tx_count"], t["msg_count"] = t.pop("nodes_"), t.pop("edges_")
                t.pop("pending_edges_")
                t.pop("classification_state")
        elif table == "messages":
            for msg in right:
                restore_currencies(msg, "value_extra_currencies", msg["value"] is not None)
            hashes = {m[k] for m in right for k in ("body_hash", "init_state_hash") if m[k]}
            print("init_state references", sum(m["init_state_hash"] is not None for m in right))
        elif table == "message_contents":
            left = [r for r in left if r["hash"] != EMPTY]
            assert {r["hash"] for r in right} == hashes - {EMPTY}
        compare(table, left, right)
    assert not read(COLD, "_ton_indexer_progress")
    if os.environ.get("MCH") == "1":
        compare_classification()
    else:
        for table in ("actions", "action_accounts"):
            assert not read(COLD, table), table
    assert query(COLD, "SELECT leader_worker_id FROM _ton_indexer_leader") == ["none"]
    defaults = query(COLD, "SELECT oid::regclass FROM pg_class WHERE relispartition "
                           "AND relname LIKE '%_default' AND relkind='r'")
    for name in defaults:
        assert query(COLD, f"SELECT count(*) FROM {name}") == ["0"], name


if __name__ == "__main__":
    main()
