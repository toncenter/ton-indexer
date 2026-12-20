#!/usr/bin/env python3
"""Capture webhook candidates from standalone or hot + state with psycopg 3."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path

import psycopg


EMPTY_HASH = "lqKW0iTyhcZ77pPDD4owkVfw2qNdxbh+QQt4YwoJz8c="
EMPTY_BOC = "te6cckEBAQEAAgAAAEysuc0="


def snapshot(stack, dsn, role):
    db = stack.enter_context(psycopg.connect(dsn, connect_timeout=10, application_name="ton-webhooks-capture"))
    db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    db.execute("SET LOCAL statement_timeout = '30s'")
    db.execute("SET LOCAL lock_timeout = '2s'")
    if db.execute("SELECT major, minor, role FROM ton_db_version WHERE id=1").fetchone() != (1, 4, role):
        raise RuntimeError(f"expected a 1.4 {role} database")
    return db


def payloads(history, state, candidates):
    # Keep the checked-in fixture format, including missing intermediate states.
    result = {}
    wallets = set()
    contents = set()
    for candidate in candidates:
        for name in ("receiver", "sender"):
            tx = candidate[name]
            if tx:
                wallets.add(tx["account"])
                for side in ("before", "after"):
                    fields = {field: tx[f"account_state_{field}_{side}"] for field in
                              ("hash", "balance", "balance_extra_currencies", "status",
                               "frozen_hash", "data_hash", "code_hash")}
                    key = f"ton-index:v1:account_states:{fields['hash']}:payload"
                    fields["account_status"] = fields.pop("status")
                    fields["account"] = tx["account"]
                    if fields["account_status"] is not None:
                        fields["balance"] = str(fields["balance"])
                        result[key] = fields
                    else:
                        result.setdefault(key, None)
            for message in candidate[name + "_messages"] or []:
                for field in ("body_hash", "init_state_hash"):
                    if message[field]:
                        contents.add((message["mc_seqno"], message[field]))

    for address in wallets:
        result[f"ton-index:v1:jetton_wallets:{address}:payload"] = None
    for address, wallet in state.execute(
        "SELECT address::text, to_jsonb(w) FROM jetton_wallets w WHERE address=ANY(%s::text[]::tonaddr[])",
        (list(wallets),),
    ):
        result[f"ton-index:v1:jetton_wallets:{address}:payload"] = wallet

    if contents:
        heights, hashes = zip(*contents)
        for h in hashes:
            result[f"ton-index:v1:message_contents:{h}:payload"] = None
        if history is state:
            rows = history.execute("SELECT hash::text,body::text FROM message_contents WHERE hash=ANY(%s::text[]::tonhash[])",
                                   (list(hashes),))
        else:
            rows = history.execute("""SELECT m.hash::text,m.body::text FROM message_contents_hot m
                JOIN unnest(%s::int[],%s::text[]::tonhash[]) AS c(mc_seqno, hash) USING (mc_seqno, hash)
                WHERE m.mc_seqno BETWEEN %s AND %s""", (list(heights), list(hashes), min(heights), max(heights)))
        for h, body in rows:
            result[f"ton-index:v1:message_contents:{h}:payload"] = {"hash": h, "body": body}
        if EMPTY_HASH in hashes:
            result[f"ton-index:v1:message_contents:{EMPTY_HASH}:payload"] = {"hash": EMPTY_HASH, "body": EMPTY_BOC}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for raw diagnostic data")
    parser.add_argument("--window-blocks", type=int, default=1000)
    parser.add_argument("--candidate-limit", type=int, default=1500)
    args = parser.parse_args()
    if not 1 <= args.window_blocks <= 10000 or not 1 <= args.candidate_limit <= 5000:
        parser.error("window must be 1..10000 blocks and candidate limit must be 1..5000")

    with ExitStack() as stack:
        dsn = os.getenv("STATE_PG")
        history = snapshot(stack, "", "hot" if dsn else "standalone")
        state = snapshot(stack, dsn, "state") if dsn else history
        watermark = state.execute("SELECT value FROM _ton_state_watermark WHERE id=1").fetchone()
        split = history.execute("SELECT seqno FROM _ton_hot_cold_split WHERE id=1").fetchone() if dsn else None
        first = split or history.execute("SELECT seqno FROM blocks WHERE workchain=-1 ORDER BY seqno LIMIT 1").fetchone()
        if not watermark or not first:
            raise RuntimeError("state watermark or history missing")
        query = Path(__file__).with_suffix(".sql").read_text()
        capture, = history.execute(query, dict(watermark=watermark[0], earliest=first[0],
                                               window_blocks=args.window_blocks, candidate_limit=args.candidate_limit)).fetchone()
        if not capture["bounds"] or capture["bounds"]["head"] < first[0]:
            raise RuntimeError("no finalized blocks covered by state")
        data = payloads(history, state, capture["candidates"])

    summary = {
        "bounds": capture["bounds"], "candidates": len(capture["candidates"]), "payloads": len(data),
        "missing_by_table": {}, "note": "Diagnostic evidence only. Missing values are preserved.",
    }
    missing = summary["missing_by_table"]
    for key, value in data.items():
        if value is None:
            table = key.split(":")[2]
            missing[table] = missing.get(table, 0) + 1
    args.output.mkdir(parents=True, exist_ok=False)
    for name, payload in (("capture", capture), ("payloads", data), ("summary", summary)):
        (args.output / f"{name}.json").write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
