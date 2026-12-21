"""Compare preformatted COPY streams on an isolated replay of the mainnet snapshot."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
from statistics import median
from time import perf_counter

import psycopg

from benchmark import scalar, settings
from storage import MC


def copy_out(db, query, fmt):
    with db.cursor().copy(f"COPY ({query}) TO STDOUT (FORMAT {fmt})") as stream:
        return b"".join(stream)


def compare(db, table, columns, key):
    db.execute(f"CREATE TEMP TABLE staging AS SELECT {columns} FROM {table} WITH NO DATA")
    data = {fmt: copy_out(db, f"SELECT {columns} FROM {table} ORDER BY {key}", fmt)
            for fmt in ("text", "binary")}
    results = {fmt: dict(bytes=len(buf), ms=[]) for fmt, buf in data.items()}
    for i in range(5):
        for fmt in (("binary", "text") if i % 2 else ("text", "binary")):
            db.execute("TRUNCATE pg_temp.staging")
            buf = memoryview(data[fmt])
            start = perf_counter()
            with db.cursor().copy(f"COPY pg_temp.staging FROM STDIN (FORMAT {fmt})") as stream:
                for pos in range(0, len(buf), 65536):
                    stream.write(buf[pos:pos + 65536])
            elapsed = (perf_counter() - start) * 1000
            if i:
                results[fmt]["ms"].append(elapsed)
            if i in (0, 4):
                actual = copy_out(db, f"SELECT * FROM pg_temp.staging ORDER BY {key}", "binary")
                if actual != data["binary"]:
                    raise ValueError(f"roundtrip mismatch for {table} {fmt}")
    for result in results.values():
        result["median_ms"] = median(result["ms"])
    results["rows"] = scalar(db, "SELECT count(*) FROM pg_temp.staging")
    results["sha256"] = sha256(data["binary"]).hexdigest()
    db.execute("DROP TABLE pg_temp.staging")
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    with psycopg.connect() as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        db.execute("SET LOCAL jit=off; SET LOCAL max_parallel_workers_per_gather=0")
        if db.execute("""
            SELECT count(*),min(seqno),max(seqno),md5(string_agg(root_hash::text,',' ORDER BY seqno))
            FROM blocks WHERE workchain=-1
        """).fetchone() != MC:
            raise ValueError("unexpected reference MC blocks")
        result = dict(settings=settings(db))
        result["message_contents"] = compare(db, "message_contents", "hash,body", "hash")
        result["account_codes"] = compare(db, "account_codes", "code_hash,code_boc", "code_hash")
        result["latest_account_states"] = compare(db, "latest_account_states", """
            source_mc_seqno,account,hash,balance,balance_extra_currencies,account_status,timestamp,
            last_trans_hash,last_trans_lt,frozen_hash,data_hash,code_hash,data_boc
        """, "account")
    with args.output.open("x") as f:
        json.dump(result, f, indent=2)
        f.write("\n")
