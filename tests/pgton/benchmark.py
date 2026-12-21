"""Reproducible pgton measurements. Only run synthetic writes inside run.sh."""
import argparse
import json
from pathlib import Path
from statistics import median
import time

import psycopg


def scalar(db, sql, args=None):
    return db.execute(sql, args).fetchone()[0]


def elapsed(db, sql):
    start = time.perf_counter()
    db.execute(sql)
    return round((time.perf_counter() - start) * 1000, 3)


def explain(db, sql, serialize="NONE"):
    return scalar(db, f"EXPLAIN (ANALYZE, BUFFERS OFF, SERIALIZE {serialize}, FORMAT JSON) {sql}")[0]


def settings(db):
    return dict(db.execute("""
        SELECT name, current_setting(name) FROM pg_settings WHERE name IN
        ('server_version','jit','work_mem','maintenance_work_mem','shared_buffers','max_wal_size',
         'max_parallel_workers_per_gather','max_parallel_maintenance_workers','wal_level','fsync')
    """))


def measure(db, queries, record, *, load=None):
    for i in range(5):
        for fmt in (("binary", "text") if i % 2 else ("text", "binary")):
            row = load(fmt) if load else {}
            for label, query in queries.items():
                result = explain(db, query, fmt)
                row[label + "_rows"] = int(result["Plan"]["Actual Rows"])
                row[label + "_ms"] = result["Serialization"]["Time"]
                row[label + "_kib"] = result["Serialization"]["Output Volume"]
            if i:
                record[fmt].append(row)
            print("warmup" if not i else i, fmt, row, flush=True)


def save(record, output):
    record["median"] = {
        fmt: {k: median(row[k] for row in record[fmt]) for k in record[fmt][0]}
        for fmt in ("text", "binary")
    }
    with output.open("x") as f:
        json.dump(record, f, indent=2)
        f.write("\n")
    print("median", record["median"])


def benchmark(db, rows, image, version, gaps, output):
    db.execute("SET jit=off; SET max_parallel_workers_per_gather=0; SET max_parallel_maintenance_workers=0")
    db.execute("SET work_mem='128MB'; SET maintenance_work_mem='128MB'")
    db.execute("""CREATE TABLE bench(i integer, h tonhash, a tonaddr, b tonbytes)
                  WITH (autovacuum_enabled=false)""")
    # A repeatable distribution with 40% distinct hashes, 10% distinct addresses and 256-byte bodies.
    db.execute(f"""
        INSERT INTO bench
        SELECT i, encode(sha256(int8send(i % {rows * 2 // 5})), 'hex')::tonhash,
               ((CASE WHEN i%100=0 THEN '-1:' ELSE '0:' END) ||
                encode(sha256(int8send(i % {rows // 10})), 'hex'))::tonaddr,
               replace(encode(decode(repeat(encode(sha256(int8send(i)), 'hex'),8),'hex'),'base64'),chr(10),'')::tonbytes
        FROM generate_series(1,{rows}) g(i)
    """)
    for fmt in ("text", "binary"):
        db.execute(f"COPY bench TO '/tmp/bench.{fmt}' (FORMAT {fmt})")
    record = dict(rows=rows, image=image, pgton=version, settings=settings(db), gaps=gaps, text=[], binary=[])
    signature = """
        SELECT count(*), sum(tonhash_hash_extended(h,i)::numeric),
               sum(tonaddr_hash_extended(a,i)::numeric), sum(tonbytes_hash_extended(b,i)::numeric)
        FROM bench
    """
    reference = db.execute(signature).fetchone()
    db.execute("CHECKPOINT")

    def load(fmt):
        db.execute("TRUNCATE bench")
        start = scalar(db, "SELECT pg_current_wal_insert_lsn()")
        stats = {"copy_ms": elapsed(db, f"COPY bench FROM '/tmp/bench.{fmt}' (FORMAT {fmt})")}
        stats["copy_wal_bytes"] = scalar(db, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),%s)::bigint", (start,))
        stats["copy_bytes"] = scalar(db, f"SELECT size FROM pg_stat_file('/tmp/bench.{fmt}')")
        stats["table_bytes"] = scalar(db, "SELECT pg_table_size('bench')")
        assert db.execute(signature).fetchone() == reference
        db.execute("ANALYZE bench")
        stats["hash_ms"] = explain(db, """
            SELECT sum(tonhash_hash(h)),sum(tonaddr_hash(a)),sum(tonbytes_hash(b)) FROM bench
        """)["Execution Time"]
        stats["compare_ms"] = explain(db, """
            SELECT count(*) FILTER (WHERE a < ('0:'||repeat('8',64))::tonaddr),
                   count(*) FILTER (WHERE h < repeat('8',64)::tonhash) FROM bench
        """)["Execution Time"]
        for col in ("h", "a"):
            plan = explain(db, f"SELECT {col} FROM bench ORDER BY {col}")
            assert plan["Plan"]["Node Type"] == "Sort"
            stats[col + "_sort_ms"] = plan["Execution Time"]
            stats[col + "_index_ms"] = elapsed(db, f"CREATE INDEX bench_idx ON bench({col})")
            stats[col + "_index_bytes"] = scalar(db, "SELECT pg_relation_size('bench_idx')")
            db.execute("DROP INDEX bench_idx")
        return stats

    measure(db, {"serialize": "SELECT h,a,b FROM bench"}, record, load=load)
    save(record, output)


def mainnet(output):
    # Only a fixed reference database can be used for comparisons across implementations.
    with psycopg.connect() as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        db.execute("SET LOCAL jit=off; SET LOCAL max_parallel_workers_per_gather=0")
        version = scalar(db, "SELECT extversion FROM pg_extension WHERE extname='pgton'")
        blocks = db.execute("""
            SELECT count(*),min(seqno),max(seqno),md5(string_agg(root_hash::text,',' ORDER BY seqno))
            FROM blocks WHERE workchain=-1
        """).fetchone()
        if blocks != (20000, 111856200, 111876199, "747d5c0d702832544337582215076a5b"):
            raise ValueError("unexpected reference MC blocks")
        record = dict(blocks=blocks, pgton=version, settings=settings(db), text=[], binary=[])
        measure(db, {"messages": "SELECT hash,body FROM message_contents",
                     "accounts": "SELECT account,code_hash,data_hash FROM latest_account_states"}, record)
        if any((row["messages_rows"], row["accounts_rows"]) != (270698, 93755)
               for fmt in ("text", "binary") for row in record[fmt]):
            raise ValueError("unexpected reference row counts")
        save(record, output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mainnet", type=Path, required=True, metavar="OUTPUT")
    mainnet(parser.parse_args().mainnet)
