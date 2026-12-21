"""Replay the fixed mainnet sample on a private PostgreSQL 18 server."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
from statistics import median

import psycopg

from benchmark import mainnet, scalar, settings

TABLES = ("message_contents", "account_codes", "latest_account_states", "transactions", "messages")
MC = (20000, 111856200, 111876199, "747d5c0d702832544337582215076a5b")


# COPY FROM can fill gaps on earlier pages. Verify in key order on both sides.
KEYS = {"message_contents": "hash", "account_codes": "code_hash", "latest_account_states": "account",
        "transactions": "hash,lt,mc_block_seqno", "messages": "tx_hash,tx_lt,msg_hash,direction,mc_seqno",
        "blocks": "seqno"}


def export(directory):
    directory.mkdir(mode=0o700)
    with psycopg.connect() as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        blocks = db.execute("""
            SELECT count(*),min(seqno),max(seqno),md5(string_agg(root_hash::text,',' ORDER BY seqno))
            FROM blocks WHERE workchain=-1
        """).fetchone()
        if blocks != MC:
            raise ValueError("unexpected MC range")
        enums = db.execute("""
            SELECT format('CREATE TYPE %I AS ENUM (%s)',t.typname,
                          string_agg(quote_literal(enumlabel),',' ORDER BY enumsortorder))
            FROM pg_type t JOIN pg_enum e ON e.enumtypid=t.oid
            WHERE t.typnamespace='public'::regnamespace GROUP BY t.typname
        """).fetchall()
        data = dict(blocks=blocks, enums=[ddl for ddl, in enums], tables={})
        for name in (*TABLES, "blocks"):
            if name == "blocks":
                columns = "workchain int, seqno int, root_hash tonhash"
                query = "SELECT workchain,seqno,root_hash FROM blocks WHERE workchain=-1"
                indexes = []
            else:
                columns = scalar(db, """
                    SELECT string_agg(format('%%I %%s',attname,format_type(atttypid,atttypmod)),','
                                      ORDER BY attnum)
                    FROM pg_attribute WHERE attrelid=%s::regclass AND attnum>0 AND NOT attisdropped
                """, (name,))
                indexes = [ddl.replace(" ON ONLY ", " ON ") for ddl, in db.execute("""
                    SELECT indexdef FROM pg_indexes WHERE schemaname='public' AND tablename=%s ORDER BY indexname
                """, (name,))]
                query = f"SELECT * FROM {name}"
            digest = sha256()
            with (directory / name).open("xb") as out, db.cursor().copy(
                    f"COPY ({query} ORDER BY {KEYS[name]}) TO STDOUT (FORMAT binary)") as copy:
                for chunk in copy:
                    out.write(chunk)
                    digest.update(chunk)
            data["tables"][name] = dict(columns=columns, indexes=indexes, digest=digest.hexdigest())
            print(name, (directory / name).stat().st_size, flush=True)
        (directory / "schema.json").write_text(json.dumps(data, indent=2))


def replay(db, directory, report):
    data = json.loads((directory / "schema.json").read_text())
    if tuple(data["blocks"]) != MC:
        raise ValueError("unexpected snapshot")
    db.execute("CREATE EXTENSION pgton")
    db.execute("SET synchronize_seqscans=off; SET jit=off; SET max_parallel_workers_per_gather=0; SET max_parallel_maintenance_workers=0")
    for ddl in data["enums"]:
        db.execute(ddl)
    report["pgton"] = scalar(db, "SELECT extversion FROM pg_extension WHERE extname='pgton'")
    report["settings"] = settings(db)
    report["tables"] = {}
    for name, table in data["tables"].items():
        db.execute(f"CREATE TABLE {name} ({table['columns']}) WITH (autovacuum_enabled=false)")
        with (directory / name).open("rb") as src, db.cursor().copy(f"COPY {name} FROM STDIN (FORMAT binary)") as copy:
            while chunk := src.read(1 << 20):
                copy.write(chunk)
        digest = sha256()
        with db.cursor().copy(f"COPY (SELECT * FROM {name} ORDER BY {KEYS[name]}) TO STDOUT (FORMAT binary)") as copy:
            for chunk in copy:
                digest.update(chunk)
        if digest.hexdigest() != table["digest"]:
            raise ValueError(f"{name} binary COPY mismatch")
        for ddl in table["indexes"]:
            db.execute(ddl)
        db.execute(f"VACUUM ANALYZE {name}")
        rows, width, size, indexes = db.execute(f"""
            SELECT count(*),avg(pg_column_size(t))::float8,pg_table_size('{name}'),pg_indexes_size('{name}')
            FROM {name} t
        """).fetchone()
        report["tables"][name] = dict(rows=rows, width=width, size=size, indexes=indexes,
                                      digest=table["digest"])
        print(name, rows, width, size, indexes, flush=True)
    report["address_bytes"] = db.execute("""
        SELECT min(pg_column_size(account)),max(pg_column_size(account)) FROM latest_account_states
    """).fetchone()


def toast(db, report):
    # The same large account, contract and message BOCs in both variants.
    db.execute("""
        CREATE TEMP TABLE bodies AS SELECT * FROM (
            SELECT body AS b FROM message_contents UNION ALL
            SELECT data_boc FROM latest_account_states UNION ALL SELECT code_boc FROM account_codes
        ) s WHERE octet_length(tonbytes_send(b)) >= 2048
    """)
    for mode in ("extended", "external"):
        db.execute(f"CREATE TABLE {mode}(b tonbytes) WITH (autovacuum_enabled=false)")
        db.execute(f"ALTER TABLE {mode} ALTER COLUMN b SET STORAGE {mode}")
        # An existing compressed datum would stay compressed even in an EXTERNAL column.
        db.execute(f"INSERT INTO {mode} SELECT b::text::tonbytes FROM bodies")
        db.execute(f"VACUUM ANALYZE {mode}")
        rows, size, compressed = db.execute(f"""
            SELECT count(*),pg_table_size('{mode}'),count(pg_column_compression(b)) FROM {mode}
        """).fetchone()
        if mode == "external" and compressed:
            raise ValueError("EXTERNAL received pre-compressed data")
        report[mode] = dict(rows=rows, size=size, compressed=compressed, samples=[])
    # Linux reports scheduled nanoseconds for this backend. Use only on the isolated test server.
    def cpu_ns():
        return scalar(db, "SELECT split_part(pg_read_file('/proc/self/schedstat',0,256),' ',1)::bigint")

    for i in range(5):
        for mode in (("external", "extended") if i % 2 else ("extended", "external")):
            row = {}
            for key, expr in (("read", "tonbytes_send(b)"), ("different_size", "b=''::tonbytes")):
                start = cpu_ns()
                plan = scalar(db, f"""EXPLAIN (ANALYZE, TIMING OFF, BUFFERS, FORMAT JSON)
                                    SELECT sum(pg_column_size({expr})) FROM {mode}""")[0]
                row[key + "_cpu_ms"] = (cpu_ns() - start) / 1e6
                row[key + "_ms"] = plan["Execution Time"]
                row[key + "_buffers"] = sum(plan["Plan"][k] for k in ("Shared Hit Blocks", "Shared Read Blocks"))
            if i:
                report[mode]["samples"].append(row)
    for mode in ("extended", "external"):
        samples = report[mode]["samples"]
        report[mode]["median"] = {k: median(s[k] for s in samples) for k in samples[0]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--replay", type=Path, metavar="RESULT_DIR")
    args = parser.parse_args()
    if not args.replay:
        export(args.directory)
    else:
        args.replay.mkdir()
        result = {}
        with psycopg.connect(autocommit=True) as db:
            replay(db, args.directory, result)
            mainnet(args.replay / "mainnet.json")
            toast(db, result)
        (args.replay / "storage.json").write_text(json.dumps(result, indent=2) + "\n")
