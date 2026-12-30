import csv
import time
from pathlib import Path

import psycopg

WORKER = Path(__file__).resolve().parents[3] / "ton-index-worker"
RUM = WORKER / "rum"


def connect():
    if not __debug__:
        raise RuntimeError("Run with Python assertions enabled")

    db = psycopg.connect("dbname=bench", autocommit=True, prepare_threshold=None)
    actual = db.execute(
        "select inet_server_addr(),current_setting('data_directory'),current_setting('port')"
    ).fetchone()
    if actual != (None, str(Path("db").resolve()), "55339"):
        raise RuntimeError("Use the disposable local cluster in ./db on port 55339")
    return db


def stream(name, fields):
    out = open(name + ".csv", "w")
    w = csv.writer(out)
    w.writerow(fields.split())

    def emit(*values):
        w.writerow(values)
        out.flush()
        print(time.strftime("%H:%M:%S"), *values, flush=True)

    return emit


def wal(q):
    q("select pg_stat_force_next_flush()")
    return q(
        "select wal_bytes::bigint,wal_records,wal_fpi,wal_fpi_bytes::bigint from pg_stat_get_backend_wal(pg_backend_pid())"
    ).fetchone()


def measure(q, op):
    start = wal(q)
    t = time.perf_counter()
    op()
    ms = round(1000 * (time.perf_counter() - t), 3)
    return [ms, *[x - y for x, y in zip(wal(q), start)]]


def indexlist():
    return [
        x
        for x in (WORKER / "ton-index-postgres/src/schema/history_indexes.sql").read_text().splitlines()
        if x.lower().startswith("create index")
    ]


def secondary(variant):
    for line in indexlist():
        if " on actions " in line:
            if "using gin" in line:
                if variant == "aa":
                    yield "gin", line
            else:
                yield "btree", line
        if " on action_accounts " in line and variant != "rum":
            yield "link_index", line
    if variant == "rum":
        yield "function", (RUM / "keys.sql").read_text()
        for stmt in (RUM / "indexes.sql").read_text().split(";"):
            if stmt.strip():
                yield "rum_index", stmt


def create_schema(q, s, v, parts=()):
    assert s in ("control", "hotread") or s.startswith("speed_")
    q("create schema " + s)
    q("set search_path=" + s + ",public")
    for tbl in ["actions"] if v == "rum" else ["actions", "action_accounts"]:
        extra = ",trace_root_account tonaddr not null" if v == "rum" else ""
        key = "trace_id,action_id,trace_mc_seqno_end" + (",account" if tbl == "action_accounts" else "")
        origin = "control." if tbl == "action_accounts" and s.startswith("speed_") else "public."
        q(
            "create table "
            + tbl
            + " (like "
            + origin
            + tbl
            + " including constraints"
            + extra
            + ",primary key("
            + key
            + "))"
            + (" partition by range(trace_mc_seqno_end)" if parts else "")
        )
        if parts:
            for n in parts:
                lo = n * 1000000
                hi = lo + 1000000
                q(f"create table {tbl}_p_{lo}_{hi} partition of {tbl} for values from ({lo}) to ({hi})")
            q(f"create table {tbl}_default partition of {tbl} default")


def getcols(q):
    return q(
        "select string_agg(quote_ident(attname),',' order by attnum) from pg_attribute where attrelid='public.actions'::regclass and attnum>0 and not attisdropped"
    ).fetchone()[0]
