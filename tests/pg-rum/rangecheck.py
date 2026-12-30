import uuid
from pathlib import Path

import psycopg

schema = "rangecheck_" + uuid.uuid4().hex[:12]
with psycopg.connect(autocommit=True) as a, psycopg.connect(autocommit=True) as b:
    a.execute("create schema " + schema)
    try:
        for db in (a, b):
            db.execute("set statement_timeout='2s'")
            db.execute("set search_path=" + schema + ",public")
        a.execute(
            "create table actions(trace_end_lt bigint, trace_end_utime bigint) partition by range(trace_end_lt)"
        )
        a.execute("create table p1 partition of actions for values from (0) to (1000000000)")
        a.execute("create table p2 partition of actions default")
        a.execute("insert into actions values (1,10)")
        a.execute((Path(__file__).resolve().parents[2] / "ton-index-worker/rum/ranges.sql").read_text())

        def bounds(db, bucket=0):
            return db.execute(
                "select min(lo),max(hi) from action_time_bounds where bucket=%s", (bucket,)
            ).fetchone()

        with a.transaction():
            a.execute("insert into actions values (2,12),(3,11)")
            b.execute("insert into actions values (4,7),(5,11)")
            assert bounds(b) == (7, 11)
            assert bounds(a) == (7, 12)
        assert bounds(b) == (7, 12)
        with a.transaction(force_rollback=True):
            a.execute("insert into actions values (6,100),(1100000000,200)")
            with b.cursor().copy("copy actions from stdin") as cp:
                cp.write_row((1200000000, 90))
                cp.write_row((1400000000, 80))
            assert bounds(b, 1) == (80, 90)
            assert bounds(a, 1) == (80, 200)
        assert bounds(b, 1) == (80, 90) and bounds(b) == (7, 12)
        b.execute("update actions set trace_end_lt=1800000000,trace_end_utime=110 where trace_end_lt=1")
        assert bounds(a, 1) == (80, 110)
        a.execute("delete from actions where trace_end_lt=1800000000")
        assert bounds(b, 1) == (80, 110)
        print("range coverage OK: bulk, concurrent writes, rollback, COPY, partition move, delete")
    finally:
        a.execute("drop schema " + schema + " cascade")
