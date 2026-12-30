import concurrent.futures as cf
import os
import subprocess as sp
import tempfile
from pathlib import Path

import psycopg


def replay(d):
    opts = ["-D", d]

    def start():
        sp.run(
            [
                "pg_ctl",
                *opts,
                "-o",
                f"-k {d} -p 55341 -c listen_addresses='' -c shared_buffers=96MB -c jit=off",
                "-l",
                d + "/log",
                "-w",
                "start",
            ],
            check=True,
        )

    def stop(mode):
        sp.run(["pg_ctl", *opts, "-w", "stop", "-m", mode], check=True)

    def connect():
        return psycopg.connect(host=d, port=55341, dbname="postgres", autocommit=True, prepare_threshold=None)

    sp.run(
        ["initdb", *opts, "--no-locale", "-E", "UTF8", "--auth-local=trust", "--auth-host=reject"],
        check=True,
        stdout=sp.DEVNULL,
    )
    start()
    try:
        with connect() as db:
            q = db.execute
            assert q(
                "select current_setting('data_directory'),current_setting('fsync'),current_setting('synchronous_commit')"
            ).fetchone() == (d, "on", "on")
            q("create extension rum")
            q((Path(__file__).resolve().parents[2] / "ton-index-worker/rum/attach.sql").read_text())
            q("create table t(id int primary key, keys int[], v bigint not null)")
            q(
                "create index r on t using rum(keys rum_anyarray_addon_ops, v rum_int8_attach_ops) with(attach='v',to='keys',order_by_attach=true)"
            )
            q("insert into t select i,array[1,i%41+2],i/5 from generate_series(1,20000)i")
            q("checkpoint")
            q("insert into t select i,array[1,i%41+2],i/5 from generate_series(20001,65000)i")

        def more(j):
            with connect() as db:
                for i in range(10):
                    lo = 65001 + 1000 * (4 * i + j)
                    db.execute(
                        "insert into t select i,array[1,i%%41+2],i/5 from generate_series(%s,%s) i",
                        (lo, lo + 999),
                    )

        with cf.ThreadPoolExecutor(4) as pool:
            list(pool.map(more, range(4)))
        with connect() as db:
            q = db.execute
            q("delete from t where id%71=0")
            q("update t set v=3000 where id%89=0")
            q("begin")
            q("insert into t select i,array[1],0 from generate_series(105001,110000)i")
            q("rollback")
        # Only the newly initialized disposable PGDATA is stopped.
        stop("immediate")
        start()
        assert "redo done" in Path(d + "/log").read_text()
        with connect() as db:
            q = db.execute
            assert q("select count(*) from t").fetchone()[0] == 105000 - 105000 // 71
            for stage in ["redo", "vacuum"]:
                if stage == "vacuum":
                    q("vacuum analyze t")
                n = 0
                for keys in ("[1]", "[3]", "[2,3,4,5]", "[1,2]", "[47]"):
                    for op, pivot in [("<=|", 22000), ("|=>", -1), ("<=|", 3000), ("|=>", 2999)]:
                        for bound in ("true", "v between 2000::bigint and 5000::bigint"):
                            sql = f"select id from t where keys && array{keys} and {bound} order by v {op} ({pivot})::bigint, id"
                            q("set enable_bitmapscan=off")
                            q("set enable_seqscan=on")
                            q("set enable_sort=on")
                            q("set enable_indexscan=off")
                            want = q(sql).fetchall()
                            q("set enable_seqscan=off")
                            q("set enable_sort=off")
                            q("set enable_indexscan=on")
                            plan = str(q("explain " + sql).fetchall())
                            assert "Index Scan using r " in plan, plan
                            assert q(sql).fetchall() == want, (stage, sql)
                            n += 1
                print(stage, n, "OK", flush=True)
    finally:
        if Path(d + "/postmaster.pid").exists():
            stop("fast")


with tempfile.TemporaryDirectory(prefix="rwal-") as tmp:
    replay(os.path.realpath(tmp))
