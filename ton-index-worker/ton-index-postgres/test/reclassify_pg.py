"""Exercise the shared queue with isolated PostgreSQL clusters and synthetic replay results."""
import base64
import contextlib
import os
import re
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import time

binary, worker, initdb, pg_ctl, migrate = sys.argv[1:]
psql = Path(initdb).with_name("psql")


def run(*args, expected=0, **kwargs):
    p = subprocess.run(args, text=True, capture_output=True, timeout=60, **kwargs)
    if p.returncode != expected:
        raise RuntimeError(f"{args}: {p.returncode}\n{p.stdout}\n{p.stderr}")
    return p


@contextlib.contextmanager
def cluster(root):
    root.mkdir()
    data = root / "data"
    run(initdb, "-D", data, "-U", "mch", "-A", "trust", "--no-locale", "-E", "UTF8")
    options = f"-F -c wal_level=logical -c listen_addresses='' -k {shlex.quote(str(root))}"
    run(pg_ctl, "-D", data, "-l", root / "postgres.log", "-o", options, "-w", "start")
    try:
        dsn = f"host={root} user=mch dbname=postgres"
        run(migrate, "--pg", dsn, "--no-create-indexes")
        yield dsn
    finally:
        run(pg_ctl, "-D", data, "-m", "immediate", "-w", "stop")


def sql(db, query):
    return run(psql, "-XqAt", "-v", "ON_ERROR_STOP=1", db, "-f", "-", input=query).stdout.strip()


def wait_for(db, query):
    for _ in range(100):
        if sql(db, query) == "t":
            return
        time.sleep(0.1)
    raise RuntimeError("timeout: " + query)


# Same keys as the partition manager and live classifier.
partition_key = f"{0x544f4e},{0x50415254}"
block_key = 0x4d43480000000000


@contextlib.contextmanager
def hold(db, statement):
    with subprocess.Popen([psql, "-XqAt", "-v", "ON_ERROR_STOP=1", db], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as locker:
        try:
            locker.stdin.write(f"BEGIN; {statement}; SELECT pg_backend_pid();\n")
            locker.stdin.flush()
            locker.stdout.readline()  # one row from statement
            yield int(locker.stdout.readline())
        finally:
            locker.communicate("ROLLBACK;\n", timeout=10)


a, b, c, d = [base64.b64encode(bytes([n])*32).decode() for n in range(1, 5)]


def seed(db, k, ids):
    sql(db, f"""INSERT INTO blocks(workchain,shard,seqno,mc_block_seqno,global_id,root_hash,tx_count)
                VALUES(-1,0,{k},{k},-239,'{a}',{len(ids)})""")
    for tid in ids:
        sql(db, f"""
            INSERT INTO traces(trace_id,mc_seqno_start,mc_seqno_end,nodes_,state)
                VALUES('{tid}',{k-5},{k},2,'complete');
            INSERT INTO transactions(account,hash,lt,mc_block_seqno,trace_id)
                VALUES('0:{'B'*64}','{tid}',{k},{k},'{tid}');
            INSERT INTO actions(trace_id,action_id,type,trace_mc_seqno_end) VALUES('{tid}','{tid}','old',{k});
            INSERT INTO action_accounts(action_id,trace_id,account,trace_end_lt,action_end_lt,trace_mc_seqno_end)
                VALUES('{tid}','{tid}','0:{'B'*64}',1,1,{k});
        """)


def versions(db, trace_id, end=None):
    where = f"trace_id='{trace_id}'"
    if end is not None:
        where += f" AND trace_mc_seqno_end={end}"
    return sql(db, f"SELECT xmin FROM actions WHERE {where} UNION ALL SELECT xmin FROM action_accounts WHERE {where}")


def enqueue(db, *args, cold=None, expected=0):
    options = ["--pg-cold", cold] if cold else []
    return run(worker, "--pg", db, *options, *args, expected=expected)


def drain(db, cold=None, mode="", expected=0):
    env = dict(os.environ, MCH_TEST_FIXTURE="1", TEST_REPLAY=mode)
    result = run(binary, db, *([cold] if cold else []), env=env, expected=expected)
    if expected:
        return result.stderr
    return {key: int(value) for key, value in re.findall(r"(\w+)=(\d+)", result.stderr)}


def retry(db):
    sql(db, "UPDATE _classifier_tasks SET start_after=NULL WHERE claimed_at IS NULL")


def standalone(root, db):
    path = root / "tasks"
    seed(db, 105, [a, b, c])
    seed(db, 106, [])
    sql(db, f"""INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,106);
                INSERT INTO _blocks_classified VALUES(105);
                UPDATE traces SET mc_seqno_start=105 WHERE trace_id='{b}';
                UPDATE traces SET state='broken' WHERE trace_id='{c}'""")
    # Enqueue is atomic across chunks, including a bad line past the first 4096.
    path.write_text((a + "\t101\n") * 4096 + "bad\n")
    enqueue(db, "--mch-enqueue-traces", path, expected=1)
    assert sql(db, "SELECT count(*) FROM _classifier_tasks") == "0"
    enqueue(db, "--mch-enqueue-range", "105", "104", expected=2)
    enqueue(db, "--mch-enqueue-range", "105", "106", "--mch-enqueue-blocks", path, expected=2)
    enqueue(db, "--mch-enqueue-range", "105", "107", expected=1)
    assert sql(db, "SELECT count(*) FROM _classifier_tasks") == "0"
    enqueue(db, "--mch-enqueue-range", "105", "106")
    assert sql(db, "SELECT trace_id,mc_seqno FROM _classifier_tasks") == b + "|105"
    path.write_text(f"{a}\t106\r\n{a}\t99\n\n")
    enqueue(db, "--mch-enqueue-traces", path)
    enqueue(db, "--mch-enqueue-traces", path)
    assert sql(db, "SELECT count(*) FROM _classifier_tasks") == "2"
    assert sql(db, f"SELECT mc_seqno FROM _classifier_tasks WHERE trace_id='{a}'") == "106"
    # Existing tasks, duplicates and the new range are all drained in the same pass.
    sql(db, f"INSERT INTO _classifier_tasks(trace_id) VALUES('{a}')")
    old = versions(db, a)
    report = drain(db, mode=a)
    assert report["completed"] == 1 and report["remaining"] == report["deferred"] == report["failed"] == 2, report
    assert versions(db, a) == old
    assert sql(db, "SELECT trace_id FROM actions WHERE type='unknown'") == b
    assert sql(db, "SELECT count(*) FROM _classifier_tasks WHERE claimed_at IS NULL AND start_after>now()") == "2"
    assert drain(db)["waiting"] == 2
    retry(db)
    report = drain(db)
    assert report["completed"] == 2 and report["changed_traces"] == 1 and report["remaining"] == 0
    assert sql(db, "SELECT count(*) FROM _blocks_classified") == "1"
    path.write_text("106\n105\n105\n")
    before = versions(db, a)
    enqueue(db, "--mch-enqueue-blocks", path)
    assert sql(db, "SELECT mc_seqno FROM _classifier_tasks ORDER BY 1") == "100\n105"
    assert drain(db)["unchanged_traces"] == 2 and versions(db, a) == before

    # A row error rolls back both tables and the acknowledgement, leaving other targets eligible.
    sql(db, f"""UPDATE actions SET type='old';
        ALTER TABLE actions ADD CONSTRAINT reject_a CHECK(trace_id<>'{a}' OR type='old')""")
    before = versions(db, a)
    enqueue(db, "--mch-enqueue-blocks", path)
    report = drain(db)
    assert report["completed"] == report["remaining"] == report["failed"] == 1
    assert versions(db, a) == before
    sql(db, "ALTER TABLE actions DROP CONSTRAINT reject_a")
    for mode in ("partial", "wrong_start", "wrong_end", "wrong_nodes", "broken", "missing", "extra", "duplicate"):
        retry(db)
        assert drain(db, mode=mode)["failed"] == 1 and versions(db, a) == before
    for table, assignment in (("actions", f"action_id := '{d}'"), ("action_accounts", f"account := '0:{'C'*64}'")):
        sql(db, f"""CREATE FUNCTION drift() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN NEW.{assignment}; RETURN NEW; END $$;
                    CREATE TRIGGER drift BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION drift()""")
        retry(db)
        assert drain(db)["failed"] == 1 and versions(db, a) == before
        sql(db, "DROP FUNCTION drift() CASCADE")
    for key in (partition_key, block_key + 105):
        retry(db)
        with hold(db, f"SELECT pg_advisory_xact_lock({key})"):
            assert drain(db)["deferred"] == 1 and versions(db, a) == before
    retry(db)
    assert drain(db)["changed_traces"] == 1

    # Only a block repair can restore a marker. Refuse an incomplete replay.
    sql(db, """DELETE FROM _blocks_classified;
               INSERT INTO _classifier_block_issues(mc_seqno,reason) VALUES(105,'gap')""")
    path.write_text(a + "\n")
    enqueue(db, "--mch-enqueue-traces", path)
    assert drain(db)["deferred"] == 1
    enqueue(db, "--mch-repair-range", "105", "106")
    enqueue(db, "--mch-repair-range", "105", "106")
    report = drain(db, mode="fallback")
    assert report["completed"] == 1 and report["remaining"] == 2
    assert sql(db, "SELECT mc_seqno FROM _blocks_classified") == "106"
    assert sql(db, "SELECT reason FROM _classifier_block_issues") == "gap"
    retry(db)
    assert drain(db)["completed"] == 1
    retry(db)
    assert drain(db)["remaining"] == 0
    assert sql(db, "SELECT count(*) FROM _classifier_block_issues") == "0"
    assert sql(db, "SELECT count(*) FROM _blocks_classified") == "2"

    # Interrupt a claim. A new process can recover the expired lease without reloading the file.
    enqueue(db, "--mch-enqueue-traces", path)
    with paused(db) as proc:
        proc.kill()
        proc.communicate(timeout=10)
    assert drain(db)["claimed"] == 1
    sql(db, "UPDATE _classifier_tasks SET claimed_at=now()-interval '1 day'")
    assert drain(db)["completed"] == 1
    # A connection lost during replay must not stop the persistent runner.
    enqueue(db, "--mch-enqueue-traces", path)
    with paused(db, daemon=True) as proc:
        assert sql(db, """SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                          WHERE application_name='queue_daemon'""") == "t"
        sql(db, f"INSERT INTO _classifier_tasks(trace_id) VALUES('{b}')")
        proc.stdin.write("continue\ncontinue\n")
        proc.stdin.flush()
        wait_for(db, f"SELECT NOT EXISTS(SELECT FROM _classifier_tasks WHERE trace_id='{b}')")
        assert proc.poll() is None
        assert sql(db, "SELECT trace_id FROM _classifier_tasks WHERE claimed_at IS NOT NULL") == a
    print("Queue inputs, scope, rollback, retry and repair passed", flush=True)


@contextlib.contextmanager
def paused(db, cold=None, daemon=False):
    env = dict(os.environ, MCH_TEST_FIXTURE="1", TEST_REPLAY="retention")
    if daemon:
        env.update(TEST_DAEMON="1", PGAPPNAME="queue_daemon")
    with subprocess.Popen([binary, db, *([cold] if cold else [])], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True, env=env) as proc:
        try:
            assert proc.stdout.readline().strip() == "replayed"
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()


def hot_cold(root, db, hot):
    path = root / "tasks"
    seed(db, 120, [a])
    live = dict(os.environ, MCH_TEST_FIXTURE="1", TEST_ENSURE_PARTITIONS="1")
    run(binary, hot, env=live)
    for table in ("blocks", "traces", "actions", "action_accounts"):
        sql(hot, f"CREATE TABLE {table}_p_100_200 PARTITION OF {table} FOR VALUES FROM (100) TO (200)")
    sql(hot, """INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,350);
                CREATE PUBLICATION pub FOR TABLE blocks,traces,actions,action_accounts
                WITH (publish_via_partition_root=true)""")
    sql(db, f"CREATE SUBSCRIPTION sub CONNECTION '{hot}' PUBLICATION pub WITH (copy_data=false)")
    try:
        wait_for(hot, "SELECT active FROM pg_replication_slots WHERE slot_name='sub'")
        seed(hot, 205, [d])
        sql(hot, "INSERT INTO _blocks_classified VALUES(205)")
        wait_for(db, "SELECT count(*)=1 FROM actions WHERE trace_mc_seqno_end=205")
        # A cold-only trace can precede the first imported hot block inside a numbered hot partition.
        path.write_text(a + "\n" + d + "\n")
        enqueue(hot, "--mch-enqueue-traces", path, cold=db)
        assert sql(hot, "SELECT mc_seqno FROM _classifier_tasks ORDER BY 1") == "115\n200"
        assert sql(db, "SELECT count(*) FROM _classifier_tasks") == "0"
        path.write_text("120\n205\n")
        enqueue(hot, "--mch-enqueue-blocks", path, cold=db)
        assert drain(hot, db)["completed"] == 2
        wait_for(db, "SELECT count(*)=2 FROM actions WHERE type='unknown'")
        assert sql(hot, "SELECT trace_id FROM actions WHERE type='unknown'") == d

        # Normal live partition checks can proceed alongside a hot write.
        # A cold write must leave even the exclusive hot partition lock available.
        for target, tid, expected in ((hot, d, "f"), (db, a, "t")):
            path.write_text(tid + "\n")
            sql(target, f"UPDATE actions SET type='old' WHERE trace_id='{tid}'")
            enqueue(hot, "--mch-enqueue-traces", path, cold=db)
            env = dict(os.environ, MCH_TEST_FIXTURE="1", PGAPPNAME="queue_write")
            with hold(target, f"SELECT 1 FROM actions WHERE trace_id='{tid}' FOR UPDATE") as locker:
                proc = subprocess.Popen([binary, hot, db], env=env)
                wait_for(target, f"""SELECT EXISTS (SELECT FROM pg_stat_activity WHERE application_name='queue_write'
                                     AND {locker}=ANY(pg_blocking_pids(pid)))""")
                run(binary, hot, env=live)
                assert sql(hot, f"SELECT pg_try_advisory_xact_lock({partition_key})") == expected
            assert proc.wait(timeout=10) == 0
            assert sql(hot, "SELECT count(*) FROM _classifier_tasks") == "0"
        path.write_text("120\n205\n")

        # A failed second commit leaves an idempotent retry on hot after a successful cold write.
        sql(db, f"UPDATE actions SET type='old' WHERE trace_id='{a}'")
        sql(hot, """CREATE FUNCTION reject_ack() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'rollback'; END $$;
                    CREATE CONSTRAINT TRIGGER reject_ack AFTER DELETE ON _classifier_tasks
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_ack()""")
        enqueue(hot, "--mch-enqueue-blocks", path, cold=db)
        assert drain(hot, db)["remaining"] == 2
        assert sql(db, f"SELECT type FROM actions WHERE trace_id='{a}'") == "unknown"
        before = versions(db, a)
        sql(hot, "DROP FUNCTION reject_ack() CASCADE")
        retry(hot)
        assert drain(hot, db)["unchanged_traces"] == 2 and versions(db, a) == before

        # A stale runner cannot acknowledge a re-leased task or change either table.
        path.write_text(a + "\n")
        enqueue(hot, "--mch-enqueue-traces", path, cold=db)
        sql(db, f"UPDATE actions SET type='old' WHERE trace_id='{a}'")
        before = versions(db, a)
        with paused(hot, db) as proc:
            sql(hot, "UPDATE _classifier_tasks SET claimed_at=now()")
            proc.communicate("continue\n", timeout=10)
        assert versions(db, a) == before and drain(hot, db)["claimed"] == 1
        sql(hot, "UPDATE _classifier_tasks SET claimed_at=NULL")
        assert drain(hot, db)["completed"] == 1

        # Simulate retention between replay and write. The next claim finds the trace on cold.
        path.write_text(d + "\n")
        enqueue(hot, "--mch-enqueue-traces", path, cold=db)
        with paused(hot, db) as proc:
            for start in (100, 200):
                sql(hot, "DROP TABLE " + ", ".join(f"{t}_p_{start}_{start+100}"
                    for t in ("blocks", "traces", "actions", "action_accounts")))
            proc.communicate("continue\n", timeout=10)
        assert sql(hot, "SELECT count(*) FROM _classifier_tasks WHERE start_after>now()") == "1"
        assert sql(hot, "SELECT count(*) FROM actions_default") == "0"
        retry(hot)
        assert drain(hot, db)["unchanged_traces"] == 1
        assert sql(db, "SELECT count(*) FROM _blocks_classified") == "0"
    finally:
        sql(db, "DROP SUBSCRIPTION sub")
    print("Hot/cold queue, cross-database acknowledgement and retention passed")


if __name__ == "__main__":
    if os.geteuid() == 0:
        sys.exit(77)
    run(binary, "--test-replay-groups", env=dict(os.environ, MCH_TEST_FIXTURE="1"))
    with tempfile.TemporaryDirectory(prefix="mch-test-") as directory:
        root = Path(directory)
        with cluster(root / "standalone") as db:
            standalone(root, db)
        with cluster(root / "subscriber") as cold, cluster(root / "publisher") as hot:
            hot_cold(root, cold, hot)
