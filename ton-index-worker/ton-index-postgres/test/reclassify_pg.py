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
def cluster(root, role="standalone"):
    root.mkdir()
    data = root / "data"
    run(initdb, "-D", data, "-U", "mch", "-A", "trust", "--no-locale", "-E", "UTF8")
    options = f"-F -c listen_addresses='' -k {shlex.quote(str(root))}"
    run(pg_ctl, "-D", data, "-l", root / "postgres.log", "-o", options, "-w", "start")
    try:
        dsn = f"host={root} user=mch dbname=postgres"
        run(migrate, "--pg", dsn, "--no-create-indexes", "--role", role)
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
    sql(db, f"""INSERT INTO blocks(workchain,shard,seqno,mc_block_seqno,global_id,root_hash,file_hash,tx_count,gen_utime,start_lt,end_lt)
                VALUES(-1,0,{k},{k},-239,'{a}','{a}',{len(ids)},1,1,2)""")
    for tid in ids:
        sql(db, f"""
            INSERT INTO traces(trace_id,root_account,mc_seqno_start,mc_seqno_end,tx_count,msg_count,start_lt,end_lt,start_utime,end_utime)
                VALUES('{tid}','0:{'B'*64}',{k-5},{k},2,1,1,2,1,2);
            INSERT INTO transactions(account,hash,lt,mc_block_seqno,trace_id,account_state_hash_before,account_state_hash_after,
                                     block_workchain,block_shard,block_seqno,now,orig_status,end_status,total_fees,descr)
                VALUES('0:{'B'*64}','{tid}',{k},{k},'{tid}','{a}','{a}',-1,0,{k},1,'active','active',0,'ord');
            INSERT INTO actions(trace_id,action_id,type,trace_mc_seqno_end,payload,start_lt,end_lt,start_utime,end_utime,
                                trace_end_lt,trace_end_utime,tx_hashes,accounts,mc_seqno_end,success,ancestor_type)
                VALUES('{tid}','{tid}','old',{k},decode('0180','hex'),1,2,1,2,2,2,
                       ARRAY['{tid}'::tonhash],ARRAY['0:{'B'*64}'::tonaddr],{k},true,'{{}}');
            INSERT INTO action_accounts(action_id,trace_id,account,trace_end_lt,action_end_lt,trace_mc_seqno_end,
                                        trace_end_utime,action_end_utime,type,is_trace_initiator)
                VALUES('{tid}','{tid}','0:{'B'*64}',2,2,{k},2,2,'old',true);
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
                UPDATE traces SET mc_seqno_start=105 WHERE trace_id='{b}';
                DELETE FROM traces WHERE trace_id='{c}'""")
    # Enqueue is atomic across chunks, including a bad line past the first 4096.
    path.write_text((a + "\t101\n") * 4096 + "bad\n")
    enqueue(db, "--mch-enqueue-traces", path, expected=1)
    assert sql(db, "SELECT count(*) FROM _classifier_tasks") == "0"
    enqueue(db, "--mch-enqueue-range", "105", "104", expected=2)
    enqueue(db, "--mch-enqueue-range", "105", "106", "--mch-enqueue-blocks", path, expected=2)
    enqueue(db, "--mch-enqueue-range", "105", "107", expected=1)
    assert sql(db, "SELECT count(*) FROM _classifier_tasks") == "0"
    enqueue(db, "--mch-enqueue-range", "105", "106")
    assert sql(db, "SELECT trace_id,trace_sort_seqno FROM _classifier_tasks WHERE mc_seqno IS NULL") == b + "|105"
    path.write_text(f"{a}\t106\r\n{a}\t99\n\n")
    enqueue(db, "--mch-enqueue-traces", path)
    enqueue(db, "--mch-enqueue-traces", path)
    assert sql(db, "SELECT count(*) FROM _classifier_tasks") == "2"
    assert sql(db, f"SELECT trace_sort_seqno FROM _classifier_tasks WHERE trace_id='{a}'") == "106"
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
    assert sql(db, "SELECT finalized_mc_seqno FROM _ton_indexer_progress") == "106"
    path.write_text("106\n105\n105\n")
    before = versions(db, a)
    enqueue(db, "--mch-enqueue-blocks", path)
    assert sql(db, "SELECT trace_sort_seqno FROM _classifier_tasks ORDER BY 1") == "100\n105"
    assert drain(db)["unchanged_traces"] == 2 and versions(db, a) == before

    # An isolated change to either representation must trigger a repair.
    for mutation in ("UPDATE actions SET accounts='{}'", "UPDATE action_accounts SET type='old'",
                     "UPDATE action_accounts SET is_trace_initiator=true"):
        sql(db, f"{mutation} WHERE trace_id='{a}'")
        enqueue(db, "--mch-enqueue-blocks", path)
        assert drain(db)["changed_traces"] == 1
        assert sql(db, f"""SELECT a.accounts = ARRAY[aa.account] AND a.type = aa.type AND NOT aa.is_trace_initiator
                           FROM actions a JOIN action_accounts aa USING(trace_id,action_id,trace_mc_seqno_end)
                           WHERE trace_id='{a}'""") == "t"

    enqueue(db, "--mch-enqueue-blocks", path)
    assert drain(db, mode="no-accounts")["changed_traces"] == 2
    assert sql(db, "SELECT count(*) FROM actions WHERE accounts='{}'") == "2"
    assert sql(db, f"SELECT count(*) FROM action_accounts WHERE trace_id IN ('{a}','{b}')") == "0"
    enqueue(db, "--mch-enqueue-blocks", path)
    assert drain(db)["changed_traces"] == 2

    # A malformed address in the first trace must not abort the rest of the same replay.
    sql(db, f"""UPDATE actions SET type='old';
                UPDATE action_accounts SET type='old';
                INSERT INTO _classifier_tasks(trace_id) VALUES('{a}'),('{b}')""")
    before = versions(db, a)
    report = drain(db, mode="invalid-address")
    assert report["runs"] == report["completed"] == report["failed"] == report["waiting"] == 1, report
    assert versions(db, a) == before
    assert sql(db, "SELECT trace_id FROM _classifier_tasks WHERE claimed_at IS NULL AND start_after>now()") == a
    for table in ("actions", "action_accounts"):
        assert sql(db, f"SELECT trace_id FROM {table} WHERE type='unknown'") == b
    retry(db)
    assert drain(db)["changed_traces"] == 1

    # A row error rolls back both tables and the acknowledgement, leaving other targets eligible.
    sql(db, f"""UPDATE actions SET type='old';
        ALTER TABLE actions ADD CONSTRAINT reject_a CHECK(trace_id<>'{a}' OR type='old')""")
    before = versions(db, a)
    enqueue(db, "--mch-enqueue-blocks", path)
    report = drain(db)
    assert report["completed"] == report["remaining"] == report["failed"] == 1
    assert versions(db, a) == before
    sql(db, "ALTER TABLE actions DROP CONSTRAINT reject_a")
    for mode in ("partial", "wrong_start", "wrong_end", "wrong_nodes", "broken", "missing", "extra", "duplicate",
                 "duplicate-action"):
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

    # Both forms respect F, even when a later block has already committed.
    sql(db, "UPDATE _ton_indexer_progress SET finalized_mc_seqno=104")
    path.write_text(a + "\n")
    enqueue(db, "--mch-enqueue-traces", path)
    enqueue(db, "--mch-repair-range", "105", "106")
    enqueue(db, "--mch-repair-range", "105", "106")
    assert drain(db)["deferred"] == 3
    sql(db, "UPDATE _ton_indexer_progress SET finalized_mc_seqno=106")
    retry(db)
    report = drain(db, mode="fallback")
    assert report["completed"] == 1 and report["remaining"] == 2, report
    retry(db)
    assert drain(db)["remaining"] == 0
    assert sql(db, "SELECT finalized_mc_seqno FROM _ton_indexer_progress") == "106"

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
    for target in (hot, db):
        sql(target, "INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,350)")
        seed(target, 205, [d])
    # A cold-only trace can precede the first imported hot block inside a numbered hot partition.
    path.write_text(a + "\n" + d + "\n")
    enqueue(hot, "--mch-enqueue-traces", path, cold=db)
    assert sql(hot, "SELECT trace_sort_seqno FROM _classifier_tasks ORDER BY 1") == "115\n200"
    assert sql(db, "SELECT count(*) FROM _classifier_tasks") == "0"
    path.write_text("120\n205\n")
    enqueue(hot, "--mch-enqueue-blocks", path, cold=db)
    assert drain(hot, db)["completed"] == 2
    assert sql(db, "SELECT trace_id FROM actions WHERE type='unknown'") == a
    assert sql(db, f"SELECT type FROM actions WHERE trace_id='{d}'") == "old"
    enqueue(db, "--mch-enqueue-blocks", path)
    assert drain(db)["changed_traces"] == 1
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
    assert sql(db, "SELECT finalized_mc_seqno FROM _ton_indexer_progress") == "350"
    print("Hot/cold queue, cross-database acknowledgement and retention passed")


if __name__ == "__main__":
    if os.geteuid() == 0:
        sys.exit(77)
    run(binary, "--test-replay-groups", env=dict(os.environ, MCH_TEST_FIXTURE="1"))
    with tempfile.TemporaryDirectory(prefix="mch-test-") as directory:
        root = Path(directory)
        with cluster(root / "standalone") as db:
            standalone(root, db)
        with cluster(root / "cold", "cold") as cold, cluster(root / "hot", "hot") as hot:
            hot_cold(root, cold, hot)
