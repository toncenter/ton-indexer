"""Exercise the live writer and progress actor on a private PostgreSQL server."""
import os
from pathlib import Path
import subprocess
import sys
import time

from pg_connection_actor import temporary_server


def run_suite(env, binary, migrate, worker, psql):
    def run(*args, db="postgres", error=None, timeout=20):
        result = subprocess.run(args, env=dict(env, PGDATABASE=db), capture_output=True, text=True,
                                timeout=timeout, cwd=env["PGHOST"])
        if error is None:
            assert result.returncode == 0, result.stderr
        else:
            assert result.returncode != 0 and error in result.stderr, result.stderr
        return result.stdout.strip()

    def sql(query, db="postgres"):
        return run(psql, "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", query, db=db)

    def init(error=None):
        run(psql, "-Xq", "-v", "first=101", "-v", "last=104",
            "-f", Path(__file__).resolve().parents[1] / "init-archive-progress.sql", error=error)

    for role in ("cold", "hot", "standalone", "state"):
        sql("CREATE DATABASE " + role)
        run(migrate, "--role", role, db=role)

    # Exercise the real CLI before any database writes or node access.
    for manage in ([], ["--pg-manage-partitions"]):
        for role, separate, error in [
            ("hot", None, "hot requires --state-pg"),
            ("standalone", "state", "already contains state"),
            ("cold", "absent_state", "Cannot configure PostgreSQL writer"),
            ("cold", "hot", "requires a state database"),
            ("state", None, "must point to a history database"),
            ("state", "state", "must point to a history database"),
        ]:
            args = ["--state-pg", "dbname=" + separate] if separate else []
            run(worker, "--pg", "dbname=" + role, "--working-dir", "work", *args, *manage, error=error)
    run(worker, "--pg", "dbname=standalone", "--working-dir", "work", "--max-insert-actors", "13",
        error="at most 12 parallel history writers")
    run(worker, "--pg", "dbname=cold", "--working-dir", "work", "--gramstat",
        error="ton-index-postgres-migrate with --gramstat")
    sql("UPDATE ton_db_version SET patch=99", "state")
    run(worker, "--pg", "dbname=cold", "--state-pg", "dbname=state", "--working-dir", "work",
        error="schema version")
    for role in ("hot", "cold", "standalone"):
        assert sql("SELECT count(*) FROM _ton_indexer_progress", role) == "0"
        run(worker, "--pg", "dbname=" + role, "--mch-repair-range", "1", "2")
        assert sql("SELECT count(*) FROM _classifier_tasks", role) == "2"

    run(migrate, "--role", "cold")
    progress = "SELECT finalized_mc_seqno FROM _ton_indexer_progress"
    def insert(rows):
        return f"""INSERT INTO blocks(workchain,shard,seqno,mc_block_seqno,root_hash,file_hash,
                                     gen_utime,start_lt,end_lt,tx_count,global_id)
                   SELECT b.*,repeat('0',64)::tonhash,repeat('0',64)::tonhash,0,0,0,0,-239 FROM ({rows}) b"""

    for invalid in [insert("VALUES (-1,1,101,102)"),
                    "INSERT INTO _classifier_tasks DEFAULT VALUES",
                    "INSERT INTO _classifier_tasks(mc_seqno,trace_id) VALUES(1,repeat('0',64)::tonhash)",
                    "INSERT INTO _classifier_tasks(mc_seqno,trace_sort_seqno) VALUES(1,2)",
                    "INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,-1)"]:
        sql(f"""DO $$ BEGIN
                   {invalid};
                   RAISE EXCEPTION 'invalid row accepted';
                 EXCEPTION WHEN check_violation THEN NULL;
                 END $$""")

    sql(insert("VALUES (-1,1,101,101),(-1,1,103,103),(-1,1,104,104),(0,1,102,102)"))
    init("Missing masterchain")
    sql(insert("VALUES (-1,1,102,102)"))
    assert not sql(progress)
    init()
    assert sql(progress) == "104"
    init("already initialized")

    sql("UPDATE _ton_indexer_progress SET finalized_mc_seqno=100; "
        "DELETE FROM blocks WHERE workchain=-1 AND seqno=102; "
        "CREATE TABLE advances(f integer); "
        "CREATE FUNCTION audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
        "INSERT INTO advances VALUES(NEW.finalized_mc_seqno); RETURN NEW; END $$; "
        "CREATE TRIGGER audit AFTER UPDATE ON _ton_indexer_progress FOR EACH ROW EXECUTE FUNCTION audit()")
    run(binary, "track")
    assert sql(progress) == "101"
    stamp = sql("SELECT updated_at FROM _ton_indexer_progress")
    run(binary, "track")
    assert sql("SELECT updated_at FROM _ton_indexer_progress") == stamp
    # Commit, then lose the process before the post-commit notification.
    sql(insert("VALUES (-1,1,102,102)"))
    assert sql(progress) == "101"
    run(binary, "track")
    assert sql("SELECT array_agg(f ORDER BY f) FROM advances") == "{101,104}"
    sql(insert("SELECT -1,1,n,n FROM generate_series(105,2205) n"))
    run(binary, "track")
    assert sql("SELECT array_agg(f ORDER BY f) FROM advances") == "{101,104,1104,2104,2205}"

    # Block an old CAS at the row lock, publish a newer frontier and release.
    sql(insert("VALUES (-1,1,2206,2206)"))
    with subprocess.Popen([psql, "-XqAt"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          env=env, text=True) as lock:
        lock.stdin.write("BEGIN; SELECT id FROM _ton_indexer_progress FOR UPDATE;\n")
        lock.stdin.flush()
        assert lock.stdout.readline().strip() == "1"
        with subprocess.Popen([binary, "track"], env=env) as proc:
            try:
                for _ in range(100):
                    if sql("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' "
                           "AND query LIKE '%WITH present AS%'") == "1":
                        break
                    time.sleep(.025)
                else:
                    raise AssertionError("CAS never reached the locked progress row")
                lock.communicate(insert("VALUES (-1,1,2207,2207)") + "; "
                                 "UPDATE _ton_indexer_progress SET finalized_mc_seqno=2207; COMMIT;\n", timeout=5)
                assert proc.wait(timeout=10) == 0
            finally:
                if proc.poll() is None:
                    proc.kill()
    assert sql(progress) == "2207" and sql("SELECT count(*) FROM advances WHERE f=2206") == "0"

    # A transient failure must be retried even without another commit.
    sql(insert("VALUES(-1,1,2208,2208)") + "; CREATE SEQUENCE retries; "
        "CREATE FUNCTION transient() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
        "IF nextval('retries')=1 THEN RAISE EXCEPTION 'retry' USING ERRCODE='40001'; END IF; RETURN NEW; END $$;"
        "CREATE TRIGGER transient BEFORE UPDATE ON _ton_indexer_progress FOR EACH ROW EXECUTE FUNCTION transient()")
    run(binary, "track")
    assert sql(progress) == "2208" and sql("SELECT last_value FROM retries") == "2"

    sql("CREATE DATABASE election")
    run(migrate, "--role", "cold", db="election")
    sql("INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,99); "
        "CREATE FUNCTION slow_mch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
        "PERFORM pg_sleep(32); RETURN NEW; END $$; CREATE TRIGGER slow_mch "
        "BEFORE INSERT ON actions FOR EACH ROW WHEN (NEW.trace_mc_seqno_end=100) EXECUTE FUNCTION slow_mch()",
        "election")
    restart = "Postgres leader or resume frontier changed"
    run(binary, "handoff", db="election", error=restart, timeout=75)
    assert sql(progress, "election") == "101"
    assert sql("SELECT leader_worker_id FROM _ton_indexer_leader", "election") == "second"
    assert sql("SELECT array_agg(trace_mc_seqno_end ORDER BY trace_mc_seqno_end) FROM actions", "election") == "{100,101}"
    # Reject an outdated prepared batch both after F advances and between
    # the raw COMMIT of its successor and the progress notification.
    run(binary, "stale-frontier", db="election", error=restart)
    sql("UPDATE _ton_indexer_progress SET finalized_mc_seqno=99", "election")
    run(binary, "stale-frontier", db="election", error=restart)
    assert sql("SELECT leader_worker_id FROM _ton_indexer_leader", "election") == "second"

    # Verify the shared COMMIT fence, both body layouts and notification.
    for role in ("cold", "hot", "standalone"):
        table = "message_contents_hot" if role == "hot" else "message_contents"
        sql(f"""
            CREATE TABLE body_writes(statement text);
            CREATE FUNCTION record_body_write() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO body_writes VALUES (current_query());
                RETURN NULL;
            END $$;
            CREATE TRIGGER record_body_write BEFORE INSERT ON {table}
                FOR EACH STATEMENT EXECUTE FUNCTION record_body_write();
        """, role)
        sql("INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,10)", role)
        if role == "cold":
            sql("ALTER TABLE actions ADD CONSTRAINT refuse_unknown CHECK (type <> 'unknown')", role)
            run(binary, "bad-actions", db=role, error="Cannot persist actions")
            assert sql(progress, role) == "10"
            assert sql("SELECT count(*) FROM blocks", role) == "0"
            sql("ALTER TABLE actions DROP CONSTRAINT refuse_unknown; "
                "UPDATE _ton_indexer_leader SET last_heartbeat=now()-interval '1 minute'", role)
            run(binary, "fenced", db=role, error="Lost leadership before history COMMIT")
            assert sql("SELECT count(*) FROM blocks", role) == "0"
            assert sql("SELECT count(*) FROM actions", role) == "0"
            assert sql("SELECT count(*) FROM action_accounts", role) == "0"
            assert sql(progress, role) == "10"
            sql("UPDATE _ton_indexer_leader SET last_heartbeat=now()-interval '1 minute'", role)
            # Kill a writer after the actual COMMIT and before the tracker
            # can publish it.
            sql("CREATE FUNCTION stall() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                "PERFORM pg_sleep(60); RETURN NEW; END $$; CREATE TRIGGER stall BEFORE UPDATE "
                "ON _ton_indexer_progress FOR EACH ROW EXECUTE FUNCTION stall()", role)
            with subprocess.Popen([binary, "crash"], env=dict(env, PGDATABASE=role), cwd=env["PGHOST"]) as proc:
                try:
                    for _ in range(140):
                        pid = sql("SELECT pid FROM pg_stat_activity WHERE datname=current_database() "
                                  "AND wait_event='PgSleep' AND query LIKE '%WITH present AS%'", role)
                        if pid:
                            break
                        time.sleep(.05)
                    else:
                        raise AssertionError("Writer notification missing")
                    assert sql(progress, role) == "10"
                    assert sql("SELECT count(*) FROM blocks", role) == "2"
                    assert sql("SELECT count(*) FROM actions", role) == "1"
                    assert sql("SELECT count(*) FROM action_accounts", role) == "1"
                finally:
                    proc.kill()
                    proc.wait(timeout=5)
                sql(f"SELECT pg_terminate_backend({int(pid)})", role)
            sql("DROP TRIGGER stall ON _ton_indexer_progress", role)
            assert sql(progress, role) == "10"
            run(binary, "track", db=role)
        else:
            run(binary, role, db=role)
        assert sql(progress, role) == "12"
        assert sql("SELECT trace_mc_seqno_end FROM actions", role) == "12"
        statement = sql("SELECT statement FROM body_writes", role)
        if role == "hot":
            assert statement.startswith("COPY message_contents_hot ") and "FORMAT binary" in statement, statement
            assert sql("SELECT count(*),count(DISTINCT hash) FROM message_contents_hot", role) == "4|2"
        else:
            assert "ORDER BY hash ON CONFLICT DO NOTHING" in statement, statement
            assert sql("SELECT count(*) FROM message_contents", role) == "2"
    print("Live configuration, archive checks, progress recovery, leader fencing and message bodies OK")


if __name__ == "__main__":
    if os.geteuid() == 0:
        sys.exit(77)
    binary, initdb, pg_ctl, migrate, worker = sys.argv[1:]
    with temporary_server(initdb, pg_ctl) as env:
        run_suite(env, binary, migrate, worker, str(Path(initdb).with_name("psql")))
