"""Exercise the production insert manager without a TON node."""
from contextlib import contextmanager
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from pg_connection_actor import temporary_server

root = Path(__file__).resolve().parents[1]


def suite(env, binary, migrate, psql):
    def run(*args, db="postgres", error="", extra=None):
        result = subprocess.run(args, cwd=env["PGHOST"], capture_output=True, text=True, timeout=35,
                                env=dict(env, PGDATABASE=db, **(extra or {})))
        assert (result.returncode != 0) == bool(error) and error in result.stderr, result.stderr[-2000:]
        return result.stdout.strip()

    def sql(db, query):
        return run(psql, "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", query, db=db)

    def create(db, role):
        sql("postgres", "CREATE DATABASE " + db)
        run(migrate, "--role", role, db=db)
        return db

    def args(h, s, first=101, last=113, mode="run"):
        return [binary, "dbname=" + h, "dbname=" + s if h != s else "-", str(first), str(last), mode]

    def expire(h):
        sql(h, "UPDATE _ton_indexer_leader SET last_heartbeat=now()-interval '1 minute'")

    def check(h, s, expected=113):
        assert sql(h, "SELECT finalized_mc_seqno FROM _ton_indexer_progress") == str(expected)
        assert sql(s, "SELECT value FROM _ton_state_watermark") == str(expected)

    def rows(h, s):
        return (sql(h, "SELECT to_jsonb(b) FROM blocks b ORDER BY seqno"),
                sql(s, "SELECT to_jsonb(a) FROM latest_account_states a ORDER BY 1"))

    def wait(test, proc, seconds=10):
        for _ in range(seconds * 10):
            if test():
                return
            assert proc.poll() is None, proc.stderr.read() if proc.stderr else proc.returncode
            time.sleep(.1)
        raise AssertionError("timed out waiting for writer")

    def start(*params):
        return subprocess.Popen(args(*params), cwd=env["PGHOST"], env=env, stderr=subprocess.PIPE, text=True)

    def finish(proc, expected=0):
        try:
            _, log = proc.communicate(timeout=15)
            assert proc.returncode == expected, log[-1800:]
            return log
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    @contextmanager
    def index(h, s, last, mode="rotate"):
        expire(h)
        with tempfile.TemporaryFile(mode="w+") as log:
            proc = subprocess.Popen(args(h, s, 100, last, mode), cwd=env["PGHOST"], env=env, stderr=log)
            try:
                wait(lambda: sql(h, "SELECT finalized_mc_seqno FROM _ton_indexer_progress") == str(last), proc)
                yield proc
                assert proc.poll() is None
            except Exception:
                log.seek(0)
                print(log.read()[-1800:], file=sys.stderr)
                raise
            finally:
                if proc.poll() is None:
                    proc.terminate()
                proc.wait(timeout=5)

    h = create("single_db", "standalone")
    run(*args(h, h, 0), error="Quick start requires --from")
    assert not sql(h, "SELECT value FROM _ton_state_watermark")
    expire(h)
    run(*args(h, h))
    check(h, h)
    reference = rows(h, h)
    assert len(reference[1].splitlines()) == 13
    assert sql(h, "SELECT live_from,incomplete FROM _ton_state_watermark") == "101|t"
    epoch = sql(h, "SELECT writer_epoch FROM _ton_state_watermark")
    expire(h)
    run(*args(h, h, 999))
    check(h, h)
    assert sql(h, "SELECT writer_epoch FROM _ton_state_watermark") == epoch
    assert rows(h, h) == reference

    # Stop the scheduler while the watchdog is waiting for an actor response.
    expire(h)
    run(*args(h, h, last=114, mode="shutdown"))

    # Hold back MC 101 until all slots have rolled back and retried their wait.
    h, s = create("history", "cold"), create("states", "state")
    sql(h, """CREATE SEQUENCE attempts;
        CREATE FUNCTION attempt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM nextval('attempts'); RETURN NEW; END $$;
        CREATE TRIGGER log_attempt BEFORE INSERT ON blocks FOR EACH ROW EXECUTE FUNCTION attempt()""")
    sql(s, """CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$;
        CREATE TRIGGER slow BEFORE UPDATE OF value ON _ton_state_watermark FOR EACH ROW EXECUTE FUNCTION slow()""")
    proc = start(h, s, 101, 113, "gap")
    try:
        wait(lambda: sql(h, "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
                             "AND state='idle in transaction'") == "12", proc)
        wait(lambda: int(sql(h, "SELECT last_value FROM attempts")) >= 24, proc, 25)
        assert sql(h, "SELECT count(*) FROM blocks") == "0"
        assert sql(h, "SELECT now()-last_heartbeat<interval '8 seconds' FROM _ton_indexer_leader") == "t"
        check(h, s, 100)
        Path(env["PGHOST"], "release").touch()
        wait(lambda: sql(s, "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
                             "AND wait_event='PgSleep'") == "1", proc)
        assert sql(h, "SELECT count(*) FROM blocks") == "0"
        assert "Timeout waiting for state COMMIT" in finish(proc)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    check(h, s)
    assert rows(h, s) == reference
    sql(s, "DROP TRIGGER slow ON _ton_state_watermark")
    print("Twelve concurrent history batches, heartbeat, timeout, delayed MC and slow state OK")

    # Restore state from an earlier point. Existing history must remain intact.
    sql(h, """CREATE FUNCTION reject() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'history rewritten'; END $$;
      CREATE TRIGGER protect BEFORE INSERT OR UPDATE OR DELETE ON blocks FOR EACH STATEMENT EXECUTE FUNCTION reject()""")
    sql(s, "DELETE FROM latest_account_states WHERE source_mc_seqno>104; UPDATE _ton_state_watermark SET value=104")
    expire(h)
    run(*args(h, s, 999))
    check(h, s)
    assert rows(h, s) == reference
    sql(h, "DROP TRIGGER protect ON blocks")

    # Crash between the two commits. Leave one durable block above the gap.
    sql(s, """CREATE FUNCTION reject() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'state replayed'; END $$;
      CREATE TRIGGER protect BEFORE UPDATE OF value ON _ton_state_watermark FOR EACH ROW EXECUTE FUNCTION reject()""")
    sql(h, """DELETE FROM blocks WHERE seqno>104 AND seqno<>109;
              UPDATE _ton_indexer_progress SET finalized_mc_seqno=104""")
    expire(h)
    run(*args(h, s, 999))
    check(h, s)
    assert rows(h, s) == reference
    sql(s, "DROP TRIGGER protect ON _ton_state_watermark")
    print("Both directions of recovery and an out-of-order durable block OK")

    # A candidate with a valid F must still recheck both W and the generation.
    release = Path(env["PGHOST"], "release")
    for change in ("value=112", "writer_epoch=gen_random_uuid()"):
        expire(h)
        release.unlink()
        proc = start(h, s, 999, 113, "handoff")
        try:
            while "Waiting for next block" not in proc.stderr.readline():
                assert proc.poll() is None
            sql(s, "UPDATE _ton_state_watermark SET " + change)
            epoch = sql(s, "SELECT writer_epoch FROM _ton_state_watermark")
            release.touch()
            assert "watermark or generation changed" in finish(proc, 2)
            assert sql(s, "SELECT writer_epoch FROM _ton_state_watermark") == epoch
            assert rows(h, s) == reference
            sql(s, "UPDATE _ton_state_watermark SET value=113")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    for last, (db, query, error) in enumerate([
        (s, "UPDATE _ton_state_watermark SET value=112", "state watermark regressed"),
        (s, "UPDATE _ton_state_watermark SET writer_epoch=gen_random_uuid()", "epoch changed"),
        (h, "UPDATE _ton_indexer_progress SET finalized_mc_seqno=112", "history progress regressed"),
    ], start=114):
        expire(h)
        proc = start(h, s, 999, last, "hold")
        wait(lambda: sql(h, "SELECT finalized_mc_seqno FROM _ton_indexer_progress") == str(last), proc)
        time.sleep(.5)
        sql(db, query)
        assert error in finish(proc, 86)
        sql(s, f"UPDATE _ton_state_watermark SET value={last}")
        sql(h, f"UPDATE _ton_indexer_progress SET finalized_mc_seqno={last}")
    expire(h)
    sql(h, "DELETE FROM _ton_indexer_progress")
    run(*args(h, s), error="Missing progress on populated history")
    expire(h)
    sql(h, f"INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,{last})")
    sql(s, "DELETE FROM _ton_state_watermark")
    run(*args(h, s), error="Missing watermark")
    print("Watchdog, stale epoch and lost progress checks OK")

    def snapshot(db, archive):
        sql(db, """INSERT INTO _ton_state_snapshot
            (id,mc_seqno,mc_root_hash,testnet,max_data_depth,shard_count,range_count)
            VALUES(1,12,repeat('a',64)::tonhash,false,0,1,1);
            INSERT INTO _ton_state_scan_ranges VALUES('masterchain',0,1);
            INSERT INTO latest_account_states(source_mc_seqno,account,hash,balance,account_status,last_trans_hash,last_trans_lt)
            VALUES(12,('0:'||repeat('1',64))::tonaddr,repeat('b',64)::tonhash,0,'active',repeat('0',64)::tonhash,1)""")
        if archive:
            sql(db, "UPDATE _ton_state_snapshot SET dns_from=1,dns_writers=0")
        run(psql, "-Xq", "-v", "seqno=12", "-v", "first=" + str(int(archive)),
            "-f", root / "init-state-watermark.sql", db=db)

    for local in (True, False):
        for archive in (True, False):
            name = f"snapshot_{int(local)}_{int(archive)}"
            h = create(name, "standalone" if local else "cold")
            s = h if local else create(name + "_state", "state")
            snapshot(s, archive)
            if archive:
                sql(h, """INSERT INTO blocks(workchain,shard,seqno,mc_block_seqno,root_hash,file_hash,gen_utime,start_lt,end_lt,tx_count,global_id)
                    SELECT -1,1,i,i,repeat('a',64)::tonhash,repeat('0',64)::tonhash,0,0,0,0,-239 FROM generate_series(1,12) i""")
                run(psql, "-Xq", "-v", "first=1", "-v", "last=12", "-f", root / "init-archive-progress.sql", db=h)
            run(*args(h, s, 999, 16))
            check(h, s, 16)
            assert sql(h, "SELECT min(seqno),max(seqno),count(*) FROM blocks") == ("1|16|16" if archive else "13|16|4")
            assert sql(s, "SELECT live_from,incomplete FROM _ton_state_watermark") == "13|f"

    h = create("wrong_snapshot", "standalone")
    snapshot(h, True)
    sql(h, """INSERT INTO blocks(workchain,shard,seqno,mc_block_seqno,root_hash,file_hash,gen_utime,start_lt,end_lt,tx_count,global_id)
              VALUES(-1,1,12,12,repeat('b',64)::tonhash,repeat('0',64)::tonhash,0,0,0,0,-239);
              INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,12)""")
    run(*args(h, h), error="root differs from snapshot")
    assert sql(h, "SELECT live_from IS NULL FROM _ton_state_watermark") == "t"

    h = create("interrupted", "standalone")
    sql(h, "INSERT INTO _ton_state_scan_ranges VALUES('masterchain',0,NULL)")
    run(*args(h, h), error="unpublished snapshot")
    assert not sql(h, "SELECT value FROM _ton_state_watermark")
    print("Standalone and split snapshot startup with and without history OK")

    h, c, s = create("hot_db", "hot"), create("cold_db", "cold"), create("shared_db", "state")
    sql(c, "INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,10)")
    run(Path(binary).with_name("test-archive-history"), "cold", db=c)
    snapshot(s, True)
    root_hash = sql(c, "SELECT root_hash FROM blocks WHERE seqno=12 AND workchain=-1")
    sources = dict(HOT_PG=h, COLD_PG=c, STATE_PG=s)
    run(root / "init-hot-history.sh", "11", extra=sources, error="Expected a published state")
    run(root / "init-hot-history.sh", "12", extra=sources, error="snapshot roots differ")
    sql(s, f"UPDATE _ton_state_snapshot SET mc_root_hash='{root_hash}'")
    # Recreate a column at the end to give hot and cold different physical layouts.
    sql(h, "ALTER TABLE validator_elections DROP COLUMN failed; "
           "ALTER TABLE validator_elections ADD COLUMN failed boolean NOT NULL")
    report = run(root / "init-hot-history.sh", "12", extra=sources)
    assert "Verified 8 tables at MC 12" in report and "|0" not in report, report
    elections = "SELECT to_jsonb(e) FROM validator_elections e ORDER BY election_id"
    assert sql(h, elections) == sql(c, elections) != ""
    events = "SELECT tx_hash FROM dns_auction_events ORDER BY tx_hash"
    assert sql(h, events) == sql(c, events) != ""
    run(root / "init-hot-history.sh", "12", extra=sources, error="empty hot history")
    check(h, s, 12)
    check(c, s, 12)
    run(*args(h, s, 13, 39))
    check(h, s, 39)
    expire(c)
    run(*args(c, c, 13, 40))
    assert sql(c, "SELECT finalized_mc_seqno FROM _ton_indexer_progress") == "40"
    check(h, s, 39)
    print("Eight snapshot tables and independent cold indexing OK")

    h, s = create("rotate_hot", "hot"), create("rotate_state", "state")
    split = "SELECT seqno,lt,utime FROM _ton_hot_cold_split"
    blocks = "SELECT min(seqno),max(seqno),count(*) FROM blocks WHERE workchain=-1"
    with index(h, s, 113, "keep"):
        assert not sql(h, split)
    # Catch up on startup, even without a new block. Publish two MCs before expiry.
    with index(h, s, 113) as proc:
        wait(lambda: sql(h, split) == "106|1050|1700000105", proc)
        assert sql(h, "SELECT now()-last_heartbeat > interval '20 seconds' FROM _ton_indexer_leader") == "t"
        assert sql(h, blocks) == "100|113|14"

    sql(h, """INSERT INTO dns_auction_events(tx_hash,tx_lt,tx_now,mc_seqno,nft_item_address,claimed,released)
              VALUES(repeat('a',64)::tonhash,1010,1700000101,101,('0:'||repeat('1',64))::tonaddr,true,false);
              INSERT INTO blocks(workchain,shard,seqno,mc_block_seqno,end_lt,gen_utime,root_hash,file_hash,start_lt,tx_count,global_id)
              VALUES(0,1,1,106,9999,1800000000,repeat('a',64)::tonhash,repeat('b',64)::tonhash,0,0,-239);
              CREATE SEQUENCE attempts;
              CREATE FUNCTION reject_once() RETURNS trigger LANGUAGE plpgsql AS $$
              BEGIN
                IF nextval('attempts') = 1 THEN RAISE EXCEPTION 'split failed'; END IF;
                RETURN NEW;
              END $$;
              CREATE TRIGGER reject_once BEFORE INSERT ON _ton_hot_cold_split
                FOR EACH ROW WHEN (NEW.seqno > 106) EXECUTE FUNCTION reject_once()""")
    with index(h, s, 125) as proc:
        wait(lambda: sql(h, "SELECT is_called FROM attempts") == "t", proc)
        assert sql(h, split) == "106|1050|1700000105"
        assert sql(h, blocks) == "100|125|26"
        # Block one DROP. Other sessions must see the split before any partition disappears.
        with subprocess.Popen([psql, "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", h], env=env,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as lock:
            lock.stdin.write("BEGIN; LOCK message_contents_hot_p_100_105 IN ACCESS SHARE MODE; SELECT 1;\n")
            lock.stdin.flush()
            assert lock.stdout.readline().strip() == "1"
            wait(lambda: sql(h, split) == "116|9999|1800000000", proc, 15)
            time.sleep(.4)
            assert sql(h, blocks) == "100|125|26"
            lock.communicate("ROLLBACK;\n", timeout=5)
        wait(lambda: sql(h, blocks) == "115|125|11", proc, 15)
        for table in ("blocks", "messages", "message_contents_hot", "traces", "actions", "action_accounts"):
            for lo in (100, 105, 110, 115):
                assert sql(h, f"SELECT to_regclass('{table}_p_{lo}_{lo+5}') IS NULL") == ("t" if lo < 115 else "f")
        check(h, s, 125)

    with index(h, s, 130) as proc:
        wait(lambda: sql(h, blocks) == "120|130|11", proc)
        assert sql(h, split) == "121|9999|1800000000"
        assert sql(h, "SELECT mc_seqno FROM dns_auction_events") == "101"
    for role in ("cold", "standalone"):
        db = create("keep_" + role, role)
        with index(db, db, 125):
            assert sql(db, blocks) == "100|125|26"
    # Accumulate more than one maintenance pass, then restart with no new blocks.
    with index(h, s, 215, "keep"):
        assert sql(h, blocks) == "120|215|96"
    with index(h, s, 215) as proc:
        wait(lambda: sql(h, blocks) == "200|215|16", proc)
        assert sql(h, split) == "206|9999|1800000000"
        wait(lambda: sql(h, blocks) == "205|215|11", proc)
        check(h, s, 215)
    print("Hot split before DROP, retry without new blocks, guard and retention OK")


if __name__ == "__main__":
    if os.geteuid() == 0:
        sys.exit(77)
    binary, initdb, pg_ctl, migrate = sys.argv[1:]
    with temporary_server(initdb, pg_ctl) as env:
        suite(env, binary, migrate, str(Path(initdb).with_name("psql")))
