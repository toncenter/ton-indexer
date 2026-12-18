"""Exercise lease acquisition, renewal and fencing through the live insert manager."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import subprocess
import sys
import time

from pg_connection_actor import temporary_server


def handoff(env, binary, migrate, psql, history, role, state):
    work = Path(env["PGHOST"], history)
    work.mkdir()

    def sql(db, query):
        return subprocess.check_output([psql, "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", db, "-c", query],
                                       env=env, text=True, timeout=5).strip()

    def create(db, kind):
        sql("postgres", "CREATE DATABASE " + db)
        subprocess.run([migrate, "--role", kind], env=dict(env, PGDATABASE=db), check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=15)

    @contextmanager
    def worker(name, last, mode="handoff"):
        args = [binary, "dbname=" + history, "dbname=" + state if state and state != history else "-",
                "101", str(last), mode]
        log = work / name
        with log.open("w") as output:
            proc = subprocess.Popen(args, cwd=work, env=env, stderr=output)
            try:
                yield proc
            except Exception:
                print(history, name, log.read_text()[-1500:], file=sys.stderr)
                raise
            finally:
                if proc.poll() is None:
                    proc.terminate()
                proc.wait(timeout=5)

    def wait(proc, condition, timeout=8):
        deadline = time.monotonic() + timeout
        while not condition():
            assert proc.poll() is None and time.monotonic() < deadline, history
            time.sleep(.1)

    def lease():
        return sql(history, "SELECT leader_worker_id,last_heartbeat FROM _ton_indexer_leader").split("|")

    def epoch():
        return sql(state, "SELECT writer_epoch FROM _ton_state_watermark") if state else None

    def check(seqno):
        assert sql(history, "SELECT finalized_mc_seqno FROM _ton_indexer_progress") == str(seqno)
        assert sql(history, "SELECT count(*) FROM blocks WHERE workchain=-1") == str(seqno - 100)
        if state:
            assert sql(state, "SELECT value FROM _ton_state_watermark") == str(seqno)
            assert sql(state, "SELECT count(*) FROM latest_account_states") == str(seqno - 100)

    create(history, role)
    if state and state != history:
        create(state, "state")

    replay = history == "replay"
    if replay:
        with worker("seed", 101, "run") as seed:
            assert seed.wait(timeout=8) == 0
        sql(state, "DELETE FROM latest_account_states; UPDATE _ton_state_watermark SET value=100")
        sql(history, "UPDATE _ton_indexer_leader SET last_heartbeat=now()-interval '1 minute'")

    # Make the first write outlive the lease, including a pure W < F recovery.
    target = state if replay else history
    table = "latest_account_states" if replay else "blocks"
    sql(target, f"""CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_sleep(23); RETURN NEW; END $$;
        CREATE TRIGGER slow BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION slow()""")

    with ExitStack() as workers:
        initial, generation = lease(), epoch()
        lagging = workers.enter_context(worker("lagging", 100))
        wait(lagging, lambda: "Waiting for next block" in (work / "lagging").read_text())
        assert lease() == initial
        if generation:
            assert epoch() == generation
        generation = epoch()

        writer = workers.enter_context(worker("writer", 101))
        wait(writer, lambda: sql(target, "SELECT count(*) FROM pg_stat_activity WHERE "
                                 "datname=current_database() AND wait_event='PgSleep'") == "1")
        owner, stamp = lease()
        assert owner != initial[0]
        if state:
            assert epoch() != generation
        successor = workers.enter_context(worker("successor", 102, "run"))
        time.sleep(21)
        assert successor.poll() is None and writer.poll() is None
        current, heartbeat = lease()
        assert current == owner and heartbeat != stamp
        assert sql(history, "SELECT now()-last_heartbeat < interval '8 seconds' FROM _ton_indexer_leader") == "t"
        wait(writer, lambda: "Waiting for next block" in (work / "writer").read_text())
        sql(target, f"DROP TRIGGER slow ON {table}")
        wait(writer, lambda: sql(history, "SELECT finalized_mc_seqno FROM _ton_indexer_progress") == "101")
        check(101)

        idle, generation = lease(), epoch()
        time.sleep(6)
        assert lease() == idle and epoch() == generation
        assert successor.wait(timeout=18) == 0
        assert writer.poll() is None and lagging.poll() is None
        check(102)
        assert lease()[0] != owner
        if state:
            assert epoch() != generation

        # Both the stale candidate and the former leader must restart before writing.
        after = lease(), epoch()
        (work / "release").touch()
        assert lagging.wait(timeout=5) == 2
        assert writer.wait(timeout=5) == 2
        assert (lease(), epoch()) == after
        check(102)
    print(history, "idle start, long write, idle handoff and fencing OK")


if __name__ == "__main__":
    if os.geteuid() == 0:
        sys.exit(77)
    binary, initdb, pg_ctl, migrate = sys.argv[1:]
    cases = [("standalone", "standalone", "standalone"), ("hot", "hot", "hot_state"),
             ("split", "cold", "cold_state"), ("cold", "cold", None), ("replay", "cold", "replay_state")]
    with temporary_server(initdb, pg_ctl) as env, ThreadPoolExecutor(max_workers=len(cases)) as pool:
        tests = [pool.submit(handoff, env, binary, migrate, Path(initdb).with_name("psql"), *case) for case in cases]
        for test in tests:
            test.result()
