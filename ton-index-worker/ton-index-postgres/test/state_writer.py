"""Run StateWriter against an isolated cluster or new pgton scratch databases."""
import asyncio
import base64
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from pg_connection_actor import fault, temporary_server

tables = ("latest_account_states", "account_codes", "contract_methods", "nft_items", "dns_entries",
          "dns_wallet_writers", "getgems_nft_sales", "getgems_nft_auctions", "jetton_wallets",
          "vesting_contracts", "vesting_whitelist")
epoch = "aabbccdd-0000-4000-8000-000000000001"
successor = "aabbccdd-0000-4000-8000-000000000002"


def exercise(binary, migrate, env, psql, prefix, external, role):
    if not re.fullmatch("[a-z][a-z0-9_]{0,32}", prefix):
        raise ValueError("invalid prefix")
    db = dict(env, PGDATABASE=prefix + "_" + role, WRITER_EPOCH=epoch)
    command = [psql, "-XqAt", "-v", "ON_ERROR_STOP=1"]

    def sql(query):
        return subprocess.check_output(command + ["-c", query], env=db, text=True, timeout=10).strip()

    def run(mode):
        subprocess.run([binary, mode], env=db, check=True, timeout=30)

    def reset():
        sql(f"""TRUNCATE {','.join(tables)}, commits;
                UPDATE _ton_state_watermark SET value=100,writer_epoch='{epoch}';
                TRUNCATE commits""")

    def check_empty():
        assert sql("SELECT value FROM _ton_state_watermark") == "100"
        for table in tables:
            assert sql(f"SELECT count(*) FROM {table}") == "0", table

    subprocess.run(command + ["-c", "CREATE DATABASE " + db["PGDATABASE"]], env=env, check=True)
    subprocess.run([migrate, "--pg", "dbname=" + db["PGDATABASE"], "--role", role], env=db, check=True)
    if role == "state":
        # Session staging inherits physical column order from the target.
        sql("ALTER TABLE vesting_whitelist DROP COLUMN source_mc_seqno; "
            "ALTER TABLE vesting_whitelist ADD COLUMN source_mc_seqno integer NOT NULL")
    sql(f"""INSERT INTO _ton_state_watermark(id,value,writer_epoch) VALUES(1,100,'{epoch}');
        CREATE TABLE commits(mc int PRIMARY KEY, owners text, accounts int, stage oid);
        CREATE FUNCTION observe() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          INSERT INTO commits SELECT NEW.value,
             (SELECT lower(string_agg(right(real_owner::text,1),'' ORDER BY address::text)) FROM nft_items),
             (SELECT count(*) FROM latest_account_states),
             to_regclass('pg_temp.stage_jetton_wallets')::oid;
          RETURN NEW;
        END $$;
        CREATE TRIGGER observe AFTER UPDATE OF value ON _ton_state_watermark FOR EACH ROW EXECUTE FUNCTION observe()""")

    data_boc = "SELECT data_boc::text FROM latest_account_states WHERE account::text LIKE '0:888%'"
    expected_boc = subprocess.check_output([binary, "prefetch"], env=db, timeout=30).strip()
    assert base64.b64decode(sql(data_boc), validate=True) == base64.b64decode(expected_boc, validate=True)
    reset()
    run("depth")
    assert sql("SELECT count(*) FROM latest_account_states WHERE account::text LIKE '0:888%' AND data_boc IS NULL") == "1"
    reset()
    run("read-error")
    check_empty()

    expected = None
    modes = ["single", "batch", "random", "stream"]
    if not external:
        modes.append("reconnect")
    for mode in modes:
        reset()
        if mode == "reconnect":
            asyncio.run(fault(binary, db, "idle-disconnect", client_mode=mode))
        else:
            run(mode)
        assert sql("SELECT value,writer_epoch FROM _ton_state_watermark") == "106|" + epoch
        if mode in ("single", "reconnect"):
            assert sql("SELECT mc,owners FROM commits ORDER BY mc").splitlines() == [
                "101|34c", "102|ab", "103|3ba", "104|34a", "105|343", "106|343"]
            assert sql("SELECT count(stage),count(DISTINCT stage) FROM commits") == (
                "6|2" if mode == "reconnect" else "6|1")
        if mode == "batch":
            assert sql("SELECT mc FROM commits") == "106"
        assert sql("SELECT count(*) FROM latest_account_states") == "5"
        assert sql("SELECT count(*) FROM account_codes") == "3"
        assert sql("SELECT count(*) FROM contract_methods") == "3"
        assert sql("SELECT count(*) FROM dns_entries") == "2"
        assert sql("SELECT count(*) FROM getgems_nft_sales") == "0"
        assert sql("SELECT count(*) FROM getgems_nft_auctions") == "0"
        assert sql("SELECT count(*) FROM vesting_whitelist") == "0"
        assert sql("SELECT count(*) FROM vesting_contracts") == "1"
        assert sql("SELECT balance FROM jetton_wallets") == "333"
        assert sql("SELECT balance FROM latest_account_states WHERE account::text LIKE '0:555%'") == "103"
        assert sql("""SELECT balance, balance_extra_currencies->>'42', last_trans_lt, source_mc_seqno
                      FROM latest_account_states
                      WHERE account::text LIKE '0:111%'""") == f"{2**120-1}|10000|1050|105"
        assert sql("SELECT balance,balance_extra_currencies IS NULL FROM latest_account_states "
                   "WHERE account::text LIKE '0:222%'") == "0|t"
        assert sql("""SELECT lower(right(writer::text,1)),write_lt,source_mc_seqno,write_op
                      FROM dns_wallet_writers ORDER BY write_lt""") == "c|1009|101|change_dns_record\nd|1040|104|edit_content"
        rows = {table: sql(f"SELECT to_jsonb(t)-'id' FROM {table} t ORDER BY 1") for table in tables}
        if expected is None:
            expected = rows
        assert rows == expected, [table for table in tables if rows[table] != expected[table]]
    print("state rows, code, methods, ownership, DNS, deletion/recreation and empty MC passed")

    reset()
    run("full")
    assert sql("SELECT mc FROM commits ORDER BY mc") == "356\n357"
    reset()
    run("limits")
    assert sql("SELECT mc FROM commits ORDER BY mc") == "101\n102"
    reset()
    run("cancel")
    run("missing")
    run("orphan")
    check_empty()
    sql("ALTER TABLE dns_wallet_writers ADD CONSTRAINT reject_change CHECK (false)")
    run("failure")
    check_empty()
    sql("ALTER TABLE dns_wallet_writers DROP CONSTRAINT reject_change")
    sql("UPDATE _ton_state_watermark SET value=99")
    run("failure")
    assert sql("SELECT value FROM _ton_state_watermark") == "99"
    assert sql("SELECT count(*) FROM latest_account_states") == "0"
    reset()

    # Stop after account COPY but before the writer's final compare-and-swap.
    sql("""CREATE FUNCTION pause_state() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM pg_advisory_xact_lock(775522); RETURN NULL; END $$;
           CREATE TRIGGER pause_state AFTER INSERT ON latest_account_states
             FOR EACH STATEMENT EXECUTE FUNCTION pause_state()""")
    with subprocess.Popen(command, stdin=subprocess.PIPE, text=True, stdout=subprocess.DEVNULL, env=db) as holder:
        holder.stdin.write("SELECT pg_advisory_lock(775522);\n")
        holder.stdin.flush()

        def await_lock(granted):
            for _ in range(100):
                if sql(f"""SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid=775522
                           AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                           AND granted={granted}""") == "1":
                    return
                time.sleep(.03)
            raise AssertionError("writer did not reach the expected lock")

        await_lock(True)
        with subprocess.Popen([binary, "failure"], env=db) as old:
            try:
                await_lock(False)
                check_empty()
                sql(f"UPDATE _ton_state_watermark SET writer_epoch='{successor}'")
            finally:
                holder.stdin.close()
                holder.wait(timeout=5)
                old.wait(timeout=15)
            assert old.returncode == 0
    check_empty()
    sql("DROP TRIGGER pause_state ON latest_account_states")
    db["WRITER_EPOCH"] = successor
    run("batch")
    assert sql("SELECT value,writer_epoch FROM _ton_state_watermark") == "106|" + successor
    print("backpressure, missing input, rollback and writer takeover passed")

    db["WRITER_EPOCH"] = epoch
    reset()
    sql("""CREATE SEQUENCE attempts;
           CREATE FUNCTION retry() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN IF nextval('attempts')=1 THEN RAISE serialization_failure; END IF; RETURN NULL; END $$;
           CREATE TRIGGER retry AFTER INSERT ON latest_account_states FOR EACH STATEMENT EXECUTE FUNCTION retry()""")
    run("batch")
    assert sql("SELECT last_value FROM attempts") == "2"
    assert sql("SELECT mc FROM commits") == "106"
    if not external:
        reset()
        asyncio.run(fault(binary, db, "lost-commit", client_mode="lost"))
        assert sql("SELECT value FROM _ton_state_watermark") == "101"
        assert sql("SELECT mc FROM commits") == "101"
        assert sql("SELECT count(*) FROM latest_account_states") == "6"
        print("lost COMMIT response invalidated waiters without replay")
    if role == "standalone":
        assert sql("SELECT count(*) FROM blocks") == "0"
        assert sql("SELECT count(*) FROM _ton_indexer_progress") == "0"
    print(f"state writer OK ({role})")


if __name__ == "__main__":
    if len(sys.argv) == 2:
        folder = Path("build/ton-index-worker/ton-index-postgres")
        for role in ("state", "standalone"):
            exercise(folder / "test-state-writer", folder / "ton-index-postgres-migrate",
                     dict(os.environ, PGDATABASE="postgres"), "psql", sys.argv[1], True, role)
    else:
        if os.geteuid() == 0:
            sys.exit(77)
        binary, initdb, pg_ctl, migrate = sys.argv[1:]
        with temporary_server(initdb, pg_ctl) as env:
            for role in ("state", "standalone"):
                exercise(binary, migrate, env, Path(initdb).with_name("psql"), "test", False, role)
