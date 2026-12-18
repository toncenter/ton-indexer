"""Production archive writer, sparse events, COPY rollback and lost COMMIT."""
import asyncio
import os
import subprocess
import sys
from pathlib import Path

from pg_connection_actor import fault, temporary_server


def exercise(binary, env, psql):
    def sql(query):
        return subprocess.check_output([psql, "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", query],
                                       env=env, text=True).strip()

    # Failed input and even an error after successful history/action inserts
    # must leave the entire sparse batch absent, including the empty block.
    sql("ALTER TABLE action_accounts ADD CONSTRAINT reject_all CHECK (false)")
    for mode, message in [("incomplete", "skipped_incomplete"), ("missing", "Missing block classification"),
                          ("omitted", "Missing trace classification"), ("no-rescue", "No actions or unknown"),
                          ("rejected", "Cannot persist actions")]:
        proc = subprocess.run([binary, mode], env=env, text=True, cwd=env["PGHOST"],
                              capture_output=True, timeout=20)
        assert proc.returncode and message in proc.stderr, proc.stderr
        for table in ("blocks", "traces", "actions", "action_accounts", "_classifier_failed_traces"):
            assert sql(f"SELECT count(*) FROM {table}") == "0", (mode, table)
    # pg_current_xact_id() reports the top-level xid even inside a savepoint.
    sql("""
        ALTER TABLE action_accounts DROP CONSTRAINT reject_all;
        ALTER TABLE actions ADD CONSTRAINT test_reject CHECK (type <> 'reject');
        CREATE FUNCTION check_xid() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE history_xid xid;
        BEGIN
          SELECT xmin INTO STRICT history_xid FROM blocks WHERE workchain=-1 AND seqno=NEW.trace_mc_seqno_end;
          IF history_xid <> pg_current_xact_id()::xid THEN
            RAISE EXCEPTION 'wrong transaction for %', TG_TABLE_NAME;
          END IF;
          RETURN NEW;
        END $$;
        CREATE TRIGGER check_xid BEFORE INSERT ON actions FOR EACH ROW EXECUTE FUNCTION check_xid();
        CREATE TRIGGER check_xid BEFORE INSERT ON action_accounts FOR EACH ROW EXECUTE FUNCTION check_xid();
        CREATE SEQUENCE attempts;
        CREATE FUNCTION fail_twice() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE attempt bigint := nextval('attempts');
        BEGIN
          IF attempt = 1 THEN RAISE serialization_failure;
          ELSIF attempt = 2 THEN RAISE SQLSTATE '40003'; END IF;
          RETURN NULL;
        END $$;
        CREATE TRIGGER fail_twice BEFORE INSERT ON messages FOR EACH STATEMENT EXECUTE FUNCTION fail_twice();
    """)
    # Lose the reply to the only COMMIT of the sparse batch.
    asyncio.run(fault(binary, env, "lost-commit"))
    assert sql("SELECT count(*) FROM _classifier_failed_traces") == "2"
    assert sql("SELECT array_agg(type ORDER BY end_lt) FROM actions") == "{unknown,valid,unknown,unknown,unknown}"
    assert sql("SELECT count(*) FROM action_accounts WHERE trace_end_utime=4294967295") == "5"
    assert sql("SELECT success,encode(payload,'hex') FROM actions WHERE trace_mc_seqno_end=10") == "f|0180"
    assert sql("SELECT type FROM actions WHERE end_lt=92") == "unknown"
    assert sql("SELECT count(*) FROM action_accounts WHERE trace_mc_seqno_end=11") == "1"
    assert sql("SELECT last_value FROM attempts") == "3"
    assert sql("SELECT array_agg(seqno ORDER BY seqno) FROM blocks") == "{5,9,10,11}"
    assert sql("SELECT count(*) FROM messages") == "5"
    assert sql("SELECT count(*) FROM message_contents") == "2"
    coins, uint64, stamp = 2**120 - 1, 2**64 - 1, 2**32 - 1
    assert sql("SELECT gen_utime,global_balance FROM blocks WHERE seqno=11") == f"{stamp}|{coins}"
    assert sql("SELECT now,total_fees,account_state_status_before,account_state_balance_after "
               "FROM transactions") == f"{stamp}|{coins}|nonexist|0"
    assert sql("SELECT import_fee FROM messages WHERE direction='in'") == str(coins)
    assert sql("SELECT count(*) FROM pq_key_publications") == "1"
    assert sql("SELECT network_global_id,created_at,encode(ml_dsa_44_hash,'hex'),"
               "encode(slh_dsa_sha2_192s_hash,'hex') FROM pq_key_publications p "
               "JOIN messages m USING(msg_hash,created_at) WHERE NOT m.bounced AND m.direction='out'") == (
        f"-239|{stamp}|" + "ab"*64 + "|" + "5c"*64)
    assert sql("SELECT amount FROM nominator_pool_events") == str(coins)
    for table in ("jetton_burns", "nominator_pool_validator_events", "validator_events"):
        assert sql(f"SELECT query_id,amount,tx_now FROM {table}") == f"{uint64}|{coins}|{stamp}"
    assert sql("SELECT custom_payload = body FROM jetton_burns JOIN messages USING(tx_hash) "
               "JOIN message_contents ON hash=body_hash WHERE direction='in'") == "t"
    for table, field in (("validator_elections", "total_stake"), ("validator_election_participants", "stake"),
                         ("validator_cycles", "total_stake"), ("validator_cycle_members", "stake")):
        assert sql(f"SELECT source_mc_seqno,{field} FROM {table}") == f"11|{coins}"
    assert sql("SELECT source_mc_seqno,encode(convert_to(description_boc,'UTF8'),'hex'),paid FROM validator_complaints") == (
        "11|" + b"escaped\\text\t\n\r".hex() + "|" + str(coins))
    assert sql("SELECT total_weight FROM validator_cycles") == str(uint64)
    assert sql("SELECT unfreeze_utime,total_stake,bonuses FROM validator_round_results") == f"{stamp}|{coins}|{coins}"
    # A reclassified action need not have the original identity. Replaying
    # history must not add back the original or duplicate failure records.
    sql("DELETE FROM action_accounts WHERE action_end_lt=91; DELETE FROM actions WHERE end_lt=91")
    subprocess.run([binary, "replay"], env=env, timeout=20, check=True)
    assert sql("SELECT count(*) FROM actions WHERE end_lt=91") == "0"
    assert sql("SELECT count(*) FROM _classifier_failed_traces") == "2"
    print("archive transaction recovery, snapshots, events and PQ OK")


def main():
    binary, initdb, pg_ctl, migrate = sys.argv[1:]
    if os.geteuid() == 0:
        return 77
    with temporary_server(initdb, pg_ctl) as env:
        subprocess.run([migrate, "--pg", "dbname=postgres", "--role", "cold"], env=env, check=True)
        exercise(binary, env, str(Path(initdb).with_name("psql")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
