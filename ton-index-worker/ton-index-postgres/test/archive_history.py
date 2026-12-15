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

    # The sequence survives rollback. Both failed COPYs must release the
    # transaction and roll back all earlier tables before the next attempt.
    sql("""
        ALTER TABLE actions ADD CONSTRAINT test_reject CHECK (type <> 'reject');
        -- A pending row must share the history xid. The completion marker
        -- must observe both committed history and a different xid.
        CREATE FUNCTION check_xid() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE history_xid xid;
        BEGIN
          SELECT xmin INTO STRICT history_xid FROM blocks WHERE workchain=-1 AND seqno=NEW.mc_seqno;
          IF (history_xid = pg_current_xact_id()::xid) <> (TG_TABLE_NAME = '_classifier_block_issues') THEN
            RAISE EXCEPTION 'wrong transaction for %', TG_TABLE_NAME;
          END IF;
          RETURN NEW;
        END $$;
        CREATE TRIGGER pending BEFORE INSERT ON _classifier_block_issues FOR EACH ROW
          WHEN (NEW.reason = 'live_write_pending') EXECUTE FUNCTION check_xid();
        CREATE TRIGGER marker BEFORE INSERT ON _blocks_classified FOR EACH ROW EXECUTE FUNCTION check_xid();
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
    # Lose the replies to both the history and the classifier commits.
    asyncio.run(fault(binary, env, "lost-commit", drop_count=2))
    assert sql("SELECT array_agg(mc_seqno ORDER BY mc_seqno) FROM _blocks_classified") == "{5,9,10}"
    assert sql("SELECT mc_seqno,reason FROM _classifier_block_issues") == "11|skipped_incomplete"
    assert sql("SELECT count(*) FROM _classifier_failed_traces") == "1"
    assert sql("SELECT array_agg(type ORDER BY end_lt) FROM actions") == "{unknown,valid,unknown}"
    assert sql("SELECT count(*) FROM action_accounts WHERE trace_end_utime=4294967295") == "3"
    assert sql("SELECT success,encode(payload,'hex') FROM actions WHERE trace_mc_seqno_end=10") == "f|0180"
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
