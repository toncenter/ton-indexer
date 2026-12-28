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
        for table in ("blocks", "traces", "actions", "action_accounts", "_classifier_failed_traces", "dns_auction_events"):
            assert sql(f"SELECT count(*) FROM {table}") == "0", (mode, table)
    # pg_current_xact_id() reports the top-level xid even inside a savepoint.
    sql("""
        ALTER TABLE action_accounts DROP CONSTRAINT reject_all;
        ALTER TABLE action_accounts ADD CONSTRAINT test_reject CHECK (type <> 'reject');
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
    assert sql("SELECT count(*) FROM action_accounts WHERE trace_end_utime=4294967295") == "6"
    assert sql("""SELECT count(*), count(*) FILTER (WHERE aa.is_trace_initiator),
                         bool_and(aa.is_trace_initiator = (aa.account = t.root_account))
                  FROM action_accounts aa JOIN traces t ON t.trace_id=aa.trace_id
                      AND t.mc_seqno_end=aa.trace_mc_seqno_end""") == "6|5|t"
    assert sql("SELECT account FROM action_accounts WHERE action_end_lt=91 AND is_trace_initiator") == "-1:" + "A"*64
    assert sql("SELECT count(*) FROM actions a JOIN action_accounts aa USING(trace_id,action_id,trace_mc_seqno_end) "
               "WHERE aa.account=ANY(a.accounts) AND aa.type=a.type") == "6"
    assert sql("""SELECT amount,value,opcode,source,destination,asset,asset2 IS NULL,encode(payload,'hex'),
                         tx_hashes=ARRAY[action_id,parent_action_id],ancestor_type=ARRAY['p,1','p2']::varchar[],
                         trace_external_hash_norm=parent_action_id,trace_external_hash<>parent_action_id,
                         accounts=ARRAY[('-1:'||repeat('A',64))::tonaddr,('0:'||repeat('0',64))::tonaddr]
                  FROM actions WHERE end_lt=91""") == (
        f"{2**256-1}|-123450000|-123|var$-1:9:AB8|ext$5:F8|addr_none|t|0100ff|t|t|t|t|t")
    assert sql("SELECT count(*) FROM actions WHERE type='unknown' AND tx_hashes='{}' AND ancestor_type='{}' "
               "AND amount IS NULL AND value IS NULL AND opcode IS NULL AND parent_action_id IS NULL") == "4"
    assert sql("SELECT success,encode(payload,'hex') FROM actions WHERE trace_mc_seqno_end=10") == "f|0180"
    assert sql("SELECT type FROM actions WHERE end_lt=92") == "unknown"
    assert sql("SELECT f.error FROM _classifier_failed_traces f JOIN actions a USING (trace_id) "
               "WHERE a.end_lt=92") == "x" * 196 + "€"
    assert sql("SELECT count(*) FROM action_accounts WHERE trace_mc_seqno_end=11") == "1"
    assert sql("SELECT last_value FROM attempts") == "3"
    assert sql("SELECT array_agg(seqno ORDER BY seqno) FROM blocks") == "{5,9,10,11}"
    assert sql("SELECT count(*) FROM messages") == "5"
    assert sql("SELECT count(*) FROM message_contents") == "2"
    coins, uint64, stamp = 2**120 - 1, 2**64 - 1, 2**32 - 1
    assert sql("SELECT gen_utime,global_balance FROM blocks WHERE seqno=11") == f"{stamp}|{coins}"
    assert sql("SELECT now,total_fees,account_state_status_before,account_state_status_after,"
               "account_state_balance_before,account_state_balance_after "
               "FROM transactions") == f"{stamp}|{coins}|nonexist|nonexist|0|0"
    assert sql("SELECT total_fees_extra_currencies IS NULL,account_state_balance_extra_currencies_before IS NULL,"
               "account_state_balance_extra_currencies_after IS NULL,credit_extra_currencies->>'42',"
               "compute_vm_init_state_hash IS NULL,compute_vm_final_state_hash IS NOT NULL "
               "FROM transactions") == f"t|t|t|{coins}|t|t"
    assert sql("SELECT value_extra_currencies->>'42' FROM messages WHERE value IS NOT NULL") == str(coins)
    assert sql("SELECT value_extra_currencies->>'42' FROM actions WHERE type='valid'") == str(coins)
    assert sql("SELECT count(value_extra_currencies) FROM actions WHERE type='unknown'") == "0"
    assert sql("SELECT import_fee FROM messages WHERE direction='in'") == str(coins)
    assert sql("SELECT mc_seqno,claimed,released,bid_amount,opens,auction_end_time,refund_amount "
               "FROM dns_auction_events") == f"11|t|t|{coins}|release|{stamp}|{coins}"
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
    for table, field in (("validator_elections", "total_stake"), ("validator_election_participants", "stake")):
        assert sql(f"SELECT source_mc_seqno,{field} FROM {table}") == f"11|{coins}"
    # MC 9 announces the set. The cycle and its members must commit together.
    def cycle_rows():
        return sql("""SELECT c.source_mc_seqno,m.source_mc_seqno,c.total_stake,m.stake,c.xmin=m.xmin
                      FROM validator_cycles c JOIN validator_cycle_members m USING (utime_since)""")
    initial = cycle_rows()
    assert initial == f"9|9|{coins}|{coins}|t"
    assert sql("SELECT election_id,utime_since FROM validator_cycles") == "99|100"
    assert sql("SELECT source_mc_seqno,description_boc,paid,severity,suggested_fine_part FROM validator_complaints") == (
        f"11|te6ccgEBAQEAAgAAAA==|{coins}|{stamp}|{stamp}")
    assert sql("SELECT total_weight,max_stake_factor FROM validator_cycles") == f"{uint64}|{stamp}"
    assert sql("SELECT max_factor FROM validator_election_participants p JOIN validator_complaints c "
               "USING (validator_pubkey) WHERE p.adnl_addr=c.complaint_hash AND c.vset_id=p.validator_pubkey") == str(stamp)
    assert sql("SELECT parent_action_id = (SELECT trace_id FROM actions WHERE end_lt=90) FROM actions WHERE end_lt=91") == "t"
    assert sql("SELECT unfreeze_utime,total_stake,bonuses FROM validator_round_results") == f"{stamp}|{coins}|{coins}"
    def classification():
        return [sql(f"SELECT to_jsonb(t) FROM {table} t ORDER BY to_jsonb(t)")
                for table in ("actions", "action_accounts", "_classifier_failed_traces", "dns_auction_events")]

    sql("""
        DROP TRIGGER check_xid ON actions;
        DROP TRIGGER check_xid ON action_accounts;
        INSERT INTO _classifier_failed_traces(trace_id, broken, error)
        SELECT trace_id, false, 'earlier diagnosis' FROM actions WHERE end_lt=92;
    """)
    expected = classification()
    # Seed a different action identity, a stale account for a retained action,
    # and stale rows in block 5, whose new classification is empty.
    sql("""
        UPDATE actions SET action_id=(repeat('A',43)||'=')::tonhash, type='obsolete' WHERE end_lt=91;
        UPDATE action_accounts SET action_id=(repeat('A',43)||'=')::tonhash WHERE action_end_lt=91;
        UPDATE action_accounts SET account=('0:'||repeat('1',64))::tonaddr WHERE action_end_lt=92;
        UPDATE actions SET trace_mc_seqno_end=5 WHERE end_lt=90;
        UPDATE action_accounts SET trace_mc_seqno_end=5 WHERE action_end_lt=90;
    """)
    previous = classification()
    # --force repairs missing stakes even when the source MC is unchanged.
    sql("UPDATE validator_cycles SET total_stake=NULL; UPDATE validator_cycle_members SET stake=NULL")
    subprocess.run([binary, "replay-raw"], env=env, timeout=20, check=True)
    assert classification() == previous
    assert cycle_rows() == initial

    # Older workers also wrote later snapshots. A failed replay must roll back both repairs.
    sql("UPDATE validator_cycles SET source_mc_seqno=11; UPDATE validator_cycle_members SET source_mc_seqno=11")
    sql("ALTER TABLE action_accounts ADD CONSTRAINT fail_replay CHECK (action_end_lt <> 91) NOT VALID")
    proc = subprocess.run([binary, "replay"], env=env, cwd=env["PGHOST"], capture_output=True, text=True, timeout=20)
    assert proc.returncode and "Cannot persist actions" in proc.stderr, proc.stderr
    assert classification() == previous
    assert cycle_rows() == f"11|11|{coins}|{coins}|t"
    sql("ALTER TABLE action_accounts DROP CONSTRAINT fail_replay")

    # The first statement on a new writer reads the two type OIDs.
    proc = subprocess.run([binary, "replay"], env=dict(env, PGOPTIONS="-c search_path=pg_catalog"),
                          cwd=env["PGHOST"], capture_output=True, text=True, timeout=20)
    assert proc.returncode and "Cannot read action type OIDs" in proc.stderr, proc.stderr
    assert "42704" in proc.stderr and "Retrying action type OID" not in proc.stderr, proc.stderr
    asyncio.run(fault(binary, env, "lost-oid", drop_count=4, client_mode="replay",
                      expected_error=b"Cannot read action type OIDs"))
    assert classification() == previous

    # Both blocks already exist when the COMMIT reply is lost. Repeating the
    # replacement must restore the exact rows and keep diagnostics idempotent.
    asyncio.run(fault(binary, env, "lost-commit", client_mode="replay"))
    assert classification() == expected
    asyncio.run(fault(binary, env, "lost-oid", drop_count=3, client_mode="replay"))
    assert classification() == expected
    assert cycle_rows() == initial
    # A pre-existing root alone cannot confirm a metrics backfill. Losing
    # the COMMIT reply must not cause a second UPSERT or any MCH replacement.
    proc = subprocess.run([binary, "conflict"], env=env, cwd=env["PGHOST"], capture_output=True, text=True, timeout=20)
    assert proc.returncode and "Conflicting masterchain block" in proc.stderr, proc.stderr
    assert sql("SELECT count(*) FROM gramstat.account_deltas") == "0"
    sql("""
        CREATE SEQUENCE metrics_attempts;
        CREATE FUNCTION uncertain_metrics() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF nextval('metrics_attempts') IN (1, 3) THEN RAISE SQLSTATE '40003'; END IF;
          RETURN NEW;
        END $$;
        CREATE CONSTRAINT TRIGGER uncertain_metrics AFTER INSERT ON gramstat.account_deltas
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.mc_seqno IN (5,9))
            EXECUTE FUNCTION uncertain_metrics();
        CREATE FUNCTION reject_update() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'repeated metrics write'; END $$;
        CREATE TRIGGER reject_update BEFORE UPDATE ON gramstat.account_deltas
            FOR EACH ROW EXECUTE FUNCTION reject_update();
    """)
    for mode in ("metrics", "mixed-metrics"):
        asyncio.run(fault(binary, env, "lost-commit", client_mode=mode))
        assert classification() == expected
    assert sql("SELECT last_value FROM metrics_attempts") == "4"
    assert sql("SELECT count(*) FROM blocks WHERE seqno=13") == "1"
    assert sql("SELECT array_agg(descr ORDER BY lt) FROM transactions WHERE mc_block_seqno=13") == (
        "{storage,tick_tock,split_prepare,split_install,merge_prepare,merge_install}")
    assert sql("SELECT count(*) FROM transactions WHERE mc_block_seqno=13 AND "
               "(account_state_status_before,account_state_status_after,account_state_balance_before,account_state_balance_after) = "
               "('nonexist','nonexist',0,0)") == "6"
    assert sql("SELECT descr,compute_vm_init_state_hash IS NULL,compute_vm_final_state_hash IS NULL "
               "FROM transactions WHERE mc_block_seqno=13 AND compute_skipped IS FALSE ORDER BY lt") == (
        "tick_tock|f|f\nsplit_prepare|t|t\nmerge_install|f|t")
    for table in ("gramstat.account_deltas", "gramstat.deployments"):
        assert sql(f"SELECT array_agg(mc_seqno ORDER BY mc_seqno) FROM {table}") == "{5,9,13}"
    assert sql("SELECT count(DISTINCT xmin::text) FROM (SELECT xmin FROM blocks WHERE seqno=13 UNION ALL "
               "SELECT xmin FROM gramstat.account_deltas WHERE mc_seqno IN (9,13)) AS writes") == "1"
    print("archive transaction recovery, metrics, snapshots, events and PQ OK")


def main():
    binary, initdb, pg_ctl, migrate = sys.argv[1:]
    if os.geteuid() == 0:
        return 77
    with temporary_server(initdb, pg_ctl) as env:
        subprocess.run([migrate, "--pg", "dbname=postgres", "--role", "cold", "--gramstat"], env=env, check=True)
        exercise(binary, env, str(Path(initdb).with_name("psql")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
