"""Run the production Gramstat writer against a fresh Unix-socket-only cluster."""

import base64
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile


def run(*args, input=None):
    result = subprocess.run(args, input=input, text=True, capture_output=True, timeout=90)
    if result.returncode:
        raise RuntimeError(result.stdout + result.stderr)
    return result


def check_index_retry(args, sql):
    sql("""
        CREATE SEQUENCE build_number;
        CREATE FUNCTION fail_index() RETURNS event_trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('build_number') = 8 THEN
                IF (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()
                    AND backend_type = 'client backend') <> 4 THEN
                    RAISE EXCEPTION 'expected four migration connections';
                END IF;
                RAISE EXCEPTION 'injected index failure';
            END IF;
        END $$;
        CREATE EVENT TRIGGER fail_index ON ddl_command_start WHEN TAG IN ('CREATE INDEX')
            EXECUTE FUNCTION fail_index();
    """)
    failed = subprocess.run([*args, "--index-jobs", "4"], capture_output=True, text=True, timeout=90)
    assert failed.returncode == 1 and failed.stderr.count("injected index failure") == 1, failed.stderr
    assert failed.stderr.index("injected index failure") < failed.stderr.index("Migration failed"), failed.stderr
    sql("DROP EVENT TRIGGER fail_index; DROP FUNCTION fail_index(); DROP SEQUENCE build_number")

    def built():
        return set(sql("""SELECT indexrelid FROM pg_index JOIN pg_class ON oid = indexrelid
                          WHERE relnamespace = 'public'::regnamespace AND NOT indisprimary
                            AND indisvalid AND indisready""").splitlines())

    partial = built()
    assert partial
    run(*args, "--index-jobs", "2")
    complete = built()
    assert partial < complete
    run(*args)
    assert built() == complete


def main():
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        print("initdb requires an unprivileged user")
        return 77
    binary, initdb, pg_ctl, migrate = sys.argv[1:]
    psql = str(Path(initdb).with_name("psql"))
    queries = Path(__file__).resolve().with_name("queries")
    accounts = (queries / "accounts.sql").read_text()
    deployments = (queries / "deployments.sql").read_text()
    jetton_daily = (queries / "jetton-daily.sql").read_text()
    nft_daily = (queries / "nft-daily.sql").read_text()
    nft_owner = (queries / "nft-owner.sql").read_text()
    with tempfile.TemporaryDirectory(prefix="gpg-") as directory:
        root = Path(directory)
        data = root / "data"
        run(initdb, "-D", str(data), "-U", "gramstat_test", "-A", "trust", "--no-locale", "-E", "UTF8")
        options = f"-F -c listen_addresses='' -k {shlex.quote(str(root))}"
        run(pg_ctl, "-D", str(data), "-l", str(root / "postgres.log"), "-o", options, "-w", "start")
        try:
            connection = f"host='{root}' user=gramstat_test dbname=postgres"
            result = run(binary, connection)
            print(result.stdout, end="")

            def sql(query, target=connection):
                return run(psql, "-XqAt", "-F", "\t", "-v", "ON_ERROR_STOP=1",
                           target, "-f", "-", input=query).stdout.strip()

            points = sql("SET TIME ZONE 'Pacific/Honolulu';\n"
                         "PREPARE accounts(bigint, date, date) AS " + accounts + "\n"
                         "EXECUTE accounts(5, '2026-09-01', '2026-09-03');\n"
                         "EXECUTE accounts(5, '2026-09-02', '2026-09-03');\n"
                         "EXECUTE accounts(7, '2026-09-01', '2026-09-03');")
            assert points.splitlines() == [
                "2026-09-01\t8\t22\t2\t32",
                "2026-09-02\t9\t22\t1\t32", "2026-09-02\t9\t22\t1\t32"], points

            code1, code2, other = [base64.b64encode(bytes([i]) * 32).decode() for i in range(3)]
            a, b, c, d, e = ["0:" + f"{i:064X}" for i in range(1, 6)]
            master = "-1:" + f"{2:064X}"
            events = [
                (1, 1788220799, a, 10, code1, 0), (1, 1788220799, b, 11, other, 0),
                (2, 1788220800, b, 20, code2, 0), (2, 1788220800, d, 25, None, 0),
                (3, 1788264000, a, 30, code2, 3), (3, 1788264000, master, 31, code1, 0),
                (4, 1788307200, b, 40, code1, 0), (4, 1788307200, c, 45, code1, 0),
                (5, 1788393600, e, 60, code1, 0),
            ]
            values = ",\n".join(
                f"({mc}, {stamp}, '{addr}', {lt}, '{code1}', " +
                (f"'{code}'" if code else "NULL") + f", {out_count})"
                for mc, stamp, addr, lt, code, out_count in events)
            sql("TRUNCATE gramstat.deployments; INSERT INTO gramstat.deployments VALUES " + values + ";")
            points = sql("SET TIME ZONE 'Pacific/Honolulu';\n"
                         "PREPARE deployments(tonhash[], bigint, bigint) AS " + deployments + "\n" +
                         f"EXECUTE deployments(ARRAY['{code1}', '{code2}']::tonhash[], 1788220800, 1788393600);")
            assert points.splitlines() == ["2026-09-01\t2", "2026-09-02\t1"], points

            # Reject the previous minor even when its tables contain valid history.
            sql("CREATE TABLE ton_db_version (id int PRIMARY KEY, major int, minor int, patch int);"
                "INSERT INTO ton_db_version VALUES (1, 1, 3, 5);")
            rejected = subprocess.run([migrate, "--pg", connection, "--role", "cold"],
                                      capture_output=True, timeout=90)
            assert rejected.returncode and b"Cannot migrate 1.3.5" in rejected.stderr, rejected.stderr
            assert sql("SELECT patch FROM ton_db_version") == "5"
            assert sql("SELECT count(*) FROM jetton_wallet_states") == "4"
            assert sql("SELECT to_regclass('public.actions') IS NULL") == "t"

            sql("CREATE DATABASE incompatible")
            scratch = connection.replace("dbname=postgres", "dbname=incompatible")

            def reject(db, reason):
                result = subprocess.run([migrate, "--pg", db], capture_output=True, text=True, timeout=90)
                assert result.returncode and reason in result.stderr, result.stderr

            if sql("SELECT current_setting('extension_control_path', true) IS NOT NULL") == "t":
                reject(scratch + f" options='-c extension_control_path={root}'", "Install pgton 1.0")
                assert sql("SELECT to_regclass('ton_db_version') IS NULL", scratch) == "t"
            sql("CREATE DOMAIN tonhash AS char(44)", scratch)
            reject(scratch, "TON types without pgton")
            sql("DROP DOMAIN tonhash; CREATE EXTENSION pgton; ALTER EXTENSION pgton DROP TYPE tonbytes", scratch)
            reject(scratch, "Expected pgton 1.0")
            assert sql("SELECT to_regclass('ton_db_version') IS NULL", scratch) == "t"

            for value in ("0", "-1", "2x", "4294967296"):
                invalid = subprocess.run([migrate, "--pg", scratch, "--index-jobs", value],
                                         capture_output=True, timeout=90)
                assert invalid.returncode == 2, invalid.stderr

            for role in ("hot", "cold", "state", "standalone"):
                sql(f"CREATE DATABASE {role};")
                db = connection.replace("dbname=postgres", f"dbname={role}")
                args = [migrate, "--pg", db]
                if role != "standalone":
                    args.extend(["--role", role])
                if role == "cold":
                    sql("CREATE EXTENSION pgton", db)
                preview = run(*args, "--dry-run", "--index-jobs", "4").stdout
                assert preview == run(*args, "--dry-run").stdout
                assert ("CREATE EXTENSION pgton" in preview) == (role != "cold")
                assert "gramstat" not in preview
                installed = "SELECT extversion FROM pg_extension WHERE extname='pgton'"
                assert sql(installed, db) == ("1.0" if role == "cold" else "")
                assert sql("SELECT to_regclass('ton_db_version') IS NULL", db) == "t"
                run(*args, "--no-create-indexes", "--index-jobs", "4")
                assert sql(installed, db) == "1.0"
                history_tables = ("jetton_wallet_states", "nft_item_states", "validator_round_results")
                history_indexes = ("nft_item_states_owner_account_idx", "actions_accounts_gin_idx",
                                   "actions_trace_end_utime_idx", "action_accounts_account_lt_idx",
                                   "action_accounts_account_utime_idx", "action_accounts_index_4")

                def present(names):
                    objects = ", ".join(f"'{name}'" for name in names)
                    return sql(f"SELECT count(to_regclass(name)) FROM unnest(ARRAY[{objects}]) AS t(name)", db)

                assert present(history_tables) == ("0" if role == "state" else str(len(history_tables)))
                assert present(history_indexes) == "0"
                assert sql("SELECT to_regnamespace('gramstat') IS NULL", db) == "t"
                if role != "state":
                    sql(f"""CREATE TABLE actions_p_100_102 PARTITION OF actions FOR VALUES FROM (100) TO (102);
                            INSERT INTO actions(trace_id,action_id,type,trace_mc_seqno_end,payload,tx_hashes,accounts,
                                                start_lt,end_lt,start_utime,end_utime,trace_end_lt,trace_end_utime,
                                                mc_seqno_end,success,ancestor_type)
                            VALUES ('{code1}','{code2}','unknown',100,decode('0180','hex'),'{{}}',
                                    ARRAY['{a}'::tonaddr],1,2,1,2,2,2,100,true,'{{}}')""", db)
                    contains = f"SELECT count(*) FROM actions WHERE accounts @> ARRAY['{a}'::tonaddr]"
                    assert sql(contains, db) == "1"
                    # The link is unique before any secondary indexes exist, even if a retry changes LT.
                    sql(f"""CREATE TABLE action_accounts_p_100_102 PARTITION OF action_accounts
                            FOR VALUES FROM (100) TO (102);
                            INSERT INTO action_accounts(trace_id, action_id, trace_mc_seqno_end, account, type,
                                trace_end_lt, action_end_lt, trace_end_utime, action_end_utime, is_trace_initiator)
                            VALUES ('{code1}','{code2}',100,'{a}','unknown',2,2,2,2,true),
                                   ('{code1}','{code2}',100,'{a}','unknown',3,3,3,3,true),
                                   ('{code1}','{code2}',100,'{b}','unknown',2,2,2,2,false)
                            ON CONFLICT (trace_id, action_id, trace_mc_seqno_end, account) DO NOTHING""", db)
                    assert sql("SELECT count(*) FROM action_accounts", db) == "2"
                if role == "standalone":
                    # Simulate an older catalog in this private initdb cluster.
                    for version in ("0.1", "0.2"):
                        sql(f"UPDATE pg_extension SET extversion='{version}' WHERE extname='pgton'", db)
                        reject(db, "Expected pgton 1.0")
                    sql("UPDATE pg_extension SET extversion='1.0' WHERE extname='pgton'", db)
                    assert sql("SELECT to_regclass('pq_key_publications_wallet_lt_idx') IS NULL", db) == "t"
                if role == "cold":
                    check_index_retry(args, lambda query: sql(query, db))
                else:
                    run(*args, "--index-jobs", "4")
                run(migrate, "--pg", db, "--role", role)
                assert sql("SELECT to_regnamespace('gramstat') IS NULL", db) == "t"
                assert present(history_indexes) == ("0" if role == "state" else str(len(history_indexes)))
                assert sql("SELECT major,minor,patch,role FROM ton_db_version", db) == f"1\t4\t0\t{role}"
                opposite = "hot" if role == "state" else "state"
                wrong = subprocess.run([migrate, "--pg", db, "--role", opposite], capture_output=True, timeout=90)
                assert wrong.returncode and b"role does not match" in wrong.stderr, wrong.stderr
                if role in ("state", "standalone"):
                    assert sql("SELECT count(*) FROM _ton_state_watermark", db) == "0"
                    assert sql("SELECT to_regclass('latest_account_states_index_1') IS NOT NULL", db) == "t"
                    assert sql("SELECT to_regclass('blocks') IS NULL", db) == ("t" if role == "state" else "f")
                    assert sql("SELECT to_regclass('mintless_jetton_masters') "
                               "IS NULL AND to_regclass('account_codes') IS NOT NULL", db) == "t"
                    sql(f"INSERT INTO jetton_wallets(address,source_mc_seqno) VALUES ('{a}',1),('{b}',1);"
                        f"UPDATE jetton_wallets SET balance=3,source_mc_seqno=2 WHERE address='{a}';", db)
                    assert sql("SELECT address FROM jetton_wallets ORDER BY id", db).splitlines() == [a, b]
                    if role == "state":
                        invalid = subprocess.run([*args, "--gramstat"], capture_output=True, timeout=90)
                        assert invalid.returncode == 2 and b"requires a history database" in invalid.stderr
                        continue
                # Add metrics to existing history and build their indexes in a separate pass.
                metrics = ("gramstat.account_deltas", "gramstat.deployments")
                indexes = ("gramstat.account_deltas_gen_utime_idx", "gramstat.deployments_code_account_lt_idx",
                           "gramstat.deployments_gen_utime_idx", "gramstat.deployments_mc_seqno_idx")
                preview = run(*args, "--gramstat", "--no-create-indexes", "--dry-run").stdout
                assert "gramstat.account_deltas" in preview and "CREATE INDEX" not in preview
                assert sql("SELECT to_regnamespace('gramstat') IS NULL", db) == "t"
                run(*args, "--gramstat", "--no-create-indexes")
                assert present(metrics) == "2" and present(indexes) == "0"
                sql("INSERT INTO gramstat.account_deltas VALUES (100, 1, 2, 3, 4)", db)
                run(*args)
                assert present(indexes) == "0"
                run(*args, "--gramstat", "--index-jobs", "4")
                run(*args, "--gramstat")
                assert present(indexes) == "4"
                assert sql("SELECT mc_seqno FROM gramstat.account_deltas", db) == "100"
                assert sql("SELECT to_regclass('latest_account_states') IS NOT NULL", db) == (
                    "t" if role == "standalone" else "f")
                assert sql("SELECT to_regclass('account_states') "
                           "IS NULL AND to_regclass('_classifier_progress') IS NULL "
                           "AND to_regclass('_blocks_classified') IS NULL "
                           "AND to_regclass('_classifier_block_issues') IS NULL", db) == "t"
                assert sql("SELECT count(*) FROM information_schema.columns WHERE table_name='actions'", db) == "31"
                assert sql("""SELECT count(*) FROM information_schema.columns
                              WHERE table_schema='public' AND table_name='actions'
                                AND column_name IN ('mc_seqno_end','success','ancestor_type')
                                AND is_nullable='NO' AND column_default IS NULL""", db) == "3"
                assert sql(contains, db) == "1"
                for table in ("actions", "action_accounts"):
                    sql(f"CREATE TABLE {table}_p_102_104 PARTITION OF {table} FOR VALUES FROM (102) TO (104)", db)
                for table, index, method, columns in (
                    ("actions", "actions_accounts_gin_idx", "gin", "accounts"),
                    ("actions", "actions_trace_end_utime_idx", "btree", "trace_end_utime"),
                    ("action_accounts", "action_accounts_pkey", "btree", "trace_id,action_id,trace_mc_seqno_end,account"),
                    ("action_accounts", "action_accounts_account_lt_idx", "btree", "account,trace_end_lt,trace_mc_seqno_end"),
                    ("action_accounts", "action_accounts_account_utime_idx", "btree", "account,trace_end_utime,trace_mc_seqno_end"),
                    ("action_accounts", "action_accounts_index_4", "btree", "trace_mc_seqno_end"),
                ):
                    partitions = sql(f"""
                        SELECT i.indrelid::regclass FROM pg_partition_tree('{index}') p
                        JOIN pg_index i ON i.indexrelid=p.relid JOIN pg_class c ON c.oid=p.relid
                        JOIN pg_am am ON am.oid=c.relam
                        WHERE p.isleaf AND i.indisvalid AND am.amname='{method}'
                          AND (SELECT string_agg(pg_get_indexdef(i.indexrelid,k,true), ',' ORDER BY k)
                               FROM generate_series(1,i.indnatts) k) = '{columns}'
                        ORDER BY i.indrelid::regclass::text""", db).splitlines()
                    assert partitions == [table + suffix for suffix in ("_default", "_p_100_102", "_p_102_104")], index
                assert sql("SELECT is_nullable FROM information_schema.columns WHERE table_name='actions' "
                           "AND column_name='payload'", db) == "NO"
                assert sql("SELECT count(*) FROM information_schema.columns WHERE table_name='traces' "
                           "AND column_name IN ('tx_count','msg_count')", db) == "2"
                assert sql("SELECT to_regclass('pq_key_publications_wallet_lt_idx') IS NOT NULL", db) == "t"
                assert sql("SELECT to_regclass('message_contents_hot') IS NOT NULL", db) == ("t" if role == "hot" else "f")
                assert sql("SELECT to_regclass('message_contents') IS NOT NULL", db) == ("f" if role == "hot" else "t")
                assert sql("SELECT to_regclass('_ton_hot_cold_split') IS NOT NULL", db) == (
                    "t" if role == "hot" else "f")
                assert sql("SELECT NOT EXISTS (SELECT FROM pg_proc WHERE proname IN "
                           "('advance_ton_indexer_progress','advance_ton_indexer_progress_func'))", db) == "t"
                run(binary, db, "partitions")

            def history_fixture(name):
                # Expand the symbolic addresses in the shared ClickHouse/PostgreSQL fixtures.
                path = Path(__file__).resolve().parents[2] / "tondb-scanner/test" / name
                contents = path.read_text()
                for alias, addr in (("A", a), ("B", b), ("X", c), ("Y", d), ("never", e), ("uninitialized", e)):
                    contents = contents.replace(f"'0:{alias}'", f"'{addr}'")
                return contents

            fixture = history_fixture("jetton-wallet-history.sql")
            sql("TRUNCATE jetton_wallet_states; TRUNCATE blocks;\n" + fixture)
            sql("INSERT INTO jetton_wallet_states (account,mc_seqno,gen_utime,last_tx_lt,existing,balance) "
                "SELECT account,mc_seqno,gen_utime,last_tx_lt,existing,balance FROM jetton_wallet_states "
                "ON CONFLICT (account,mc_seqno) DO NOTHING;")
            assert sql("SELECT count(*) FROM jetton_wallet_states") == "11"
            # Optional aggregation is installed explicitly using the documentation,
            # never by the production migration.
            sql(jetton_daily)
            # The first refresh populates the view. Later refreshes can be concurrent.
            sql("REFRESH MATERIALIZED VIEW jetton_wallet_counts_daily;")
            points = sql("SET TIME ZONE 'Pacific/Honolulu'; SELECT * FROM jetton_wallet_counts_daily ORDER BY day;")
            daily = ["2026-09-01\t2\t2\t1\t0", "2026-09-02\t4\t\t\t1", "2026-09-03\t5\t\t\t1",
                     "2026-09-04\t6\t1\t0\t0", "2026-09-05\t7\t1\t1\t0"]
            assert points.splitlines() == daily, points
            sql(f"UPDATE jetton_wallet_states SET existing=true,balance=30 WHERE account='{a}' AND mc_seqno=3;")
            sql("REFRESH MATERIALIZED VIEW CONCURRENTLY jetton_wallet_counts_daily;")
            points = sql("SELECT * FROM jetton_wallet_counts_daily ORDER BY day;")
            assert points.splitlines() == [daily[0], "2026-09-02\t4\t2\t2\t0", "2026-09-03\t5\t2\t2\t0", *daily[3:]], points
            print("PostgreSQL jetton history and documented optional MV/concurrent refresh: OK")
            fixture = history_fixture("nft-item-history.sql")
            sql("TRUNCATE nft_item_states; TRUNCATE blocks;\n" + fixture)
            sql("INSERT INTO nft_item_states SELECT * FROM nft_item_states ON CONFLICT (account,mc_seqno) DO NOTHING;")
            assert sql("SELECT count(*) FROM nft_item_states") == "11"
            owners = sql("PREPARE nft_owner(tonaddr) AS " + nft_owner + f"\nEXECUTE nft_owner('{c}');")
            assert owners.splitlines() == [a, b], owners
            sql(nft_daily)
            sql("REFRESH MATERIALIZED VIEW nft_item_counts_daily;")
            points = sql("SET TIME ZONE 'Pacific/Honolulu'; SELECT * FROM nft_item_counts_daily ORDER BY day;")
            daily = ["2026-09-01\t2\t2\t0", "2026-09-02\t4\t\t1", "2026-09-03\t5\t\t1",
                     "2026-09-04\t6\t1\t0", "2026-09-05\t7\t1\t0"]
            assert points.splitlines() == daily, points
            sql(f"INSERT INTO nft_item_states VALUES ('{a}',3,1788307200,30,true,'{e}') "
                "ON CONFLICT (account,mc_seqno) DO UPDATE SET existing=EXCLUDED.existing,owner=EXCLUDED.owner;")
            sql("REFRESH MATERIALIZED VIEW CONCURRENTLY nft_item_counts_daily;")
            points = sql("SELECT * FROM nft_item_counts_daily ORDER BY day;")
            assert points.splitlines() == [daily[0], "2026-09-02\t4\t2\t0", "2026-09-03\t5\t2\t0", *daily[3:]], points
            assert sql("SELECT count(*) FROM nft_item_states WHERE existing AND owner IS NULL") == "1"
            print("PostgreSQL NFT owner history, replay and documented optional daily view: OK")
            print("PostgreSQL 1.4 schemas, history partition retention, rerun and 1.3 rejection: OK")
        finally:
            run(pg_ctl, "-D", str(data), "-m", "immediate", "-w", "stop")
    return 0


if __name__ == "__main__":
    sys.exit(main())
