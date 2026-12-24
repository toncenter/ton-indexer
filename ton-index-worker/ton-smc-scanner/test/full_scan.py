"""Full snapshot, failed parse and recovery on PostgreSQL with pgton."""
import os
import re
from pathlib import Path
import subprocess

publish_sql = Path(__file__).resolve().parents[2] / "ton-index-postgres/init-state-watermark.sql"


def full_scan(binary, scanner, migrate, env, psql, prefix="snapshot", dns=None):
    if not re.fullmatch("[a-z][a-z0-9_]{0,32}", prefix):
        raise ValueError("invalid database prefix")

    def run(*cmd, error=None):
        p = subprocess.run(cmd, env=db, capture_output=True, text=True, timeout=180 if dns else 40)
        if error is None:
            assert p.returncode == 0, (cmd[0], p.stderr[-2000:])
        else:
            assert p.returncode and error in p.stderr, (cmd[0], error, p.stderr[-2000:])
        return p.stdout.strip()

    def sql(query):
        return run(psql, "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", query)

    def publish(first=0, height=101, error=None):
        run(psql, "-X", "-v", f"first={first}", "-v", f"seqno={height}", "-f", publish_sql, error=error)

    def contents():
        return [sql(f"SELECT to_jsonb(t) FROM {table} t ORDER BY 1") for table in
                ("latest_account_states", "account_codes", "contract_methods", "_ton_state_scan_ranges")]

    expected = None
    for role in ("state", "standalone"):
        name = prefix + "_" + role
        db = env
        sql("CREATE DATABASE " + name)
        db = dict(env, PGDATABASE=name)
        if dns:
            db["TEST_FULL_SCAN_WIDTH"] = "1"
        else:
            db.pop("TEST_FULL_SCAN_WIDTH", None)
        dsn = "dbname=" + name
        run(migrate, "--pg", dsn, "--role", role)
        publish(error="Expected a full scanner run")
        if role == "standalone":
            run(binary, "scan-corrupt", error="Account address does not match")
            assert sql("SELECT count(*) FROM _ton_state_scan_ranges WHERE shard LIKE '(-1,%' AND accounts IS NOT NULL") == "5"
            assert sql("SELECT count(*) FROM latest_account_states WHERE account::text LIKE '-1:%'") == "3"
            publish(error="Incomplete snapshot")
            run(binary, "scan-other", error="Snapshot height, root")
            run(scanner, "--pg", dsn, "--db", "unused", "--account-states", "--seqno", "101",
                error="Cannot modify a full snapshot")
            # An INSERT failure must also roll back the range marker.
            sql("ALTER TABLE latest_account_states ADD CONSTRAINT fail_write CHECK (account::text NOT LIKE '-1:5555%')")
            run(binary, "scan-ok", error="fail_write")
            assert sql("SELECT accounts IS NULL FROM _ton_state_scan_ranges WHERE shard LIKE '(-1,%' AND range_id=5") == "t"
            sql("ALTER TABLE latest_account_states DROP CONSTRAINT fail_write")
            assert sql("SELECT count(*) FROM _ton_state_watermark") == "0"
        run(binary, "scan-ok")
        ranges = 65552 if dns else 32
        assert sql("SELECT count(*),count(accounts),sum(accounts),count(DISTINCT shard) FROM _ton_state_scan_ranges") == (
            f"{ranges}|{ranges}|20|3")
        assert sql("SELECT count(*) FROM latest_account_states") == "20"
        assert sql("SELECT count(*) FROM latest_account_states WHERE upper(account::text) LIKE '%:'||repeat('F',64)") == "2"
        assert sql("SELECT count(*) FROM contract_methods") == "1"
        if expected is None:
            expected = contents()
        else:
            assert contents() == expected
        sql("ALTER TABLE latest_account_states ADD CONSTRAINT no_rewrites CHECK (false) NOT VALID")
        run(binary, "scan-ok")
        sql("ALTER TABLE latest_account_states DROP CONSTRAINT no_rewrites")
        publish(height=100, error="Expected a full scanner run")
        publish(first=1, error="DNS recovery required")
        sql("UPDATE latest_account_states SET source_mc_seqno=99")
        publish(error="Account count, height or code mismatch")
        sql("UPDATE latest_account_states SET source_mc_seqno=101")
        sql("CREATE TABLE saved_codes AS TABLE account_codes; DELETE FROM account_codes")
        publish(error="Account count, height or code mismatch")
        sql("INSERT INTO account_codes TABLE saved_codes; DROP TABLE saved_codes")
        assert sql("SELECT count(*) FROM _ton_state_watermark") == "0"
        assert sql("SELECT dns_from IS NULL FROM _ton_state_snapshot") == "t"
        if dns and role == "standalone":
            sql("""INSERT INTO blocks(workchain,shard,seqno,mc_block_seqno,root_hash,file_hash,
                                      gen_utime,start_lt,end_lt,tx_count,global_id)
                SELECT -1,0,i,i,repeat('a',64)::tonhash,repeat('0',64)::tonhash,0,0,0,0,-239 FROM generate_series(1,101) i""")
            cmd = [dns, "-pg", dsn, "-seqno", "101"]
            run(*cmd, error="does not match snapshot root")
            sql("UPDATE blocks SET root_hash=(SELECT mc_root_hash FROM _ton_state_snapshot) WHERE seqno=101")
            run(*cmd, "-dry-run")
            publish(first=1, error="DNS recovery required")
            run(*cmd, "-from", "42")
            publish(first=1, error="DNS recovery required")
            publish(error="Cannot declare no archive")
            run(*cmd)
            publish(first=1)
            run(*cmd, error="unpublished complete snapshot")
        else:
            publish()
        query = "SELECT value,writer_epoch FROM _ton_state_watermark"
        original = sql(query)
        assert original.startswith("101|") and len(original) == 40
        publish(error="already initialized")
        run(binary, "scan-ok", error="already initialized")
        assert sql(query) == original
        if role == "standalone":
            assert sql("SELECT count(*) FROM _ton_indexer_progress") == "0"
        print(name, f"verified 3 shards, {ranges} ranges, 20 accounts and W=101")


if __name__ == "__main__":
    build = Path("build/ton-index-worker")
    full_scan(build / "ton-smc-scanner/test-scanner-snapshot", build / "ton-smc-scanner/ton-smc-scanner",
              build / "ton-index-postgres/ton-index-postgres-migrate", dict(os.environ, PGDATABASE="postgres"),
              "psql", os.environ["PREFIX"], Path(os.environ["OUT"]) / "dns-wallet-writers")
