"""Smoke-test the default Compose stack against a local node and disposable volumes."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[2]


def run(args, tmp):
    password = tmp / "password"
    password.write_text(secrets.token_hex(24))
    password.chmod(0o600)
    override = tmp / "ports.yaml"
    override.write_text("""services:
  postgres:
    ports: !reset []
  index-api:
    ports: !override ["127.0.0.1::8081"]
""")
    env = {k: os.environ[k] for k in ("HOME", "PATH", "DOCKER_HOST", "DOCKER_CONTEXT") if k in os.environ}
    env.update(TON_WORKER_FROM=str(args.first), TON_WORKER_DBROOT=str(args.db.resolve()),
               TON_INDEXER_IS_TESTNET=str(int(args.testnet)), POSTGRES_PASSWORD_FILE=str(password),
               POSTGRES_ADDITIONAL_ARGS="-c shared_buffers=256MB",
               TON_WORKER_ADDITIONAL_ARGS="--threads 4 --max-active-tasks 4 --max-batch-blocks 8")
    project = "standalone-" + secrets.token_hex(6)

    def compose(*command):
        return subprocess.check_output(
            ["docker", "compose", "--env-file", ".env.example", "-p", project,
             "-f", "docker-compose.yaml", "-f", str(override), *command],
            cwd=ROOT, env=env, text=True).strip()

    def sql(query):
        return compose("exec", "-T", "postgres", "psql", "-XAt", "-U", "postgres",
                       "-d", "ton_index", "-v", "ON_ERROR_STOP=1", "-c", query)

    def wait_for_blocks(target):
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            height = sql("SELECT finalized_mc_seqno FROM _ton_indexer_progress WHERE id = 1")
            if height and int(height) >= target:
                return
            time.sleep(2)
        raise TimeoutError(f"Expected finalized MC {target}, got {height}")

    def get(path, **params):
        with urlopen(f"http://{addr}/api/v3/{path}?{urlencode(params)}", timeout=15) as response:
            return json.load(response)

    assert set(compose("config", "--services").split()) == {
        "postgres", "run-migrations", "index-worker", "index-api"}
    try:
        compose("up", "-d", "--no-build", "--pull", "never")
        addr = compose("port", "index-api", "8081")
        assert sql("SELECT major, minor, role FROM ton_db_version") == "1|4|standalone"
        assert sql("SELECT current_setting('server_version_num')::int / 10000") == "19"
        assert sql("SELECT extversion FROM pg_extension WHERE extname='pgton'") == "1.0"
        target = args.first + 15
        for attempt in range(2):
            if attempt:
                compose("start", "index-worker")
            wait_for_blocks(target)
            compose("stop", "index-worker")
            f = int(sql("SELECT finalized_mc_seqno FROM _ton_indexer_progress"))
            w, first, incomplete = sql("SELECT value, live_from, incomplete FROM _ton_state_watermark").split("|")
            assert int(w) >= f and int(first) == args.first and incomplete == "t"
            assert int(sql(f"SELECT count(*) FROM blocks WHERE workchain=-1 AND seqno=mc_block_seqno "
                           f"AND mc_block_seqno BETWEEN {args.first} AND {f}")) == f - args.first + 1
            assert get("masterchainInfo")["last"]["seqno"] == f
            page = get("transactionsByMasterchainBlock", seqno=f, limit=1)["transactions"]
            hashes = sql(f"SELECT hash FROM transactions WHERE mc_block_seqno={f}").splitlines()
            assert page and page[0]["hash"] in hashes
            address = sql("SELECT account FROM latest_account_states WHERE account_status='active' LIMIT 1")
            assert address and get("accountStates", address=address)["accounts"]
            actions = get("actions", limit=1)["actions"]
            assert bool(actions) == (sql(f"SELECT EXISTS(SELECT FROM actions WHERE trace_mc_seqno_end <= {f})") == "t")
            print(f"standalone run {attempt + 1}: F={f} W={w} API and SQL OK")
            target = f + 1
    except Exception:
        print(compose("logs", "--tail", "15", "run-migrations", "index-worker", "index-api"))
        raise
    finally:
        compose("down", "-v")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first", type=int, help="first MC seqno in a range with transactions and active accounts")
    parser.add_argument("--db", type=Path, default=Path("/var/ton-work/db"))
    parser.add_argument("--testnet", action="store_true")
    args = parser.parse_args()
    if not args.db.is_dir() or args.first < 1:
        parser.error("provide a local node DB directory and a positive MC seqno")
    with tempfile.TemporaryDirectory() as directory:
        run(args, Path(directory))
