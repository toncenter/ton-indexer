"""Validate the offline v1.4 imports in fresh databases. See README.md."""
import argparse
import base64
import hashlib
import json
import os
import re
import subprocess
import tempfile
import time
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("prefix")
parser.add_argument("--kvrocks", action="store_true", help="start an isolated Docker fixture")
args = parser.parse_args()
if not re.fullmatch("[a-z][a-z0-9_]{0,32}", args.prefix):
    parser.error("invalid database name prefix")
out = Path(os.environ["OUT"])
migrate = os.getenv("MIGRATE", "build/ton-index-worker/ton-index-postgres/ton-index-postgres-migrate")
dns = out / "dns-wallet-writers"
metadata = out / "import-address-metadata"
names = "ton-index-worker/ton-index-postgres/import-marketplace-names.sql"
root = "0:B774D95EB20543F186C06B371AB88AD704F7E256130CAF96189368A7D0CB6CCF"
item, other, writer = ("0:" + char * 64 for char in "ABC")
change, edit = 0x4EB1F0F9, 0x1A0B9D51


def run(*cmd, stdin=None, error=None):
    p = subprocess.run(cmd, text=True, capture_output=True, input=stdin)
    if error is None:
        assert p.returncode == 0, (cmd[0], p.stderr, p.stdout)
    else:
        assert p.returncode != 0 and error in p.stderr, (cmd[0], p.stderr)
    return p.stdout.strip()


def create(role):
    db = args.prefix + "_" + role
    run("createdb", db)
    dsn = "dbname=" + db
    if role != "legacy":
        run(migrate, "--pg", dsn, "--role", role)
    return dsn


def sql(db, query):
    return run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", db, "-c", query)


def encoded(data):
    return base64.b64encode(data).decode()


def check_dns(history, target):
    cmd = [dns, "-pg", history, "-from", "10", "-seqno", "12"]
    if history != target:
        cmd.extend(["-state-pg", target])
    sql(target, f"""INSERT INTO nft_items (source_mc_seqno,address,collection_address)
                     VALUES (12,'{item}','{root}'), (12,'{other}','{root}')""")
    run(*cmd, error="incomplete archive")
    sql(history, """INSERT INTO blocks(workchain,shard,seqno,mc_block_seqno,root_hash,file_hash,gen_utime,start_lt,end_lt,tx_count,global_id)
        SELECT -1,0,i,i,repeat('0',64)::tonhash,repeat('0',64)::tonhash,0,0,0,0,-239 FROM generate_series(10,13) i""")
    # One-cell BOC with opcode, query_id and the 256-bit wallet key.
    boc = bytes.fromhex("b5ee9c7201010101002e0000584eb1f0f9") + bytes(8) + hashlib.sha256(b"wallet").digest()
    body_hash = encoded(hashlib.sha256(boc).digest())
    for lt, mc, address, op in [(20, 11, item, change), (10, 10, item, edit), (30, 12, item, edit),
                                (31, 12, item, edit), (32, 12, item, edit), (40, 13, item, edit),
                                (23, 12, other, edit)]:
        tx = encoded(bytes([lt]) * 32)
        sql(history, f"""
            INSERT INTO transactions(account,hash,lt,mc_block_seqno,account_state_hash_before,
                                     account_state_hash_after,descr,aborted,compute_success,
                                     block_workchain,block_shard,block_seqno,now,orig_status,end_status,total_fees)
            VALUES ('{address}','{tx}',{lt},{mc},'{tx}','{tx}','ord',{lt == 30},{lt != 31},-1,0,{mc},1,'active','active',0);
            INSERT INTO messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,source,destination,opcode,bounced,body_hash,trace_id)
            VALUES ('{tx}',{lt},{mc},'{tx}','in','{writer}','{address}',{op},{lt == 32},'{body_hash}','{tx}')""")
    run(*cmd, error="missing or invalid")
    sql(history, f"INSERT INTO message_contents VALUES ('{body_hash}','{encoded(boc)}')")
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "writers"
        run(*cmd, "-dry-run", "-out", path)
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        assert [r["write_lt"] for r in rows] == ["20", "23"]
    assert sql(target, "SELECT count(*) FROM dns_wallet_writers") == "0"
    run(*cmd)
    sql(target, "UPDATE dns_wallet_writers SET writer=NULL WHERE write_lt=20")
    run(*cmd)
    run(*cmd)
    assert sql(target, """SELECT source_mc_seqno,writer,write_lt,write_op FROM dns_wallet_writers
                           ORDER BY write_lt""") == f"11|{writer}|20|change_dns_record\n12|{writer}|23|edit_content"
    sql(target, f"UPDATE dns_wallet_writers SET write_lt=42, source_mc_seqno=13 WHERE nft_item_address='{item}'")
    run(*cmd)
    assert sql(target, "SELECT max(write_lt) FROM dns_wallet_writers") == "42"
    sql(history, "DELETE FROM blocks WHERE seqno=11")
    run(*cmd, error="incomplete archive")
    run(*cmd, "-seqno", "11", error="expected snapshot")
    print("DNS passed", history, target)


def check_kvrocks(target):
    # The disposable instance does not use the deployment's credentials.
    for name in ("KVROCKS_USER", "KVROCKS_PASSWORD", "REDISCLI_AUTH"):
        os.environ.pop(name, None)
    container = run("docker", "run", "--rm", "-d", "-p", "127.0.0.1::6666", "apache/kvrocks:2.14.0")
    try:
        addr = run("docker", "port", container, "6666/tcp")
        redis = ["redis-cli", "-h", "127.0.0.1", "-p", addr.split(":")[1]]
        for _ in range(50):
            if subprocess.run([*redis, "ping"], capture_output=True).stdout.strip() == b"PONG":
                break
            time.sleep(0.2)
        key = f"ton-index:v1:address_metadata:{item}:kv:payload"
        row = dict(address=item, type="kv", valid=True, extra={"n": 2**63+1}, updated_at=55, expires_at=66)
        cmd = [metadata, "-pg", target, "-source-kvrocks", addr]
        run(*redis, "set", key, json.dumps(row))
        run(*redis, "set", key.replace(":payload", ":is_nsfw"), "1")
        run(*redis, "set", key.replace(":payload", ":is_scam"), "true")
        # Go past the SCAN hint and MGET batch size.
        for start in range(0, 1000, 100):
            pairs = []
            for i in range(start, start + 100):
                address = f"0:{i:064X}"
                pairs.extend([key.replace(item, address), json.dumps(dict(row, address=address, reindex_allowed=False))])
            run(*redis, "mset", *pairs)
        run(*cmd)
        run(*cmd)
        assert sql(target, """SELECT extra->>'n',updated_at,expires_at,reindex_allowed
                              FROM address_metadata WHERE type='kv' AND reindex_allowed""") == f"{2**63+1}|55|66|t"
        assert sql(target, "SELECT count(*) FROM address_metadata WHERE type='kv'") == "1001"
        assert sql(target, "SELECT count(*) FROM address_metadata WHERE is_nsfw AND is_scam") == "1"
        run(*redis, "set", key.replace(":payload", ":is_scam"), "invalid")
        run(*cmd, error="is_scam")
        run(*redis, "set", key, "{}")
        run(*cmd, error="inconsistent metadata")
        print("Kvrocks passed")
    finally:
        run("docker", "stop", container)


cold, state, standalone, legacy = create("cold"), create("state"), create("standalone"), create("legacy")
check_dns(cold, state)
check_dns(standalone, standalone)
run(dns, "-pg", cold, "-seqno", "12", error="expected PostgreSQL schema")
run(metadata, "-pg", cold, "-source-pg", legacy, error="expected PostgreSQL schema")
sql(legacy, f"""
    CREATE TABLE address_metadata(address text,type text,valid boolean,name text,extra jsonb,
                                  updated_at bigint, expires_at bigint, reindex_allowed boolean);
    INSERT INTO address_metadata VALUES ('{item}','nft',false,NULL,'{{"number":123}}',30,40,false),
                                         ('{item}','jetton',true,'Token',NULL,20,50,true)""")
for target in (state, standalone):
    for _ in range(2):
        run(metadata, "-pg", target, "-source-pg", legacy)
    assert sql(target, """SELECT type,valid,name,extra,updated_at,expires_at,reindex_allowed
                          FROM address_metadata ORDER BY type""") == 'jetton|t|Token||20|50|t\nnft|f||{"number": 123}|30|40|f'
    sql(target, "UPDATE address_metadata SET updated_at=99 WHERE type='nft'")
    run(metadata, "-pg", target, "-source-pg", legacy)
    assert sql(target, "SELECT max(updated_at) FROM address_metadata") == "99"
    command = ["psql", "-X", "-d", target, "-f", names]
    for name in ("First", "Second", "Second"):
        run(*command, stdin=f"address,name\n{item},{name}\n")
    run(*command, stdin=f"address,name\n{item},Third\n{other},\n", error="null value")
    assert sql(target, "SELECT name FROM marketplace_names") == "Second"
    print("PostgreSQL metadata and names passed", target)

# Fail the second batch and verify the first 1,000 inserts roll back.
sql(legacy, f"""ALTER TABLE address_metadata RENAME TO old_metadata;
                CREATE VIEW address_metadata AS
                SELECT '{other}' AS address, i::text AS type, true AS valid
                FROM generate_series(1,1001) i ORDER BY i""")
sql(state, "ALTER TABLE address_metadata ADD CONSTRAINT test_rollback CHECK (type <> '1001')")
run(metadata, "-pg", state, "-source-pg", legacy, error="test_rollback")
assert sql(state, "SELECT count(*) FROM address_metadata") == "2"
sql(state, "ALTER TABLE address_metadata DROP CONSTRAINT test_rollback")
print("Metadata rollback passed")
if args.kvrocks:
    check_kvrocks(state)
for target in (state, standalone):
    assert sql(target, "SELECT count(*) FROM _ton_state_watermark") == "0"
for history in (cold, standalone):
    assert sql(history, "SELECT count(*) FROM _ton_indexer_progress") == "0"
print("Progress unchanged")
