"""HTTP regression for the v1.4 history reader. Uses disposable pgton databases."""
from base64 import b64encode
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from pathlib import Path
import os
import socket
import subprocess
import time
import uuid

import psycopg
import requests

BUILD = Path(__file__).resolve().parents[2] / "build"
API = os.getenv("INDEX_API", BUILD / "ton-index-go/ton-index-go")
MIGRATE = os.getenv("INDEX_MIGRATE", BUILD / "ton-index-worker/ton-index-postgres/ton-index-postgres-migrate")
TRACKER = os.getenv("INDEX_TRACKER", BUILD / "ton-index-worker/ton-index-postgres/test-archive-history")
ACCOUNT = "0:" + "1" * 64
EMPTY = b64encode(sha256(bytes(2)).digest()).decode()
EMPTY_BOC = "te6cckEBAQEAAgAAAEysuc0="
BODY = "P+k4lxWGmOTUc7dEFNdJNxaw/DpwMQk0hz8AGdqsyrQ="
BOC = "te6cckEBAQEABgAACAAAAADjAK8P"
FEES = [None, 0, 2**63, 2**64, 2**120 - 1]


def key(n):
    return b64encode(sha256(str(n).encode()).digest()).decode()


@contextmanager
def database(role):
    name = "history_api_" + uuid.uuid4().hex[:12]
    port = os.environ.get(role.upper() + "_PORT", os.getenv("PGPORT", "5432"))
    dsn = f"port={port} dbname={name}"
    with psycopg.connect(dbname="postgres", port=port, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {name}")
        try:
            subprocess.run([MIGRATE, "--pg", dsn, "--role", role, "--custom-types"], check=True)
            with psycopg.connect(dsn, autocommit=True) as db:
                yield db, dsn
        finally:
            admin.execute(f"DROP DATABASE {name}")


@contextmanager
def api(pg, state=None, hot=None):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        host = "127.0.0.1:" + str(sock.getsockname()[1])
    args = [API, "-bind", host, "-pg", pg, "-maxconns", "1"]
    if state:
        args += ["-pg-state", state]
    if hot:
        args += ["-pg-hot", hot]

    def get(path, status=200, **params):
        r = requests.get(f"http://{host}/api/v3/{path}", params=params, timeout=5)
        assert r.status_code == status, (r.url, r.status_code, r.text[:500])
        return r.json()

    with subprocess.Popen(args, stdout=subprocess.DEVNULL) as process:
        try:
            for _ in range(100):
                assert process.poll() is None, "API exited during startup"
                try:
                    requests.get(f"http://{host}/healthcheck", timeout=1)
                    break
                except requests.ConnectionError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("API did not start")
            yield get
        finally:
            process.terminate()
            process.wait(timeout=5)


def state_fixture(db):
    db.execute("INSERT INTO _ton_state_watermark(id,value,writer_epoch) VALUES (1,104,gen_random_uuid())")
    db.execute("INSERT INTO latest_account_states(source_mc_seqno,account,hash) VALUES (104,%s,%s)",
               (ACCOUNT, key(104)))


def block(db, height, hot):
    h = key(height)
    ts = 2**31 + height
    db.execute("""INSERT INTO blocks(workchain,shard,seqno,root_hash,file_hash,mc_block_seqno,global_id,
        version,after_merge,before_split,after_split,want_merge,want_split,key_block,vert_seqno_incr,
        flags,gen_utime,start_lt,end_lt,validator_list_hash_short,gen_catchain_seqno,min_ref_mc_seqno,
        prev_key_block_seqno,vert_seqno,master_ref_seqno,rand_seed,created_by,tx_count,prev_blocks)
        VALUES (-1,-9223372036854775808,%s,%s,%s,%s,-239,0,false,false,false,false,false,false,false,
        0,%s,%s,%s,0,0,0,0,0,0,%s,%s,1,'{}')""", (height, h, h, height, ts, height, height + 1, h, h))
    db.execute("INSERT INTO shard_state VALUES (%s,-1,-9223372036854775808,%s)", (height, height))
    db.execute("""INSERT INTO transactions(account,hash,lt,block_workchain,block_shard,block_seqno,
        mc_block_seqno,trace_id,prev_trans_hash,prev_trans_lt,now,orig_status,end_status,total_fees,
        account_state_hash_before,account_state_hash_after,account_state_balance_after,
        account_state_balance_extra_currencies_after,account_state_status_after,account_state_code_hash_after,descr)
        VALUES (%s,%s,%s,-1,-9223372036854775808,%s,%s,%s,%s,%s,%s,'active','active',1,%s,%s,
        123456789012345678901,'{"1":"2"}','active',%s,'ord')""",
        (ACCOUNT, h, height, height, height, h, key(height - 1), height - 1, ts, key(1), key(2), key(3)))
    db.execute("""INSERT INTO messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,destination,created_at,
        import_fee,body_hash,init_state_hash) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (h, height, height, key(height + 1000), "out" if height == 103 else "in", ACCOUNT, ts, FEES[height - 100], EMPTY, BODY))
    if height in (101, 103):
        db.execute("""INSERT INTO messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,created_lt,
            source,destination,body_hash,init_state_hash,opcode) VALUES (%s,%s,%s,%s,%s,101,%s,%s,%s,%s,0)""",
            (h, height, height, key(900), "out" if height == 101 else "in", ACCOUNT, ACCOUNT, BODY, EMPTY))
    if height == 103:
        for action_id in (key(901), key(902)):
            db.execute("""INSERT INTO actions(trace_id,action_id,start_lt,end_lt,start_utime,end_utime,
                trace_end_lt,trace_end_utime,trace_mc_seqno_end,tx_hashes,type,payload)
                VALUES (%s,%s,103,103,%s,%s,103,%s,103,ARRAY[%s]::tonhash[],'ton_transfer',decode('0180','hex'))""",
                (h, action_id, ts, ts, ts, h))
    if hot:
        db.execute("INSERT INTO message_contents_hot VALUES (%s,%s,%s)", (height, BODY, BOC))
    if height == 104:
        db.execute("INSERT INTO traces(trace_id,mc_seqno_start,mc_seqno_end) VALUES (%s,104,104)", (h,))


def track(db, expected):
    env = dict(os.environ, PGPORT=str(db.info.port), PGDATABASE=db.info.dbname)
    subprocess.run([TRACKER, "track"], env=env, check=True, timeout=15)
    assert db.execute("SELECT finalized_mc_seqno FROM _ton_indexer_progress").fetchone() == (expected,)


def check_gap(get):
    assert get("masterchainInfo")["last"]["seqno"] == 101
    assert [b["seqno"] for b in get("blocks", sort="desc", limit=2)["blocks"]] == [101, 100]
    assert not get("blocks", root_hash=key(103))["blocks"]
    for endpoint in ("masterchainBlockShardState", "masterchainBlockShards"):
        get(endpoint, seqno=104, status=404)
    get("transactionsByMasterchainBlock", seqno=103, status=404)
    get("adjacentTransactions", hash=key(101), status=404)
    get("balanceChanges", trace_id=key(104), status=404)
    assert not get("transactions", hash=key(103))["transactions"]
    assert not get("messages", msg_hash=key(1104))["messages"]
    assert len(get("messages", sort="desc", limit=2)["messages"]) == 2
    assert len(get("transactions", account=ACCOUNT, limit=2)["transactions"]) == 2
    assert [t["mc_block_seqno"] for t in get("transactions", limit=2)["transactions"]] == [101, 100]
    assert get("transactions", limit=1, offset=1)["transactions"][0]["hash"] == key(100)
    assert len(get("transactionsByMessage", msg_hash=key(900))["transactions"]) == 1
    pair, = get("messages", msg_hash=key(900))["messages"]
    assert pair["out_msg_tx_hash"] == key(101) and not pair.get("in_msg_tx_hash")
    assert pair["message_content"]["body"] == BOC and pair["init_state"]["body"] == EMPTY_BOC


def check_comment(msg):
    assert msg["decoded_opcode"] == "text_comment"
    assert msg["message_content"]["decoded"] == {"@type": "text_comment", "type": "text_comment", "comment": ""}


def check_complete(get):
    assert get("masterchainInfo")["last"]["seqno"] == 104
    assert get("blocks", root_hash=key(103))["blocks"][0]["seqno"] == 103
    assert get("transactions", hash=key(103))["transactions"][0]["mc_block_seqno"] == 103
    assert get("transactionsByMasterchainBlock", seqno=102)["transactions"][0]["hash"] == key(102)
    assert get("masterchainBlockShardState", seqno=104)["blocks"][0]["seqno"] == 104
    page = get("transactions", sort="asc", limit=5)
    assert ACCOUNT in page["address_book"]
    assert [t["mc_block_seqno"] for t in page["transactions"]] == list(range(100, 105))
    check_comment(page["transactions"][1]["out_msgs"][0])
    check_comment(page["transactions"][3]["in_msg"])
    tx, = get("transactions", hash=[key(101), key(103), key(104)], sort="asc", offset=1, limit=1)["transactions"]
    assert tx["hash"] == key(103)
    check_comment(tx["in_msg"])
    for tx in page["transactions"]:
        n = tx["mc_block_seqno"]
        assert tx["now"] == 2**31 + n
        before, after = tx["account_state_before"], tx["account_state_after"]
        assert before["hash"] == key(1) and before["balance"] is None
        assert after["balance"] == "123456789012345678901" and after["extra_currencies"] == {"1":"2"}
        assert tx["in_msg"]["message_content"]["body"] == (BOC if n == 103 else EMPTY_BOC)
        assert after["account_status"] == "active" and after["code_hash"] == key(3)
        msg, = get("messages", msg_hash=key(n + 1000))["messages"]
        assert msg["message_content"]["body"] == EMPTY_BOC and msg["init_state"]["body"] == BOC
        fee = FEES[n - 100]
        assert msg["import_fee"] == (str(fee) if fee is not None else None)
    pair, = get("messages", msg_hash=key(900))["messages"]
    assert pair["in_msg_tx_hash"] == key(103) and pair["out_msg_tx_hash"] == key(101)
    assert len(get("transactionsByMessage", msg_hash=key(900))["transactions"]) == 2
    adjacent, = get("adjacentTransactions", hash=key(101))["transactions"]
    assert adjacent["hash"] == key(103)
    check_comment(adjacent["in_msg"])
    actions = get("actions", trace_id=key(103), include_transactions=True)["actions"]
    assert len(actions) == 2
    for action in actions:
        tx, = action["transactions_full"]
        assert tx["hash"] == key(103)
        check_comment(tx["in_msg"])
    get("balanceChanges", trace_id=key(104))


def exercise(role, db, dsn, state):
    hot = role == "hot"
    partitions = ("blocks", "shard_state", "transactions", "messages", "message_contents_hot")
    if hot:
        for table in partitions:
            db.execute(f"CREATE TABLE {table}_old PARTITION OF {table} FOR VALUES FROM (100) TO (102)")
        db.execute("ALTER TABLE _ton_hot_cold_split RENAME TO unpublished")
    else:
        db.execute("INSERT INTO message_contents VALUES (%s,%s)", (BODY, BOC))
    if role == "standalone":
        state_fixture(db)
    for n in (100, 101):
        block(db, n, hot)
    with api(dsn, state) as get:
        get("masterchainInfo", status=404)
        assert not get("transactions")["transactions"]
        db.execute("INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES (1,99)")
        with psycopg.connect(dsn) as delayed:
            block(delayed, 102, hot)
            for n in (103, 104):
                block(db, n, hot)
            assert db.execute("SELECT array_agg(seqno ORDER BY seqno) FROM blocks").fetchone()[0] == [100, 101, 103, 104]
            track(db, 101)
            check_gap(get)
        # Publication by ProgressTracker is asynchronous after the missing COMMIT.
        check_gap(get)
        track(db, 104)
        check_complete(get)
        if hot:
            db.execute("ALTER TABLE unpublished RENAME TO _ton_hot_cold_split")
            db.execute("INSERT INTO _ton_hot_cold_split VALUES (1,102,102,%s)", (2**31 + 102,))
            for table in partitions:
                db.execute(f"DROP TABLE {table}_old")
            assert get("masterchainInfo")["first"]["seqno"] == 102
            assert not get("transactions", hash=key(100))["transactions"]
            pair, = get("messages", msg_hash=key(900))["messages"]
            assert pair["message_content"]["body"] == BOC and not pair.get("out_msg_tx_hash")
    print(role, "OK", flush=True)


def main():
    with ExitStack() as stack:
        state, state_dsn = stack.enter_context(database("state"))
        state_fixture(state)
        standalone, single = stack.enter_context(database("standalone"))
        cold, archive = stack.enter_context(database("cold"))
        hot, recent = stack.enter_context(database("hot"))
        exercise("standalone", standalone, single, None)
        exercise("cold", cold, archive, state_dsn)
        exercise("hot", hot, recent, state_dsn)

        cold.execute("UPDATE _ton_indexer_progress SET finalized_mc_seqno=101")
        with api(archive, state_dsn, recent) as get:
            info = get("masterchainInfo")
            assert (info["first"]["seqno"], info["last"]["seqno"]) == (100, 104)
            assert get("transactions", limit=1)["transactions"][0]["hash"] == key(104)
            # A short hot page retries the whole query at the archive frontier.
            page = get("transactions", limit=5)["transactions"]
            assert [t["hash"] for t in page] == [key(101), key(100)]
            check_comment(page[0]["out_msgs"][0])
            older, = get("messages", msg_hash=key(1100))["messages"]
            assert older["init_state"]["body"] == BOC
            track(cold, 104)
            check_complete(get)
        print("hot + cold + state OK")
        for args in [
            ["-pg", state_dsn],
            ["-pg", recent],
            ["-pg", single, "-pg-state", state_dsn],
            ["-pg", archive, "-pg-state", recent],
            ["-pg", archive, "-pg-hot", archive, "-pg-state", state_dsn],
        ]:
            p = subprocess.run([API, "-bind", "127.0.0.1:0", *args], capture_output=True, timeout=5)
            assert p.returncode != 0 and b"expected schema" in p.stderr, args
        print("invalid database roles rejected OK")


if __name__ == "__main__":
    main()
