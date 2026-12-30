"""HTTP regression for the v1.4 history reader. Uses disposable pgton databases."""
from base64 import b64decode, b64encode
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
ACTIONS_RUM = os.getenv("INDEX_ACTIONS_RUM") == "1"
RUM_SQL = Path(__file__).resolve().parents[2] / "ton-index-worker/rum"
API = os.getenv("INDEX_API", BUILD / "ton-index-go/ton-index-go")
MIGRATE = os.getenv("INDEX_MIGRATE", BUILD / "ton-index-worker/ton-index-postgres/ton-index-postgres-migrate")
TRACKER = os.getenv("INDEX_TRACKER", BUILD / "ton-index-worker/ton-index-postgres/test-archive-history")
ACCOUNT = "0:" + "1" * 64
POOL = "0:" + "2" * 64
EVENT_TABLES = ("nominator_pool_events", "nominator_pool_validator_events", "validator_events")
ZERO_HASH = b64encode(bytes(32)).decode()
EMPTY = b64encode(sha256(bytes(2)).digest()).decode()
EMPTY_BOC = "te6cckEBAQEAAgAAAEysuc0="
BODY = "P+k4lxWGmOTUc7dEFNdJNxaw/DpwMQk0hz8AGdqsyrQ="
BOC = "te6cckEBAQEABgAACAAAAADjAK8P"
MAX_GRAMS = 2**120 - 1
FEES = [None, 0, 2**63, 2**64, MAX_GRAMS]


def key(n):
    if n == 100:  # Sorts first as Base64 and last as tonhash.
        return b64encode(b"\xff" * 32).decode()
    return b64encode(sha256(str(n).encode()).digest()).decode()


@contextmanager
def database(role):
    name = "history_api_" + uuid.uuid4().hex[:12]
    port = os.environ.get(role.upper() + "_PORT", os.getenv("PGPORT", "5432"))
    dsn = f"port={port} dbname={name}"
    with psycopg.connect(dbname="postgres", port=port, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {name}")
        try:
            subprocess.run([MIGRATE, "--pg", dsn, "--role", role], check=True)
            with psycopg.connect(dsn, autocommit=True) as db:
                if ACTIONS_RUM and role != "state":
                    db.execute("CREATE EXTENSION rum")
                    db.execute("DROP INDEX actions_accounts_gin_idx")
                    db.execute(f"ALTER TABLE actions ADD COLUMN trace_root_account tonaddr NOT NULL DEFAULT '{ACCOUNT}'")
                    for script in ("attach.sql", "keys.sql", "indexes.sql", "ranges.sql"):
                        db.execute((RUM_SQL / script).read_text())
                yield db, dsn
        finally:
            admin.execute(f"DROP DATABASE {name}")


@contextmanager
def api(pg, state=None, hot=None, *, max_trace_txs=4000, extra_args=()):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        host = "127.0.0.1:" + str(sock.getsockname()[1])
    args = [API, "-bind", host, "-pg", pg, "-maxconns", "1", "-max-trace-txs", str(max_trace_txs)]
    if state:
        args += ["-pg-state", state]
    if hot:
        args += ["-pg-hot", hot]
    if ACTIONS_RUM:
        args.append("-actions-rum")
    args.extend(extra_args)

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
    db.execute("""INSERT INTO latest_account_states(source_mc_seqno,account,hash,balance,account_status,last_trans_hash,last_trans_lt)
                  VALUES (104,%s,%s,0,'active',%s,104)""", (ACCOUNT, key(104), key(104)))


def staking_events(db, height):
    ts = 2**31 + height
    common = (key(height), height, ts, height)
    reward = 2**80 + height
    db.execute("""INSERT INTO nominator_pool_events(tx_hash,tx_lt,tx_now,mc_seqno,pool_address,nominator_address,
        event_index,event_type,amount,balance_delta,pending_balance_delta,balance_before,balance_after,
        pending_balance_before,pending_balance_after,withdraw_request_before,withdraw_request_after)
        VALUES (%s,%s,%s,%s,%s,%s,0,'reward',%s,%s,0,9,%s,0,0,false,false)""",
               (*common, POOL, ACCOUNT, reward, reward, reward + 9))
    db.execute("""INSERT INTO nominator_pool_validator_events(tx_hash,tx_lt,tx_now,mc_seqno,pool_address,
        validator_address,event_type,amount,balance_delta,balance_before,balance_after,query_id,cycle_start,
        validator_reward_share) VALUES (%s,%s,%s,%s,%s,%s,'reward',%s,%s,9,%s,7,%s,10)""",
               (*common, POOL, ACCOUNT, reward, reward, reward + 9, ts - 1))
    db.execute("""INSERT INTO validator_events(tx_hash,tx_lt,tx_now,mc_seqno,event_type,stake_holder_address,
        validator_pubkey,adnl_addr,election_id,query_id,amount)
        VALUES (%s,%s,%s,%s,'stake_accepted',%s,%s,%s,%s,18446744073709551615,%s)""",
               (*common, ACCOUNT, "A" * 64, "B" * 64, ts - 1, reward))


def check_staking(get, heights, **params):
    nominator = dict(pool=POOL, nominator=ACCOUNT)
    validator = dict(pool=POOL, validator=ACCOUNT)
    for path, filters in [
        ("staking/nominatorPools/nominatorEvents", nominator),
        ("staking/nominatorPools/nominatorRewards", nominator),
        ("staking/nominatorPools/validatorEvents", dict(**validator, type="reward")),
        ("staking/nominatorPools/validatorRewards", validator),
        ("validators/events", dict(stake_holder_address=ACCOUNT, validator_pubkey="a" * 64, type="stake_accepted")),
    ]:
        page = get(path, **filters, **params)
        rewards = path.endswith("Rewards")
        rows = page["rewards" if rewards else "events"]
        assert [r["tx_lt"] for r in rows] == list(map(str, heights)), (path, page)
        assert [r["tx_hash"] for r in rows] == [key(n) for n in heights]
        assert [r["utime"] for r in rows] == [2**31 + n for n in heights]
        assert [r["reward" if rewards else "amount"] for r in rows] == [str(2**80 + n) for n in heights]
        if rewards:
            assert page["total_on_page"] == str(sum(2**80 + n for n in heights))
        for r in rows:
            if path == "validators/events":
                assert r["election_id"] == r["utime"] - 1
                assert r["query_id"] == str(2**64 - 1)
                assert (r["validator_pubkey"], r["adnl_addr"]) == ("A" * 64, "B" * 64)
            elif "/validator" in path:
                assert r["cycle_start"] == r["utime"] - 1
        assert ACCOUNT in page["address_book"]


def check_validator_snapshots(db, get):
    pubkey, adnl = "00" + "AB" * 31, "00" + "CD" * 31
    election, start, maximum = 2**31 + 1, 2**31 + 2, 2**32 - 1
    weight = 2**64 - 1
    db.execute("INSERT INTO validator_elections VALUES (%s,%s,1,10,false,true,104)", (election, start))
    db.execute("INSERT INTO validator_election_participants VALUES (%s,%s,10,%s,%s,%s,104)",
               (election, pubkey, maximum, ACCOUNT, adnl))
    db.execute("""INSERT INTO validator_cycles VALUES
               (%s,%s,%s,1,1,%s,10,104,%s,2,3,4,5,6,7,8,9,10,%s)""",
               (election, start, maximum, weight, maximum, maximum))
    db.execute("INSERT INTO validator_cycle_members VALUES (%s,0,%s,%s,%s,10,104)", (start, pubkey, adnl, weight))
    hashes = ["00" * 31 + "01", "FF" * 32]
    for h in hashes:
        db.execute("""INSERT INTO validator_complaints VALUES
                   (%s,%s,%s,NULL,%s,%s,%s,%s,10,20,%s,'[]',%s,-1,75.25,true,104)""",
                   (election, h, pubkey, BOC, maximum, maximum, ACCOUNT, maximum, adnl))

    pubkey64 = b64encode(bytes.fromhex(pubkey)).decode()
    adnl64 = b64encode(bytes.fromhex(adnl)).decode()
    e, = get("validators/elections", election_id=election, validator_pubkey=pubkey.lower(),
             return_participants=True)["elections"]
    c, = get("validators/cycles", cycle_start=start, adnl_address=adnl64, return_validators=True)["cycles"]
    assert (e["election_id"], e["elect_close"]) == (election, start)
    assert (c["cycle_end"], c["max_stake_factor"], c["validators_elected_for"]) == (maximum,) * 3
    for member in (e["participants"][0], c["validators"][0]):
        assert (member["validator_pubkey"], member["adnl_addr"], member["max_factor"]) == (pubkey, adnl, maximum)
    assert c["validators"][0]["weight"] == c["total_weight"] == str(weight)
    for i, h in enumerate(hashes):
        row, = get("validators/complaints", cycle_start=start, validator_pubkey=pubkey64,
                   election_id=election, limit=1, offset=i)["complaints"]
        assert row == c["validators"][0]["complaints"][i]
        assert row["complaint_hash"] == b64encode(bytes.fromhex(h)).decode()
        assert row["vset_id"] == adnl64 and row["description_boc"] == BOC
        assert row["validator_pubkey"] == pubkey and row["adnl_addr"] is None
        assert row["created_at"] == row["severity"] == row["suggested_fine_part"] == maximum
    get("validators/complaints", validator_pubkey="123", status=422)


def block(db, height, hot):
    h = key(height)
    fee = FEES[height - 100]
    start = 101 if height == 103 else height
    trace = key(start)
    ts = 2**31 + height
    db.execute("""INSERT INTO blocks(workchain,shard,seqno,root_hash,file_hash,mc_block_seqno,global_id,
        version,after_merge,before_split,after_split,want_merge,want_split,key_block,vert_seqno_incr,
        flags,gen_utime,start_lt,end_lt,validator_list_hash_short,gen_catchain_seqno,min_ref_mc_seqno,
        prev_key_block_seqno,vert_seqno,master_ref_seqno,rand_seed,created_by,tx_count,prev_blocks)
        VALUES (-1,-9223372036854775808,%s,%s,%s,%s,-239,0,false,false,false,false,false,false,false,
        0,%s,%s,%s,-2147483648,0,0,0,0,0,%s,%s,1,'{}')""", (height, h, h, height, ts, height, height + 1, h, h))
    db.execute("INSERT INTO shard_state VALUES (%s,-1,-9223372036854775808,%s)", (height, height))
    db.execute("""INSERT INTO transactions(account,hash,lt,block_workchain,block_shard,block_seqno,
        mc_block_seqno,trace_id,prev_trans_hash,prev_trans_lt,now,orig_status,end_status,total_fees,
        account_state_hash_before,account_state_hash_after,account_state_balance_after,
        account_state_balance_extra_currencies_after,account_state_status_after,account_state_code_hash_after,descr)
        VALUES (%s,%s,%s,-1,-9223372036854775808,%s,%s,%s,%s,%s,%s,'active','active',%s,%s,%s,
        123456789012345678901,'{"1":"2"}','active',%s,'ord')""",
        (ACCOUNT, h, height, height, height, trace, key(height - 1), height - 1, ts,
         fee if fee is not None else 1, key(1), key(2), key(3)))
    db.execute("""INSERT INTO messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,destination,created_at,
        value,fwd_fee,ihr_fee,extra_flags,import_fee,body_hash,init_state_hash,trace_id)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (h, height, height, key(height + 1000), "out" if height == 103 else "in", ACCOUNT, ts,
         fee, fee, fee, fee, fee, EMPTY, BODY, trace))
    if height == 100:
        db.execute("""UPDATE transactions SET descr='tick_tock', compute_skipped=false,
            compute_gas_fees=0, compute_gas_used=9011 WHERE mc_block_seqno=100""")
    elif height == 101:
        db.execute("""UPDATE transactions SET compute_skipped=true, orig_status='nonexist',
            account_state_balance_before=0, account_state_status_before='nonexist', credit=0 WHERE mc_block_seqno=101""")
    elif height == 103:
        db.execute("""UPDATE transactions SET compute_skipped=false, compute_vm_init_state_hash=%s,
            compute_vm_final_state_hash=%s, total_fees_extra_currencies='{"2":"3"}'
            WHERE mc_block_seqno=103""", (key(4), key(5)))
        db.execute("""UPDATE messages SET value_extra_currencies='{"9":"10"}' WHERE mc_seqno=103""")
    elif height == 104:
        db.execute("""UPDATE transactions SET compute_vm_final_state_hash=%s, storage_status_change='unchanged',
            storage_fees_collected=total_fees, storage_fees_due=total_fees-1,
            credit=total_fees, credit_due_fees_collected=%s, compute_skipped=false,
            compute_gas_fees=total_fees, compute_gas_used=7, action_success=false,
            action_total_fwd_fees=total_fees, action_total_action_fees=total_fees-2,
            bounce='ok', bounce_msg_fees=total_fees, bounce_fwd_fees=total_fees-3
            WHERE mc_block_seqno=104""", (key(6), 2**63))
    elif height == 102:
        db.execute("""UPDATE transactions SET bounce='nofunds', bounce_req_fwd_fees=%s
            WHERE mc_block_seqno=102""", (MAX_GRAMS,))
    if height in (101, 103):
        db.execute("""INSERT INTO messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,created_lt,
            source,destination,body_hash,init_state_hash,opcode,trace_id,value,fwd_fee,ihr_fee)
            VALUES (%s,%s,%s,%s,%s,101,%s,%s,%s,%s,0,%s,%s,%s,%s)""",
            (h, height, height, key(900), "out" if height == 101 else "in", ACCOUNT, ACCOUNT, BODY, EMPTY,
             trace, MAX_GRAMS, 2**64, 2**63))
    if height == 104:
        for n in (903, 904):
            db.execute("""INSERT INTO messages(tx_hash,tx_lt,mc_seqno,msg_hash,direction,source,body_hash,trace_id)
                VALUES (%s,104,104,%s,'out',%s,%s,%s)""", (h, key(n), ACCOUNT, EMPTY, trace))
    if hot:
        db.execute("INSERT INTO message_contents_hot VALUES (%s,%s,%s)", (height, BODY, BOC))
    staking_events(db, height)
    if height == 101:
        return  # The trace starting in 101 completes in 103.
    db.execute("""INSERT INTO traces(trace_id,root_account,mc_seqno_start,mc_seqno_end,start_lt,start_utime,
        end_lt,end_utime,tx_count,msg_count) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (trace, ACCOUNT, start, height, start, 2**31 + start, height, ts,
         2 if height == 103 else 1, 3 if height in (103, 104) else 1))
    if height == 104:
        return  # Classified block without actions.
    for n in ((901, 902) if height == 103 else (height + 100,)):
        # The first action ends before the trace. Both actions are published in 103.
        end = start if n == 901 else height
        hashes = [trace, h] if n == 901 else [h]
        db.execute("""INSERT INTO actions(trace_id,action_id,start_lt,end_lt,start_utime,end_utime,
            trace_end_lt,trace_end_utime,mc_seqno_end,trace_mc_seqno_end,tx_hashes,source,type,payload,accounts,
            success,ancestor_type)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::text[]::tonhash[],%s,'ton_transfer',decode('0180','hex'),
                    ARRAY[%s::tonaddr],true,'{}')""",
            (trace, key(n), start, end, 2**31 + start, 2**31 + end, height, ts, end, height, hashes, ACCOUNT, ACCOUNT))
        db.execute("""INSERT INTO action_accounts(action_id,trace_id,account,trace_end_lt,action_end_lt,
            trace_end_utime,trace_mc_seqno_end,action_end_utime,type,is_trace_initiator)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'ton_transfer',true)""",
            (key(n), trace, ACCOUNT, height, end, ts, height, 2**31 + end))


def track(db, expected):
    env = dict(os.environ, PGPORT=str(db.info.port), PGDATABASE=db.info.dbname)
    subprocess.run([TRACKER, "track"], env=env, check=True, timeout=15)
    assert db.execute("SELECT finalized_mc_seqno FROM _ton_indexer_progress").fetchone() == (expected,)


def check_gap(get):
    check_staking(get, [101, 100], limit=2)
    check_staking(get, [], start_utime=2**31 + 102)
    assert get("validators/events", offset=1, limit=1)["events"][0]["tx_lt"] == "100"
    assert not get("validators/events", offset=2)["events"]
    assert get("masterchainInfo")["last"]["seqno"] == 101
    assert [b["seqno"] for b in get("blocks", sort="desc", limit=2)["blocks"]] == [101, 100]
    assert not get("blocks", root_hash=key(103))["blocks"]
    for endpoint in ("masterchainBlockShardState", "masterchainBlockShards"):
        get(endpoint, seqno=104, status=404)
    get("transactionsByMasterchainBlock", seqno=103, status=404)
    get("adjacentTransactions", hash=key(101), status=404)
    get("balanceChanges", trace_id=key(104), status=404)
    get("balanceChanges", action_id=key(901), status=404)
    for endpoint in ("traces", "actions"):
        get(endpoint, mc_seqno=103, status=404)
        for filters in (dict(trace_id=key(101)), dict(tx_hash=key(101)), dict(msg_hash=key(900))):
            assert get(endpoint, **filters)[endpoint] == []
        for filters in ({}, dict(account=ACCOUNT)):
            row, = get(endpoint, limit=1, **filters)[endpoint]
            assert row["trace_id"] == key(100)
        assert get(endpoint, limit=1, offset=1)[endpoint] == []
    assert get("actions", action_id=key(901), include_accounts=True, include_transactions=True)["actions"] == []
    for filters in (dict(action_id=key(901)), dict(trace_id=key(101)), dict(tx_hash=key(101))):
        assert not get("actions", account=ACCOUNT, include_accounts=True, **filters)["actions"]
    assert get("actions", mc_seqno=101)["actions"] == []
    assert get("events", trace_id=key(101))["events"] == []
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


def check_amounts(get, txs):
    tick = txs[0]["description"]
    assert tick["type"] == "tick_tock"
    assert tick["compute_ph"] == {"skipped": False, "gas_fees": "0", "gas_used": "9011",
                                  "vm_init_state_hash": ZERO_HASH, "vm_final_state_hash": ZERO_HASH}
    assert txs[1]["description"]["compute_ph"] == {"skipped": True}
    assert txs[1]["description"]["credit_ph"] == {"credit": "0"}
    assert "compute_ph" not in txs[2]["description"] and "credit_ph" not in txs[2]["description"]
    for tx, initial, final in ((txs[3], key(4), key(5)), (txs[4], ZERO_HASH, key(6))):
        vm = tx["description"]["compute_ph"]
        assert (vm["vm_init_state_hash"], vm["vm_final_state_hash"]) == (initial, final)
    assert txs[3]["total_fees_extra_currencies"] == {"2": "3"}
    assert txs[0]["total_fees_extra_currencies"] == {}
    assert [tx["total_fees"] for tx in txs] == ["1", *map(str, FEES[1:])]
    desc = txs[4]["description"]
    assert desc["storage_ph"]["storage_fees_collected"] == str(MAX_GRAMS)
    assert desc["storage_ph"]["storage_fees_due"] == str(MAX_GRAMS - 1)
    assert desc["credit_ph"]["credit"] == str(MAX_GRAMS)
    assert desc["credit_ph"]["due_fees_collected"] == str(2**63)
    assert desc["compute_ph"]["gas_fees"] == str(MAX_GRAMS)
    assert desc["action"]["total_fwd_fees"] == str(MAX_GRAMS)
    assert desc["action"]["total_action_fees"] == str(MAX_GRAMS - 2)
    assert desc["bounce"]["msg_fees"] == str(MAX_GRAMS)
    assert desc["bounce"]["fwd_fees"] == str(MAX_GRAMS - 3)
    assert txs[2]["description"]["bounce"]["req_fwd_fees"] == str(MAX_GRAMS)
    for msg in (txs[1]["out_msgs"][0], txs[3]["in_msg"]):
        assert (msg["value"], msg["fwd_fee"], msg["ihr_fee"]) == (str(MAX_GRAMS), str(2**64), str(2**63))

    def check_delta(net, fees, **params):
        result = get("balanceChanges", **params)
        assert result["changes"] == {ACCOUNT: net}, result
        assert result["fees"] == {ACCOUNT: fees}, result

    check_delta(2**63, MAX_GRAMS, trace_id=key(104))
    # Both actions debit the linked message. Only the full trace includes the final outbound message.
    linked = MAX_GRAMS + 2**64 + 2**63
    for action in (901, 902):
        check_delta(-linked - 2**64, 2 * 2**64, action_id=key(action))
    check_delta(-linked - 4 * 2**64, 3 * 2**64, trace_id=key(101))


def check_complete(get):
    assert get("masterchainInfo")["last"]["seqno"] == 104
    block, = get("blocks", root_hash=key(103))["blocks"]
    assert block["seqno"] == 103 and block["validator_list_hash_short"] == -(2**31)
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
    hashes = [key(n) for n in (104, 100, 102, 101, 103)]
    for direction in ("asc", "desc"):
        expected = sorted(hashes, key=b64decode, reverse=direction == "desc")
        rows = get("transactions", hash=hashes, sort=direction, offset=1, limit=2)["transactions"]
        assert [row["hash"] for row in rows] == expected[1:3]
    for tx in page["transactions"]:
        n = tx["mc_block_seqno"]
        assert tx["now"] == 2**31 + n
        before, after = tx["account_state_before"], tx["account_state_after"]
        assert before["hash"] == key(1)
        if n == 101:
            assert before["balance"] == "0" and before["account_status"] == "nonexist"
            assert before["extra_currencies"] == {}
        else:
            assert before["balance"] is None and before["account_status"] is None and before["extra_currencies"] is None
        assert after["balance"] == "123456789012345678901" and after["extra_currencies"] == {"1":"2"}
        assert tx["in_msg"]["message_content"]["body"] == (BOC if n == 103 else EMPTY_BOC)
        assert after["account_status"] == "active" and after["code_hash"] == key(3)
        msg, = get("messages", msg_hash=key(n + 1000))["messages"]
        assert msg["message_content"]["body"] == EMPTY_BOC and msg["init_state"]["body"] == BOC
        fee = FEES[n - 100]
        extra = {"9": "10"} if n == 103 else {}
        assert msg["value_extra_currencies"] == (None if fee is None else extra)
        for field in ("value", "fwd_fee", "ihr_fee", "import_fee", "extra_flags"):
            assert msg[field] == (str(fee) if fee is not None else None), (field, msg[field])
    pair, = get("messages", msg_hash=key(900))["messages"]
    assert pair["in_msg_tx_hash"] == key(103) and pair["out_msg_tx_hash"] == key(101)
    assert len(get("transactionsByMessage", msg_hash=key(900))["transactions"]) == 2
    adjacent, = get("adjacentTransactions", hash=key(101))["transactions"]
    assert adjacent["hash"] == key(103)
    check_comment(adjacent["in_msg"])
    check_amounts(get, page["transactions"])
    check_traces_and_actions(get)


def check_traces_and_actions(get):
    trace, = get("traces", mc_seqno=104, include_actions=True)["traces"]
    assert trace["actions"] == [] and trace["trace_info"]["messages"] == 3
    assert trace["trace_info"]["transactions"] == 1
    assert get("actions", mc_seqno=104)["actions"] == []
    assert get("actions", mc_seqno=101)["actions"] == []
    assert [t["mc_seqno_end"] for t in get("traces", limit=4)["traces"]] == ["104", "103", "102", "100"]
    for filters in (dict(trace_id=key(101)), dict(tx_hash=key(101)), dict(msg_hash=key(900)), dict(mc_seqno=103)):
        page = get("traces", include_actions=True, **filters)
        trace, = page["traces"]
        assert ACCOUNT in page["address_book"]
        assert trace["trace_info"] == dict(trace_state="complete", messages=3, transactions=2,
                                            pending_messages=0, classification_state="unclassified")
        assert trace["transactions_order"] == [key(101), key(103)] and not trace["is_incomplete"]
        assert trace["trace"]["children"][0]["tx_hash"] == key(103)
        check_comment(trace["transactions"][key(103)]["in_msg"])
        assert [a["action_id"] for a in trace["actions"]] == [key(901), key(902)]
    event, = get("events", trace_id=key(101))["events"]
    assert event["actions"] == trace["actions"]
    for filters in (dict(trace_id=key(101)), dict(mc_seqno=103), dict(msg_hash=key(900))):
        page = get("actions", include_transactions=True, include_accounts=True, **filters)
        assert ACCOUNT in page["address_book"]
        assert [a["action_id"] for a in page["actions"]] == [key(902), key(901)]
        for action in page["actions"]:
            assert action["accounts"] == [ACCOUNT]
            assert action["details"]["value_extra_currencies"] == {}
            assert [t["hash"] for t in action["transactions_full"]] == action["transactions"]
            check_comment(action["transactions_full"][-1]["in_msg"])
    assert [a["action_id"] for a in get("actions", tx_hash=key(101))["actions"]] == [key(901)]
    assert [a["action_id"] for a in get("actions", start_utime=2**31 + 103)["actions"]] == [key(902), key(901)]
    assert get("actions", account=ACCOUNT, initiated_by_account=False)["actions"] == []
    initiated = get("actions", account=ACCOUNT, initiated_by_account=True, trace_id=key(101))
    assert [a["action_id"] for a in initiated["actions"]] == [key(902), key(901)]
    get("actions", initiated_by_account=True, status=422)
    assert not get("actions", account=POOL, action_id=key(901))["actions"]
    assert not get("actions", account=ACCOUNT, action_id=key(901), mc_seqno=101)["actions"]
    # Both transactions and both sides of the message match action 901.
    for filters in (dict(tx_hash=[key(101), key(103)]), dict(msg_hash=key(900)),
                    dict(tx_hash=[key(101), key(103)], msg_hash=key(900)), dict(trace_id=key(101)),
                    dict(action_id=[key(901), key(902), key(901)])):
        page = get("actions", account=ACCOUNT, action_type="ton_transfer",
                   start_lt=103, end_lt=103, include_accounts=True, **filters)
        assert [a["action_id"] for a in page["actions"]] == [key(902), key(901)]
        assert all(a["accounts"] == [ACCOUNT] for a in page["actions"])

    for sort, ids in (("asc", [200, 202, 901, 902]), ("desc", [902, 901, 202, 200])):
        for bounds in (dict(start_lt=100, end_lt=103), dict(start_utime=2**31 + 100, end_utime=2**31 + 103)):
            params = dict(account=ACCOUNT, limit=1, sort=sort, include_accounts=True, **bounds)
            cursor = None
            for i, n in enumerate(ids):
                page = get("actions", cursor=cursor, **params)
                assert page == get("actions", offset=i, **params)
                action, = page["actions"]
                assert action["action_id"] == key(n) and action["accounts"] == [ACCOUNT]
                cursor = page["next_cursor"]
            assert not get("actions", cursor=cursor, **params)["actions"]


def check_action_filters(db, get):
    params = dict(account=ACCOUNT, trace_id=key(101), limit=1)

    def first_id(**filters):
        action, = get("actions", **params, **filters)["actions"]
        return action["action_id"]

    # An explicit type overrides version support only for the action, not its ancestors.
    for table in ("actions", "action_accounts"):
        db.execute(f"UPDATE {table} SET type='unknown' WHERE action_id=%s", (key(902),))
    assert first_id(supported_action_types="v1") == key(901)
    assert first_id(supported_action_types="v1", action_type="unknown") == key(902)
    assert first_id(exclude_action_type="unknown") == key(901)
    assert not get("actions", action_type="unknown", exclude_action_type="unknown", **params)["actions"]
    assert not get("actions", action_type="nft_transfer", **params)["actions"]
    db.execute("UPDATE actions SET ancestor_type='{gasless_request}' WHERE action_id=%s", (key(902),))
    assert first_id(action_type="unknown", supported_action_types="v2") == key(902)
    assert not get("actions", action_type="unknown", supported_action_types="latest", **params)["actions"]
    for version, ids in (("v1", [901]), ("v2", [901, 902]), ("latest", [901])):
        trace, = get("traces", trace_id=key(101), include_actions=True, supported_action_types=version)["traces"]
        assert [a["action_id"] for a in trace["actions"]] == [key(n) for n in ids]
    db.execute("UPDATE actions SET type='ton_transfer', ancestor_type='{}' WHERE action_id=%s", (key(902),))
    db.execute("UPDATE action_accounts SET type='ton_transfer' WHERE action_id=%s", (key(902),))

    # An action ID can occur in different traces with different participants.
    db.execute("UPDATE actions SET action_id=%s, accounts=ARRAY[%s::tonaddr] WHERE action_id=%s",
               (key(200), POOL, key(202)))
    db.execute("UPDATE action_accounts SET action_id=%s, account=%s, is_trace_initiator=false WHERE action_id=%s",
               (key(200), POOL, key(202)))
    params = dict(action_id=key(200), include_accounts=True)
    newer, older = get("actions", **params)["actions"]
    assert (newer["trace_id"], newer["accounts"]) == (key(102), [POOL])
    assert (older["trace_id"], older["accounts"]) == (key(100), [ACCOUNT])
    assert get("actions", account=ACCOUNT, **params)["actions"] == [older]
    assert get("actions", account=POOL, initiated_by_account=False, **params)["actions"] == [newer]
    assert not get("actions", account=POOL, initiated_by_account=True, **params)["actions"]
    db.execute("UPDATE actions SET action_id=%s, accounts=ARRAY[%s::tonaddr] WHERE trace_id=%s",
               (key(202), ACCOUNT, key(102)))
    db.execute("UPDATE action_accounts SET action_id=%s, account=%s, is_trace_initiator=true WHERE trace_id=%s",
               (key(202), ACCOUNT, key(102)))

    # Heap order and the tonaddr index order can both differ from the writer's canonical text order.
    extra = ["ext$5:A8", POOL, "-1:" + "F" * 64]
    expected = sorted([ACCOUNT, *extra])
    db.execute("UPDATE actions SET accounts=%s::text[]::tonaddr[] WHERE action_id=%s", (expected, key(200)))
    db.execute("""INSERT INTO action_accounts (trace_id, action_id, account, type, is_trace_initiator,
                   trace_mc_seqno_end, trace_end_lt, trace_end_utime, action_end_lt, action_end_utime)
                  SELECT trace_id, action_id, addr, type, false, trace_mc_seqno_end, trace_end_lt,
                         trace_end_utime, end_lt, end_utime
                  FROM actions CROSS JOIN unnest(%s::text[]::tonaddr[]) u(addr) WHERE action_id=%s""", (extra, key(200)))
    action, = get("actions", **params)["actions"]
    assert action["accounts"] == expected, action["accounts"]


def check_rotated_initiator(get):
    # Hot retained both actions in 103 but dropped their root transaction in 101.
    both = [key(902), key(901)]
    for filters, expected in (
        (dict(trace_id=key(101)), both),
        (dict(mc_seqno=103), both),
        (dict(start_lt=103, end_lt=103), both),
        (dict(start_lt=103, action_id=key(902)), [key(902)]),
        (dict(start_lt=103, tx_hash=key(103)), both),
        (dict(start_lt=103, msg_hash=key(900)), both),
    ):
        page = get("actions", account=ACCOUNT, initiated_by_account=True, **filters)
        assert [a["action_id"] for a in page["actions"]] == expected, filters
        assert not get("actions", account=ACCOUNT, initiated_by_account=False, **filters)["actions"], filters


def check_actions_rum(db, dsn):
    db.execute("DROP TABLE action_accounts")
    # Move one action to another LT bucket and widen its time interval.
    db.execute("""UPDATE actions SET trace_end_lt = trace_end_lt + 2000000000000,
                  trace_end_utime = trace_end_utime + 500000 WHERE trace_mc_seqno_end >= 102""")
    with api(dsn) as get:
        action, = get("actions", account=ACCOUNT, initiated_by_account=True, trace_id=key(100))["actions"]
        assert action["action_id"] == key(200)
        action, = get("actions", account=POOL, initiated_by_account=False, include_accounts=True)["actions"]
        assert action["action_id"] == key(200) and POOL in action["accounts"]
        assert not get("actions", account=POOL, initiated_by_account=True)["actions"]
        assert "accounts" not in get("actions", account=POOL)["actions"][0]
        for sort in ("asc", "desc"):
            for bounds in ({}, {"start_utime": 1}, {"start_lt": 1, "start_utime": 1},
                           {"end_lt": 2**63 - 1, "end_utime": 2**32 - 1}):
                params = dict(sort=sort, limit=2, include_accounts=True, **bounds)
                first = get("actions", **params)
                assert first == get("actions", account=ACCOUNT, **params)
                second = get("actions", cursor=first["next_cursor"], **params)
                assert second == get("actions", account=ACCOUNT, cursor=first["next_cursor"], **params)
                assert second == get("actions", account=ACCOUNT, offset=2, **params)
                assert len(get("actions", account=ACCOUNT, sort=sort, limit=4, **bounds)["actions"]) == 2
        assert not get("actions", account=ACCOUNT, start_utime=1, start_lt=2**62)["actions"]
        assert not get("actions", account=ACCOUNT, action_type="ton_transfer",
                       exclude_action_type="ton_transfer")["actions"]
        # The finalized height can hide all actions of an account.
        db.execute("UPDATE _ton_indexer_progress SET finalized_mc_seqno = 99 WHERE id = 1")
        assert not get("actions", account=ACCOUNT, sort="asc")["actions"]
    print("actions without action_accounts OK")


def exercise(role, db, dsn, state):
    hot = role == "hot"
    partitions = ("blocks", "shard_state", "transactions", "messages", "message_contents_hot",
                  "traces", "actions", "action_accounts", *EVENT_TABLES)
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
        check_staking(get, [])
        for endpoint in ("transactions", "traces", "actions"):
            assert get(endpoint)[endpoint] == []
        db.execute("INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES (1,99)")
        with psycopg.connect(dsn) as delayed:
            block(delayed, 102, hot)
            for n in (103, 104):
                block(db, n, hot)
            assert db.execute("SELECT array_agg(seqno ORDER BY seqno) FROM blocks").fetchone()[0] == [100, 101, 103, 104]
            for table, col in (("traces", "mc_seqno_end"), ("actions", "trace_mc_seqno_end"),
                               ("action_accounts", "trace_mc_seqno_end")):
                assert db.execute(f"SELECT count(*) FROM {table} WHERE {col}=103").fetchone()[0]
            for table in EVENT_TABLES:
                assert db.execute(f"SELECT count(*) FROM {table} WHERE mc_seqno>102").fetchone() == (2,)
            track(db, 101)
            check_gap(get)
        # Publication by ProgressTracker is asynchronous after the missing COMMIT.
        check_gap(get)
        track(db, 104)
        check_staking(get, [104, 103, 102, 101, 100])
        check_staking(get, [103, 102], start_utime=2**31 + 102, end_utime=2**31 + 103)
        check_staking(get, [104], limit=1)
        assert get("validators/events", sort="asc", limit=1, offset=1)["events"][0]["tx_lt"] == "101"
        assert get("validators/events", adnl_address="c" * 64)["events"] == []
        get("validators/events", limit=1001, status=422)
        get("staking/nominatorPools/nominatorEvents", pool=POOL, start_utime=5, end_utime=1, status=422)
        check_complete(get)
        if role == "standalone":
            check_validator_snapshots(db, get)
            check_action_filters(db, get)
            db.execute("UPDATE actions SET end_lt=101 WHERE action_id=%s", (key(902),))
            trace, = get("traces", trace_id=key(101), include_actions=True)["traces"]
            assert [a["action_id"] for a in trace["actions"]] == [key(902), key(901)]
            db.execute("UPDATE actions SET end_lt=103 WHERE action_id=%s", (key(902),))
            with api(dsn, max_trace_txs=1) as capped:
                trace, = capped("traces", trace_id=key(101))["traces"]
                assert trace["is_incomplete"] and "transactions" not in trace
                assert (trace["trace_info"]["transactions"], trace["trace_info"]["messages"]) == (2, 3)
            # A damaged payload only removes that action, including in nested responses.
            db.execute("UPDATE actions SET payload=decode('ff','hex') WHERE action_id=%s", (key(901),))
            good, = get("actions", trace_id=key(101))["actions"]
            trace, = get("traces", trace_id=key(101), include_actions=True)["traces"]
            assert good["action_id"] == key(902) and trace["actions"] == [good]
            params = dict(limit=2, include_accounts=True, include_transactions=True)
            first = get("actions", **params)
            assert first == get("actions", account=ACCOUNT, **params)
            assert [a["action_id"] for a in first["actions"]] == [key(902)]
            # The last SQL row is unreadable. It still sets the cursor position.
            following = get("actions", cursor=first["next_cursor"], **params)
            assert following == get("actions", account=ACCOUNT, cursor=first["next_cursor"], **params)
            assert [a["action_id"] for a in following["actions"]] == [key(202), key(200)]
            ascending = get("actions", trace_id=key(101), sort="asc", **params)
            action, = ascending["actions"]
            assert action["action_id"] == key(902) and action["accounts"] == [ACCOUNT]
            assert action["transactions_full"][0]["hash"] == key(103)
            db.execute("UPDATE actions SET payload=decode('ff','hex') WHERE action_id=%s", (key(902),))
            empty = get("actions", **params)
            assert empty["actions"] == [] and empty["next_cursor"] == first["next_cursor"]
            for shard in (-(2**62), 2**62):
                db.execute("""INSERT INTO blocks SELECT (jsonb_populate_record(b,
                    jsonb_build_object('workchain',0,'shard',%s::bigint))).*
                    FROM blocks b WHERE workchain=-1 AND seqno=104""", (shard,))
            expected = get("blocks", mc_seqno=104, sort="desc")["blocks"]
            pages = [get("masterchainBlockShards", seqno=104, limit=1, offset=i)["blocks"][0] for i in range(3)]
            assert pages == expected
        if hot:
            db.execute("ALTER TABLE unpublished RENAME TO _ton_hot_cold_split")
            db.execute("INSERT INTO _ton_hot_cold_split VALUES (1,102,102,%s)", (2**31 + 102,))
            for table in partitions:
                db.execute(f"DROP TABLE {table}_old")
            check_staking(get, [104, 103, 102])
            check_staking(get, [], end_utime=2**31 + 101)
            assert get("masterchainInfo")["first"]["seqno"] == 102
            assert not get("transactions", hash=key(100))["transactions"]
            pair, = get("messages", msg_hash=key(900))["messages"]
            assert pair["message_content"]["body"] == BOC and not pair.get("out_msg_tx_hash")
            for endpoint in ("traces", "actions"):
                assert get(endpoint, trace_id=key(100))[endpoint] == []
            trace, = get("traces", trace_id=key(101))["traces"]
            assert trace["is_incomplete"] and trace["transactions_order"] == [key(103)]
            check_rotated_initiator(get)
            check_comment(trace["transactions"][key(103)]["in_msg"])
            action, = get("actions", action_id=key(902), include_accounts=True, include_transactions=True)["actions"]
            assert action["accounts"] == [ACCOUNT]
            assert action["details"]["value_extra_currencies"] == {}
            check_comment(action["transactions_full"][0]["in_msg"])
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
        with api(archive, state_dsn, recent, extra_args=["-hotcold-router-utime-margin", "1"]) as get:
            check_staking(get, [104, 103], limit=2)
            check_staking(get, [104, 103], start_utime=2**31 + 103)
            check_staking(get, [101, 100], limit=5)
            check_staking(get, [101, 100], limit=3)  # Full hot page crosses the timestamp margin.
            check_staking(get, [101, 100], end_utime=2**31 + 101)
            assert get("validators/events", sort="asc", limit=1)["events"][0]["tx_lt"] == "100"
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
            for endpoint in ("traces", "actions"):
                row, = get(endpoint, limit=5)[endpoint]
                assert row["trace_id"] == key(100)
            assert get("traces", trace_id=key(101))["traces"] == []
            assert get("actions", action_id=key(901), include_transactions=True)["actions"] == []
            params = dict(action_id=[key(902), key(200)], include_accounts=True, include_transactions=True)
            mixed = get("actions", **params)
            assert mixed == get("actions", account=ACCOUNT, **params)
            assert [a["action_id"] for a in mixed["actions"]] == [key(902), key(200)]
            for a in mixed["actions"]:
                assert a["accounts"] == [ACCOUNT] and len(a["transactions_full"]) == 1
            track(cold, 104)
            check_staking(get, [104, 103, 102, 101, 100], limit=5)
            check_rotated_initiator(get)
            check_complete(get)
            # Cold can also be ahead. An explicit block stays on its assigned
            # source, while mixed ID pages retain the order of the SQL cursor.
            hot.execute("UPDATE _ton_indexer_progress SET finalized_mc_seqno=102")
            for endpoint in ("traces", "actions"):
                get(endpoint, mc_seqno=103, status=404)
            traces = get("traces", trace_id=[key(102), key(104)])["traces"]
            assert [t["trace_id"] for t in traces] == [key(104), key(102)]
            for sort, ids in (("desc", [902, 202]), ("asc", [202, 902])):
                params = dict(action_id=[key(202), key(902)], sort=sort, include_accounts=True,
                              include_transactions=True, limit=1)
                first = get("actions", **params)
                second = get("actions", cursor=first["next_cursor"], **params)
                rows = first["actions"] + second["actions"]
                assert [a["action_id"] for a in rows] == [key(n) for n in ids]
                for a in rows:
                    assert a["accounts"] == [ACCOUNT] and len(a["transactions_full"]) == 1
            track(hot, 104)
            hot.execute("UPDATE actions SET payload=decode('ff','hex') WHERE action_id=%s", (key(902),))
            # Both a short readable hot page and an overlapping ID lookup can use the archive copy.
            params = dict(limit=1, include_accounts=True, include_transactions=True)
            ids = dict(action_id=[key(902), key(200)])
            for filters in ({}, ids):
                page = get("actions", **filters, **params)
                action, = page["actions"]
                assert action["action_id"] == key(902) and action["accounts"] == [ACCOUNT]
                assert action["transactions_full"][0]["hash"] == key(103)
            cold.execute("UPDATE actions SET payload=decode('ff','hex') WHERE action_id=%s", (key(902),))
            empty = get("actions", **ids, **params)
            assert empty["actions"] == []
            tail = get("actions", cursor=empty["next_cursor"], **ids, **params)
            assert [a["action_id"] for a in tail["actions"]] == [key(200)]
        print("hot + cold + state OK")
        if ACTIONS_RUM:
            check_actions_rum(standalone, single)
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
        standalone.execute("ALTER EXTENSION pgton DROP TYPE tonbytes")
        p = subprocess.run([API, "-bind", "127.0.0.1:0", "-pg", single], capture_output=True, timeout=5)
        assert p.returncode != 0 and b"expected pgton 1.0" in p.stderr, p.stderr
        print("incomplete pgton rejected OK")


if __name__ == "__main__":
    main()
