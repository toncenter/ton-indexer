"""State and history enrichment in the v1.4 HTTP API. Uses disposable pgton databases."""
from base64 import urlsafe_b64encode
from contextlib import ExitStack
import json
import os
import time

from history import ACCOUNT, BOC, api, block, database, key, state_fixture


def addr(n):
    return f"0:{n:064X}"


CODE = "IINLe3KxEhR+Gy+0V7hOdNGjDwT3N9T2KmaOlVLSty8="
DATA = "te6ccgEBAQEAKwAAUYAAAAC///+IgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAg"
BIG = 2**100 + 7
MASTER, WALLET, COLLECTION, ITEM, SALE, POOL = map(addr, range(1, 7))


def state_data(db):
    state_fixture(db)
    db.execute("INSERT INTO account_codes VALUES (%s,%s)", (CODE, BOC))
    db.execute("INSERT INTO contract_methods VALUES (%s,'{85143,78748}')", (CODE,))
    db.execute("""UPDATE latest_account_states SET account_status='active', balance=%s,
        code_hash=%s, data_boc=%s, last_trans_lt=104""", (BIG, CODE, DATA))
    for n in (34, 33):
        db.execute("""INSERT INTO latest_account_states(source_mc_seqno,account,hash,account_status,balance,last_trans_hash,last_trans_lt)
            VALUES (104,%s,%s,'uninit',1,%s,104)""", (addr(n), key(n), key(n)))
    db.execute("""INSERT INTO jetton_masters(source_mc_seqno,address,total_supply,mintable,
        admin_address,jetton_wallet_code_hash,last_transaction_lt,code_hash,data_hash)
        VALUES (104,%s,%s,true,%s,%s,104,%s,%s)""", (MASTER, BIG, ACCOUNT, CODE, CODE, CODE))
    for address, balance in [(WALLET, BIG), (addr(22), 0), (addr(21), 42)]:
        db.execute("""INSERT INTO jetton_wallets(source_mc_seqno,address,balance,owner,jetton,
            last_transaction_lt) VALUES (104,%s,%s,%s,%s,104)""", (address, balance, ACCOUNT, MASTER))
    db.execute("DELETE FROM jetton_wallets WHERE address=%s", (addr(21),))
    db.execute("""INSERT INTO nft_collections(source_mc_seqno,address,next_item_index,owner_address,
        last_transaction_lt,code_hash,data_hash) VALUES (104,%s,%s,%s,104,%s,%s)""",
               (COLLECTION, BIG + 1, ACCOUNT, CODE, CODE))
    db.execute("""INSERT INTO nft_items(source_mc_seqno,address,init,index,collection_address,
        owner_address,real_owner,last_transaction_lt,code_hash,data_hash)
        VALUES (104,%s,true,%s,%s,%s,%s,104,%s,%s)""", (ITEM, BIG, COLLECTION, SALE, ACCOUNT, CODE, CODE))
    db.execute("""INSERT INTO getgems_nft_sales(source_mc_seqno,address,nft_address,nft_owner_address,
        full_price,is_complete,last_transaction_lt) VALUES (104,%s,%s,%s,%s,false,104)""",
               (SALE, ITEM, ACCOUNT, BIG))
    db.execute("INSERT INTO marketplace_names VALUES (%s,'Example')", (COLLECTION,))
    for asset, kind in [(MASTER, "jetton_masters"), (ITEM, "nft_items"), (COLLECTION, "nft_collections")]:
        db.execute("INSERT INTO address_metadata(address,type,name) VALUES (%s,%s,%s)", (asset, kind, kind))
    db.execute("""UPDATE address_metadata SET is_nsfw=true, is_scam=true,
        extra='{"_image_small":"original","_image_small_blur":"blurred"}' WHERE address=%s""", (MASTER,))
    for nft, domain, owner, writer in [(addr(7), "a.ton", ACCOUNT, None), (addr(8), "bb.ton", ACCOUNT, SALE),
                                       (addr(9), "ccc.ton", SALE, ACCOUNT), (ITEM, "mine.ton", ACCOUNT, ACCOUNT)]:
        db.execute("""INSERT INTO dns_entries(source_mc_seqno,nft_item_address,nft_item_owner,domain,
            dns_wallet,max_bid_address,max_bid_amount,auction_end_time)
            VALUES (104,%s,%s,%s,%s,%s,%s,4102444800)""", (nft, owner, domain, ACCOUNT, ACCOUNT, BIG))
        if writer:
            db.execute("INSERT INTO dns_wallet_writers VALUES (%s,%s,103,%s,'change_dns',103)",
                       (nft, writer, key(domain)))
    db.execute("""INSERT INTO dns_entries(source_mc_seqno,nft_item_address,nft_item_owner,domain,dns_wallet)
        VALUES (104,%s,%s,'other.ton',%s)""", (addr(30), addr(31), addr(31)))
    db.execute("INSERT INTO dns_wallet_writers VALUES (%s,%s,103,%s,'change_dns',103)",
               (addr(30), addr(31), key(30)))
    db.execute("""INSERT INTO nominator_pools(source_mc_seqno,address,state,nominators_count,stake_amount_sent,
        validator_amount,validator_address,validator_reward_share,max_nominators_count,min_validator_stake,
        min_nominator_stake,active_nominators) VALUES (104,%s,1,1,5,6,%s,10,20,1,2,%s)""",
               (POOL, ACCOUNT, json.dumps([dict(address=ACCOUNT, balance="7", pending_balance="2")])))
    db.execute("""INSERT INTO multisig(source_mc_seqno,address,signers,proposers,last_transaction_lt)
        VALUES (104,%s,ARRAY[%s::tonaddr],'{}',104)""", (addr(10), ACCOUNT))
    db.execute("""INSERT INTO multisig_orders(source_mc_seqno,address,multisig_address,signers,last_transaction_lt)
        VALUES (104,%s,%s,ARRAY[%s::tonaddr],104)""", (addr(11), addr(10), ACCOUNT))
    db.execute("""INSERT INTO vesting_contracts(source_mc_seqno,address,owner_address,vesting_total_amount)
        VALUES (104,%s,%s,%s)""", (addr(12), ACCOUNT, BIG))
    db.execute("INSERT INTO vesting_whitelist VALUES (104,%s,%s)", (addr(12), ACCOUNT))


def history_data(db, hot=False, archive=False):
    db.execute("INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES (1,101)")
    if hot:
        db.execute("CREATE TABLE messages_old PARTITION OF messages FOR VALUES FROM (100) TO (101)")
    for lt, item, mc, bidder, opens in [(10, ITEM, 100, ACCOUNT, 'deploy'), (11, ITEM, 100, ACCOUNT, None),
                                         (12, ITEM, 100, SALE, None), (13, addr(7), 101, ACCOUNT, 'deploy'),
                                         (14, addr(7), 103, SALE, None)]:
        db.execute("""INSERT INTO dns_auction_events
            (tx_hash,tx_lt,tx_now,mc_seqno,nft_item_address,claimed,released,bidder,bid_amount,opens,
             auction_end_time,outbid_address,refund_amount)
            VALUES (%s,%s,%s,%s,%s,false,false,%s,%s,%s,4102444700,%s,%s)""",
            (key(lt), lt, lt, mc, item, bidder, BIG, opens, ACCOUNT if bidder == SALE else None,
             BIG if bidder == SALE else None))
    block(db, 100, hot)
    db.execute("UPDATE actions SET type='nft_purchase',asset=%s", (COLLECTION,))
    for height in (100, 103):
        common = (key(height), height, height, height)
        db.execute("""INSERT INTO jetton_transfers(tx_hash,tx_lt,tx_now,mc_seqno,tx_aborted,query_id,amount,
            source,destination,jetton_wallet_address,jetton_master_address)
            VALUES (%s,%s,%s,%s,false,1,%s,%s,%s,%s,%s)""", (*common, BIG, ACCOUNT, SALE, WALLET, MASTER))
        db.execute("""INSERT INTO jetton_burns(tx_hash,tx_lt,tx_now,mc_seqno,tx_aborted,query_id,amount,
            owner,jetton_wallet_address,jetton_master_address)
            VALUES (%s,%s,%s,%s,false,1,%s,%s,%s,%s)""", (*common, BIG, ACCOUNT, WALLET, MASTER))
        db.execute("""INSERT INTO nft_transfers(tx_hash,tx_lt,tx_now,mc_seqno,tx_aborted,query_id,nft_item_address,
            nft_collection_address,nft_item_index,old_owner,new_owner)
            VALUES (%s,%s,%s,%s,false,1,%s,%s,%s,%s,%s)""", (*common, ITEM, COLLECTION, BIG, ACCOUNT, SALE))
    if not archive:
        db.execute("""INSERT INTO pq_key_publications VALUES (%s,%s,-239,100,100,100,%s,%s)""",
                   (key(1100), ACCOUNT, bytes(64), bytes(64)))


def check_state(get):
    result = get("accountStates", address=ACCOUNT)
    account, = result["accounts"]
    assert account["data_boc"] == DATA and account["code_boc"] == BOC
    assert account["balance"] == str(BIG) and account["last_transaction_lt"] == "104"
    assert account["extra_currencies"] == {}
    assert set(account["contract_methods"]) == {85143, 78748}
    assert account["interfaces"] == result["address_book"][ACCOUNT]["interfaces"]
    assert result["address_book"][ACCOUNT]["domain"] == "mine.ton"
    short, = get("accountStates", address=ACCOUNT, include_boc=False)["accounts"]
    assert "data_boc" not in short and "code_boc" not in short
    assert get("topAccountsByBalance", limit=1) == [dict(account=ACCOUNT, balance=str(BIG))]
    for offset, address in enumerate((addr(33), addr(34)), start=1):
        assert get("topAccountsByBalance", limit=1, offset=offset) == [dict(account=address, balance="1")]
    for path, field in (("accountStates", "accounts"), ("walletStates", "wallets")):
        rows = get(path, address=[addr(34), addr(32), addr(33)])[field]
        assert [row["address"] for row in rows] == [addr(33), addr(34)]
    wallets = get("jetton/wallets", owner_address=ACCOUNT, exclude_zero_balance=True)
    row, = wallets["jetton_wallets"]
    assert row["address"] == WALLET and row["balance"] == str(BIG) and "mintless_info" not in row
    assert not get("jetton/wallets", address=addr(21))["jetton_wallets"]
    assert len(get("jetton/wallets")["jetton_wallets"]) == 2
    assert get("jetton/masters")["jetton_masters"][0]["total_supply"] == str(BIG)
    meta = get("metadata", address=WALLET)
    assert meta[WALLET]["token_info"][0]["extra"]["balance"] == str(BIG)
    master, = meta[MASTER]["token_info"]
    assert master["name"] == "jetton_masters" and master["is_nsfw"] and master["is_scam"]
    assert master["extra"] == {"_image_small": "blurred"}
    item, = get("nft/items", owner_address=ACCOUNT, include_on_sale=True)["nft_items"]
    assert item["index"] == str(BIG) and item["real_owner"] == ACCOUNT and item["on_sale"]
    assert item["collection"]["address"] == COLLECTION
    assert get("nft/items", collection_address=COLLECTION, index=str(BIG))["nft_items"] == [item]
    assert get("nft/items", address=ITEM)["address_book"][ACCOUNT]["domain"] == "mine.ton"
    short = get("nft/items", address=ITEM, x_no_address_book=True, x_no_metadata=True)
    assert short["address_book"] == {} and short["metadata"] == {}
    assert not get("nft/items", owner_address=ACCOUNT)["nft_items"]
    assert get("nft/collections")["nft_collections"][0]["address"] == COLLECTION
    assert get("nft/sales", address=SALE)["nft_sales"][0]["nft_item"]["address"] == ITEM
    book = get("addressBook", address=[ACCOUNT, addr(31), addr(32), addr(33)])
    assert book[ACCOUNT]["domain"] == "mine.ton"
    assert book[addr(31)]["domain"] == "other.ton"  # No account row in a partial snapshot.
    assert book[addr(32)]["domain"] is None and book[addr(32)]["interfaces"] == []
    assert book[addr(33)]["interfaces"] is None
    records = get("dns/records", wallet=ACCOUNT)["records"]
    assert [r["self_assigned"] for r in records] == [False, False, False, True]
    owner = get("dns/records", owner=ACCOUNT, limit=1)
    assert owner["records"][0]["on_sale"] and owner["records"][0]["auction"]["max_bid_amount"] == str(BIG)
    assert get("dns/records", owner=ACCOUNT, after=owner["next_cursor"])["records"] == []
    assert get("dns/records", nft_item_address=[ITEM, addr(7)])["records"][0]["nft_item_address"] == ITEM
    assert len(get("dns/activeAuctions", state="bidding")["auctions"]) == 4
    first = get("dns/auctions", participant=ACCOUNT, limit=1)
    assert first["auctions"][0]["participant"]["status"] == "leading"
    assert first["auctions"][0]["auction_end_time"] == "4102444700"  # State is ahead of history.
    second = get("dns/auctions", participant=ACCOUNT, after=first["next_cursor"], limit=1)
    prior, = second["auctions"]
    assert prior["domain"] == "mine.ton" and prior["bids_count"] == 3
    assert prior["participant"]["bids_count"] == 2 and prior["participant"]["refund_amount"] == str(BIG)
    assert prior["participant"]["last_bid_tx_hash"] == key(11) and not second["next_cursor"]
    get("dns/auctions", participant=ACCOUNT, after="bad", status=422)
    auction = get("dns/activeAuctions", bidder=ACCOUNT, include_nft_items=True, limit=1)
    assert auction["auctions"][0]["nft_item"]["address"] == ITEM
    next_page = get("dns/activeAuctions", bidder=ACCOUNT, after=auction["next_cursor"])
    assert next_page["auctions"][0]["nft_item_address"] == addr(7)
    assert get("vesting", wallet_address=ACCOUNT)["vesting_contracts"][0]["whitelist"] == [ACCOUNT]
    assert get("multisig/wallets", wallet_address=ACCOUNT)["multisigs"][0]["orders"][0]["address"] == addr(11)
    assert get("multisig/orders", multisig_address=addr(10))["orders"][0]["address"] == addr(11)
    assert get("staking/nominatorPools/pool", pool=POOL)["validator_address"] == ACCOUNT
    assert get("staking/nominatorPools/nominator", nominator=ACCOUNT)["nominator_pools"][0]["balance"] == "7"


def check_dns_cursors(get):
    def cursor(member):
        return urlsafe_b64encode(member.encode()).decode().rstrip("=")

    for address in (" " + ITEM, "EQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAM9c"):
        after = cursor(f"{12:020}:{address}")
        get("dns/records", owner=ACCOUNT, after=after, status=422)
        get("dns/activeAuctions", after=after, status=422)
        get("dns/auctions", participant=ACCOUNT, after=cursor(f"{12:020}:{address}:{key(12)}"), status=422)
    get("dns/auctions", participant=ACCOUNT, after=cursor(f"{12:020}:{ITEM}:0x{'aa' * 32}"), status=422)
    get("dns/activeAuctions", after=cursor(f"{2**64-1}:{ITEM}"), status=422)


def check_dns_auction_end(db, get):
    # Retry if the clock changes between setting the deadline and reading both views.
    for _ in range(5):
        now = int(time.time())
        db.execute("UPDATE dns_entries SET auction_end_time=%s WHERE nft_item_address=%s", (now, ITEM))
        bidding = get("dns/activeAuctions", state="bidding")["auctions"]
        won = get("dns/activeAuctions", state="won")["auctions"]
        bids = get("dns/auctions", participant=SALE)["auctions"]
        if int(time.time()) == now:
            item, = [a for a in bidding if a["nft_item_address"] == ITEM]
            assert not item["finished"] and not won
            bid, = [a for a in bids if a["nft_item_address"] == ITEM]
            assert bid["participant"]["status"] == "leading"
            break
    else:
        raise AssertionError("Could not check the auction at its exact deadline")
    db.execute("UPDATE dns_entries SET auction_end_time=%s WHERE nft_item_address=%s", (now - 1, ITEM))
    item, = get("dns/activeAuctions", state="won")["auctions"]
    assert item["nft_item_address"] == ITEM and item["finished"]


def check_wallet(get, published=True):
    wallet, = get("walletStates", address=ACCOUNT, include_boc=False)["wallets"]
    assert wallet["wallet_type"] == "wallet v5 r1" and wallet["seqno"] == 1
    assert wallet["wallet_id"] == 2147483409 and wallet["is_signature_allowed"]
    assert wallet["pq_keys_published"] is published


def check_history(get, height):
    for path, table, asset in [("jetton/transfers", "jetton_transfers", MASTER),
                               ("jetton/burns", "jetton_burns", MASTER), ("nft/transfers", "nft_transfers", ITEM)]:
        page = get(path, limit=1)
        row, = page[table]
        assert row["transaction_lt"] == str(height), row
        assert page["address_book"][ACCOUNT]["domain"] == "mine.ton"
        assert page["metadata"][asset]["is_indexed"]
        if height == 100:
            assert not get(path, offset=1)[table]
    assert get("actions", action_id=key(200))["actions"][0]["details"]["marketplace"] == "Example"


def check_pagination(db, get):
    cases = [
        ("jetton/masters", "jetton_masters", "jetton_masters", {}),
        ("jetton/wallets", "jetton_wallets", "jetton_wallets", dict(owner_address=ACCOUNT)),
        ("nft/items", "nft_items", "nft_items", {}),
        ("nft/collections", "nft_collections", "nft_collections", dict(owner_address=ACCOUNT)),
        ("vesting", "vesting_contracts", "vesting_contracts", dict(wallet_address=ACCOUNT)),
        ("multisig/wallets", "multisigs", "multisig", dict(wallet_address=ACCOUNT, sort="asc")),
        ("multisig/orders", "orders", "multisig_orders", dict(multisig_address=addr(10), sort="asc")),
    ]
    for i, (path, field, table, filters) in enumerate(cases):
        columns = ",".join(r[0] for r in db.execute("""SELECT attname FROM pg_attribute
            WHERE attrelid=%s::regclass AND attnum>0 AND attname NOT IN ('address','id')""", (table,)))
        insert = f"""INSERT INTO {table} (address,{columns})
            SELECT %s,{columns} FROM {table} ORDER BY id LIMIT 1"""
        db.execute(insert, (addr(1000 + i),))
        ids = db.execute(f"SELECT address::text,id FROM {table} ORDER BY id").fetchall()
        first, = get(path, limit=1, x_no_metadata=True, **filters)[field]
        db.execute(f"UPDATE {table} SET source_mc_seqno=105 WHERE address=%s", (first["address"],))
        new = addr(100 + i)
        db.execute(insert, (new,))
        rest = get(path, limit=10, offset=1, x_no_metadata=True, **filters)[field]
        assert [r["address"] for r in [first, *rest]] == [a for a, _ in ids] + [new], path
        assert db.execute(f"SELECT id FROM {table} WHERE address=%s", (first["address"],)).fetchone() == (ids[0][1],)
    print("pagination OK", flush=True)


def wait_for_balance(get, expected):
    for _ in range(100):
        balance = get("topAccountsByBalance")[0]["balance"]
        if balance == str(expected):
            return
        time.sleep(0.05)
    raise AssertionError(f"expected balance {expected}, got {balance}")


def check_replica(db, pg, state_pg):
    # Simulate lag and writer changes without stopping WAL replay on a cluster.
    db.execute("CREATE SCHEMA candidate")
    db.execute("CREATE TABLE candidate._ton_state_watermark AS TABLE _ton_state_watermark WITH NO DATA")
    db.execute("CREATE TABLE candidate.ton_db_version AS TABLE ton_db_version")
    db.execute("""CREATE VIEW candidate.latest_account_states AS
        SELECT account, balance + 1 AS balance, code_hash FROM public.latest_account_states""")
    db.execute("CREATE VIEW candidate.dns_entries AS SELECT * FROM public.dns_entries WHERE domain='mine.ton'")
    replica = (state_pg or pg) + " search_path=candidate,public"
    with api(pg, state_pg, extra_args=["-pg-state-replica", replica]) as get:
        def check(on_replica):
            wait_for_balance(get, BIG + on_replica)
            want = "mine.ton" if on_replica else "a.ton"
            assert get("addressBook", address=ACCOUNT)[ACCOUNT]["domain"] == want
            assert get("jetton/transfers")["address_book"][ACCOUNT]["domain"] == want

        check(False)
        db.execute("INSERT INTO candidate._ton_state_watermark TABLE _ton_state_watermark")
        check(True)
        db.execute("UPDATE candidate.ton_db_version SET role='hot'")
        check(False)
        db.execute("DROP TABLE candidate.ton_db_version")
        check(True)
        db.execute("UPDATE _ton_state_watermark SET value=value+1")
        check(False)
        db.execute("UPDATE candidate._ton_state_watermark SET value=value+1")
        check(True)
        # A blocked primary poll must expire without blocking the page or
        # letting a previously valid replica keep serving reads.
        with db.transaction():
            db.execute("LOCK TABLE public._ton_state_watermark IN ACCESS EXCLUSIVE MODE")
            check(False)
        check(True)
        db.execute("UPDATE _ton_state_watermark SET writer_epoch=gen_random_uuid()")
        check(False)
        db.execute("""UPDATE candidate._ton_state_watermark
            SET writer_epoch=(SELECT writer_epoch FROM public._ton_state_watermark)""")
        check(True)
        db.execute("DELETE FROM public._ton_state_watermark")
        check(False)
        db.execute("INSERT INTO public._ton_state_watermark TABLE candidate._ton_state_watermark")
        check(True)
    unavailable = f"port={db.info.port} dbname={db.info.dbname}_missing"
    with api(pg, state_pg, extra_args=["-pg-state-replica", unavailable]) as get:
        assert get("topAccountsByBalance")[0]["balance"] == str(BIG)
    print("watermark, poll timeout, recovery, writer change and unavailable replica OK", flush=True)

    port = os.getenv("STATE_REPLICA_PORT")
    if not port or not state_pg:
        return
    db.execute("DROP TABLE candidate._ton_state_watermark")
    db.execute("""CREATE OR REPLACE VIEW candidate.latest_account_states AS
        SELECT account, balance + 2 * pg_is_in_recovery()::int AS balance, code_hash FROM public.latest_account_states""")
    replica = f"port={int(port)} dbname={db.info.dbname} search_path=candidate,public"
    with api(pg, state_pg, extra_args=["-pg-state-replica", replica]) as get:
        wait_for_balance(get, BIG + 2)
    print("physical state replica OK", flush=True)


def check_metadata_queue(db, get):
    db.execute("DELETE FROM address_metadata WHERE address=%s", (MASTER,))
    assert not get("metadata", address=MASTER)[MASTER]["is_indexed"]
    for _ in range(100):
        if db.execute("""SELECT 1 FROM _background_tasks WHERE type='fetch_metadata'
                        AND data->>'address'=%s AND status='ready'""", (MASTER,)).fetchone():
            return
        time.sleep(0.02)
    raise AssertionError("metadata task missing from state")


def check_multisig_read_errors(db, pg):
    with api(pg + " lock_timeout=200ms") as get:
        for table, endpoint, field, params in (
            ("multisig", "multisig/wallets", "multisigs", dict(address=addr(10), include_orders=False)),
            ("multisig_orders", "multisig/orders", "orders", dict(address=addr(11))),
        ):
            # Warm the prepared statement so the lock times out during execution.
            assert get(endpoint, **params)[field]
            with db.transaction():
                db.execute(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE")
                failure = get(endpoint, status=500, **params)
                assert "lock timeout" in failure["error"], failure


def run(role, archive=False):
    with ExitStack() as stack:
        history, pg = stack.enter_context(database(role))
        history_data(history, hot=role == "hot")
        state, state_pg = (history, None) if role == "standalone" else stack.enter_context(database("state"))
        state_data(state)
        hot_pg = None
        if archive:
            cold, cold_pg = stack.enter_context(database("cold"))
            history_data(cold, archive=True)
            history.execute("INSERT INTO _ton_hot_cold_split VALUES (1,102,102,102)")
            hot_pg, pg = pg, cold_pg
        elif role == "hot":
            history.execute("ALTER TABLE _ton_hot_cold_split RENAME TO unpublished")
        with api(pg, state_pg, hot_pg, extra_args=["-dns-self-assigned-only"]) as get:
            check_state(get)
            check_wallet(get)
            check_history(get, 100)
            if role == "hot":
                history.execute("DROP TABLE messages_old")
                check_wallet(get)
            history.execute("UPDATE pq_key_publications SET mc_seqno=103")
            check_wallet(get, False)
            history.execute("UPDATE _ton_indexer_progress SET finalized_mc_seqno=104")
            check_wallet(get)
            check_history(get, 103)
            latest = get("dns/auctions", participant=ACCOUNT)["auctions"][0]
            assert latest["participant"]["status"] == "outbid" and latest["auction_end_time"] == "4102444800"
            if archive:
                row, = get("jetton/transfers", limit=2)["jetton_transfers"]
                assert row["transaction_lt"] == "100"  # The retry uses cold's own F.
            check_metadata_queue(state, get)
        if role == "standalone":
            check_multisig_read_errors(state, pg)
            with api(pg) as get:
                assert "self_assigned" not in get("dns/records", domain="mine.ton")["records"][0]
                assert get("addressBook", address=ACCOUNT)[ACCOUNT]["domain"] == "a.ton"
                check_dns_cursors(get)
                check_dns_auction_end(state, get)
                check_pagination(state, get)
        if role in ("standalone", "cold"):
            check_replica(state, pg, state_pg)
        print("hot + cold + state" if archive else role, "state OK", flush=True)


if __name__ == "__main__":
    for role in ("standalone", "cold", "hot"):
        run(role)
    run("hot", archive=True)
