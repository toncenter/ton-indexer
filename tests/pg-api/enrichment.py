"""Exercise the Redis-facing APIs against disposable PostgreSQL and Redis instances."""
from base64 import b64decode
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import json
import os
import socket
import subprocess
import tempfile
import time

import msgpack
import redis
import requests
import websocket

from history import ACCOUNT, BUILD, EMPTY_BOC, api, block, database, key
from state import MASTER, WALLET, state_data

STREAM = os.getenv("STREAMING_API", BUILD / "ton-streaming-go/ton-streaming-go")
EMULATE = os.getenv("EMULATE_API", BUILD / "ton-emulate-go/ton-emulate-go")
ROOT = key(1104)
ACTION = key(904)
PROXY = "https://images.example.org"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def service(command, port):
    with subprocess.Popen(command, stdout=subprocess.DEVNULL) as process:
        try:
            for _ in range(100):
                assert process.poll() is None, f"{command[0]} exited during startup"
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except ConnectionRefusedError:
                    time.sleep(0.05)
            else:
                raise TimeoutError(f"{command[0]} did not start")
            yield f"127.0.0.1:{port}"
        finally:
            process.terminate()
            process.wait(timeout=5)


@contextmanager
def redis_server():
    port = free_port()
    with tempfile.TemporaryDirectory() as directory, service([
        "redis-server", "--bind", "127.0.0.1", "--port", str(port), "--dir", directory,
        "--save", "", "--appendonly", "no",
    ], port) as host:
        yield "redis://" + host


def server(binary, url, *flags):
    port = free_port()
    return service([binary, "-port", str(port), "-redis", url, "-imgproxy-baseurl", PROXY, *flags], port)


def pack(value):
    return msgpack.packb(value, use_bin_type=True)


def trace_data():
    tx = dict(hash=b64decode(key(104)), account=ACCOUNT, lt=104, now=1753800003,
              in_msg=dict(hash=b64decode(ROOT), destination=ACCOUNT, body_boc=EMPTY_BOC),
              out_msgs=[dict(hash=b64decode(key(903)), source=ACCOUNT, destination=MASTER, body_boc=EMPTY_BOC)],
              description=dict(compute_ph=[0, dict(reason=0)]))
    node = dict(transaction=tx, emulated=True, mc_block_seqno=104, finality=0)
    action = dict(action_id=ACTION, type="ton_transfer", source=ACCOUNT, destination=MASTER,
                  accounts=[ACCOUNT, MASTER], tx_hashes=[key(104)], payload=b"\x01\x81\x02\x07")
    return {"root_node": ROOT, ROOT: pack(node), "actions": pack([action]), "update_seq": 1,
            "mc_block_seqno": 104, "account_states": pack({}), "streaming_actions_updated": 1}


def check_book(result, domain):
    book = result["address_book"]
    assert book[ACCOUNT]["domain"] == domain and book[ACCOUNT]["interfaces"], book
    assert MASTER in book, book


def check_metadata(result, proxy=False):
    token, = result["metadata"][MASTER]["token_info"]
    assert token["name"] == "jetton_masters" and result["metadata"][MASTER]["is_indexed"], token
    if proxy:
        assert token["extra"]["_image_small"] == PROXY + "/small", token


def check_pending(url, db, pg, state_pg):
    db.execute("INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES (1,103)")
    block(db, 104, state_pg is not None)
    fields = ("transactions", "traces", "actions")
    with api(pg, state_pg, extra_args=["-redis", url, "-dns-self-assigned-only"]) as get:
        for field in fields:
            path = "pending" + field.capitalize()
            result = get(path, account=ACCOUNT)
            assert len(result[field]) == 1, result
            check_book(result, "mine.ton")
            if field != "transactions":
                check_metadata(result)
            short = get(path, account=ACCOUNT, x_no_address_book=True, x_no_metadata=True)
            assert not short.get("address_book") and not short.get("metadata"), short
        db.execute("UPDATE _ton_indexer_progress SET finalized_mc_seqno=104")
        for field in fields:
            result = get("pending" + field.capitalize(), account=ACCOUNT)
            assert not result[field] and not result.get("address_book") and not result.get("metadata"), result
    print("pending OK", flush=True)


def replay(host):
    subscription = dict(replay_existing=True, addresses=[ACCOUNT], min_finality="pending",
                        types=["actions", "trace"], trace_external_hash_norms=[ROOT],
                        include_address_book=True, include_metadata=True)
    with requests.post(f"http://{host}/api/streaming/v2/sse", json=subscription, stream=True, timeout=4) as response:
        assert response.status_code == 200, response.status_code
        frames = (json.loads(line[6:]) for line in response.iter_lines() if line.startswith(b"data: "))
        assert next(frames)["status"] == "subscribed"
        events = [next(frames), next(frames)]
        assert {e["type"] for e in events} == {"actions", "trace"}, events
        return events


def check_stream(url, rdb, flags, domain):
    with server(STREAM, url, *flags) as host:
        for event in replay(host):
            check_book(event, domain)
            check_metadata(event, proxy=True)
        ws = websocket.create_connection(f"ws://{host}/api/streaming/v2/ws", timeout=5)
        try:
            ws.send(json.dumps(dict(operation="subscribe", addresses=[ACCOUNT], min_finality="pending",
                                    types=["transactions", "jettons_change"], include_address_book=True,
                                    include_metadata=True)))
            ack = json.loads(ws.recv())
            assert ack["status"] == "subscribed", ack
            hint = dict(trace_key=ROOT, update_seq=1, trace_finality=0, update_finality=0, accounts=[ACCOUNT])
            assert rdb.publish("streaming_transactions", pack(hint))
            result = json.loads(ws.recv())
            assert result["type"] == "transactions" and result["finality"] == "pending", result
            check_book(result, domain)
            check_metadata(result, proxy=True)

            wallet = dict(address=WALLET, owner=ACCOUNT, jetton=MASTER, balance="17")
            rdb.hset("account_finalized:" + WALLET, mapping={
                "lt": 123, "state": pack({}), "interfaces": pack(dict(interfaces=[[0, wallet]]))})
            assert rdb.publish("streaming_account_states", pack(dict(account=WALLET, lt=123, finality=2)))
            result = json.loads(ws.recv())
            assert result["type"] == "jettons_change", result
            check_book(result, domain)
            check_metadata(result, proxy=True)
            assert WALLET in result["address_book"] and WALLET not in result["metadata"], result
        finally:
            ws.close()
    print("streaming OK", flush=True)


def check_emulation(url, rdb, flags, domain):
    # Supply a deterministic worker response, including a token deployed only in the trace.
    data = trace_data()
    data[ACCOUNT] = pack(dict(interfaces=[[9, {}], [1, dict(jetton_content=dict(name="New token"))],
                                          [2, dict(content=None)]]))
    data[MASTER] = pack(dict(interfaces=[[1, dict(jetton_content=dict(name="Ignored"))]]))

    def reply(kind):
        _, raw = rdb.brpop("emulatorqueue", timeout=5)
        envelope = msgpack.unpackb(raw, raw=False)
        assert envelope["type"] == kind
        task_id = envelope["task"]["id"]
        rdb.hset("result_" + task_id, mapping=data)
        assert rdb.publish("emulator_channel_" + task_id, "success")

    options = [(False, False)]
    if flags:
        options.extend([(True, False), (False, True), (True, True)])
    with server(EMULATE, url, *flags) as host, ThreadPoolExecutor(1) as worker:
        for kind, path, payload in [
            ("trace", "emulateTrace", dict(boc=EMPTY_BOC)),
            ("tonconnect", "emulateTonConnect", {"from": ACCOUNT, "messages": [dict(address=MASTER, amount="7")]}),
        ]:
            for book, metadata in options:
                task = worker.submit(reply, kind)
                response = requests.post(f"http://{host}/api/emulate/v1/{path}", timeout=6,
                                         json=dict(payload, with_actions=True, include_address_book=book,
                                                   include_metadata=metadata))
                task.result()
                assert response.status_code == 200, response.text[:500]
                result = response.json()
                assert result["mc_block_seqno"] == 104 and len(result["transactions"]) == 1
                assert ("address_book" in result) == book and ("metadata" in result) == metadata
                if book:
                    check_book(result, domain)
                if metadata:
                    check_metadata(result, proxy=True)
                    new = result["metadata"][ACCOUNT]
                    assert not new["is_indexed"] and new["token_info"][0]["name"] == "New token"
                    assert new["token_info"][1]["type"] == "nft_items"
    print("emulation OK", flush=True)


def check_optional(url, rdb):
    with server(STREAM, url) as host:
        for event in replay(host):
            assert "metadata" not in event and "address_book" not in event, event
    check_emulation(url.removeprefix("redis://"), rdb, [], None)
    with server(EMULATE, url) as host:
        response = requests.post(f"http://{host}/api/emulate/v1/emulateTrace", timeout=5,
                                 json=dict(boc=EMPTY_BOC, include_metadata=True))
        assert response.status_code == 400 and "not available" in response.text, response.text
    print("optional enrichment OK", flush=True)


def run(url, rdb, standalone):
    with ExitStack() as stack:
        db, pg = stack.enter_context(database("standalone" if standalone else "hot"))
        state, state_pg = (db, None) if standalone else stack.enter_context(database("state"))
        state_data(state)
        state.execute("""UPDATE address_metadata SET image='image', is_nsfw=false,
                         extra='{"_image_small":"/small"}' WHERE address=%s""", (MASTER,))
        flags = ["-pg", state_pg or pg]
        if state_pg:
            for binary in (STREAM, EMULATE):
                rejected = subprocess.run([binary, "-redis", url, "-port", str(free_port()), "-pg", pg],
                                          capture_output=True, timeout=5)
                assert rejected.returncode and b"expected schema 1.4" in rejected.stderr, binary
            flags += ["-dns-self-assigned-only"]
        domain = "a.ton" if standalone else "mine.ton"
        check_pending(url, db, pg, state_pg)
        check_stream(url, rdb, flags, domain)
        check_emulation(url, rdb, flags, domain)


if __name__ == "__main__":
    with redis_server() as url, redis.Redis.from_url(url) as rdb:
        rdb.hset(ROOT, mapping=trace_data())
        rdb.zadd(ACCOUNT, {ROOT + ":" + key(104): 104})
        rdb.zadd("_aai:" + ACCOUNT, {ROOT + ":" + ACTION: 104})
        check_optional(url, rdb)
        run(url, rdb, True)
        run(url, rdb, False)
