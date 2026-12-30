import csv
import json
import os
import random
import socket
import subprocess as sp
import sys
import time
from contextlib import contextmanager
from pathlib import Path

import requests
from common import connect

dsn = "dbname=bench"

db = connect()
q = db.execute
q("SET search_path=control,public")
q("SET default_transaction_read_only=on")
q("SET statement_timeout=20000")
q("SET jit=off")
assert q("select current_database(),finalized_mc_seqno from _ton_indexer_progress").fetchone() == (
    "bench",
    113999999,
)


@contextmanager
def api(mode, options=""):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        bind = "127.0.0.1:" + str(s.getsockname()[1])
    custom = mode == "rum"
    binary = os.environ["INDEX_API"]
    if not custom:
        binary = os.getenv("INDEX_API_BASE", binary)
    path = "hotread" if custom else "control"
    args = [
        binary,
        "-bind",
        bind,
        "-pg",
        dsn + " search_path=" + path + ",public",
        "-pg-state",
        "dbname=localstate",
        "-maxconns",
        "2",
        "-query-timeout",
        os.getenv("TIMEOUT", "3000"),
    ]
    if opts := options or os.getenv("LAB_OPTIONS"):
        assert chr(39) not in opts
        args[4] += " options='" + opts + "'"
    if custom:
        args += ["-actions-rum"]
    with (
        open(mode + ("-bitmap" if options else "") + ".http.log", "w") as log,
        sp.Popen(args, stdout=log, stderr=log) as p,
        requests.Session() as http,
    ):
        try:
            for _ in range(150):
                if p.poll() is not None:
                    raise ValueError("startup " + mode)
                try:
                    http.get("http://" + bind + "/healthcheck", timeout=1)
                    break
                except requests.ConnectionError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("API did not start")

            def get(params):
                t = time.perf_counter()
                r = http.get(
                    "http://" + bind + "/api/v3/actions",
                    params={"x_no_address_book": True, "x_no_metadata": True, **params},
                    timeout=25,
                )
                ms = round((time.perf_counter() - t) * 1000, 3)
                obj = r.json()
                return r.status_code, obj, ms

            yield get
        finally:
            p.terminate()
            p.wait(timeout=5)


def compare(name, repeat=1):
    params = sum(
        (
            json.loads(Path(name + ".args").read_text())
            for name in os.getenv("INPUT", "test1,extra,mixed,wide").split(",")
        ),
        [],
    )
    _, counts = json.loads(Path("profiles.json").read_text())
    filt = set(os.getenv("ONLY", "").split(","))
    if filt != {""}:
        params = [p for p in params if p[1] in filt or p[0] in filt]
    if prev := os.getenv("RETRY"):
        retry = {
            (r["suite"], r["query"], r["alias"], r["round"])
            for r in csv.DictReader(open(prev))
            if r["same_json"] != "True"
        }
        params = [p for p in params if tuple(map(str, p[:4])) in retry]
        if not params:
            return
    out = open(name + ".csv", "w")
    w = csv.writer(out)
    w.writerow(
        "suite,query,alias,links_capped,round,aa_status,rum_status,aa_ms,rum_ms,aa_rows,rum_rows,same_json,rep".split(
            ","
        )
    )
    with api("aa") as b, api("rum") as g:
        for f in (b, g):
            f(params[0][-1])
        for rep in range(repeat):
            random.Random(1903 + rep).shuffle(params)
            for j, (s, n, k, i, p) in enumerate(params):
                if (rep + j) % 2 == 0:
                    bs, x, bt = b(p)
                    gs, y, gt = g(p)
                else:
                    gs, y, gt = g(p)
                    bs, x, bt = b(p)
                eq = x == y if bs == gs == 200 else None
                w.writerow(
                    [
                        s,
                        n,
                        k,
                        counts.get(k, -1),
                        i,
                        bs,
                        gs,
                        bt,
                        gt,
                        len(x.get("actions", [])),
                        len(y.get("actions", [])),
                        eq,
                        rep,
                    ]
                )
                out.flush()
                if not eq:
                    print(
                        rep,
                        s,
                        n,
                        k,
                        bs,
                        gs,
                        round(bt),
                        round(gt),
                        eq,
                        "timeout" in str(y).lower(),
                        flush=True,
                    )
                if j % 100 == 99:
                    print(j + 1, flush=True)
    out.close()
    print("done", len(params), repeat)
    with open(name + ".csv") as check:
        assert all(r["same_json"] != "False" for r in csv.DictReader(check)), "API response mismatch"


if __name__ == "__main__":
    compare(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 1)
