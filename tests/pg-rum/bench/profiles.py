import json
from pathlib import Path

from paired import api, q


def samples():
    d = {}

    def add(label, addrs, n):
        cnt = 0
        for a in addrs:
            if a not in d.values():
                d[label + str(cnt)] = a
                cnt += 1
            if cnt >= n:
                break

    def common(t, inh):
        z = q(
            "select most_common_vals::text::text[] from pg_stats where schemaname='control' and tablename=%s and attname='account' and inherited=%s",
            (t, inh),
        ).fetchone()
        return z[0] if z and z[0] else []

    add("hot", common("action_accounts", True), 23)
    for n in (19, 26, 39, 113):
        add(
            "p" + str(n) + "_",
            common("action_accounts_p_" + str(n * 1000000) + "_" + str((n + 1) * 1000000), False),
            6,
        )
    for n in (19, 26, 113):
        add(
            "sample" + str(n) + "_",
            [
                x[0]
                for x in q(
                    "select account::text from action_accounts_p_"
                    + str(n * 1000000)
                    + "_"
                    + str((n + 1) * 1000000)
                    + " tablesample system (0.5) repeatable(73) limit 300"
                )
            ],
            24,
        )
    d["absent"] = "0:" + "0F" * 32
    counts = {}
    for k, a in d.items():
        n = q(
            "select count(*) from (select 1 from action_accounts where account=%s::tonaddr limit 20001) t",
            (a,),
        ).fetchone()[0]
        counts[k] = n
    Path("profiles.json").write_text(json.dumps([d, counts]))
    return d, counts


def generate():
    d, count = (
        samples() if not Path("profiles.json").exists() else json.loads(Path("profiles.json").read_text())
    )
    print(
        "samples",
        len(d),
        "heavy",
        sum(n > 20000 for n in count.values()),
        "small",
        sum(n <= 20000 for n in count.values()),
    )
    hot = sorted(
        [k for k in d if count[k] > 20000], key=lambda k: (not k.startswith("hot"), list(d).index(k))
    )
    mid = sorted([k for k in d if 1 <= count[k] <= 20000], key=count.get)
    chosen = ["absent"] + mid[:6] + mid[len(mid) // 2 : len(mid) // 2 + 5] + mid[-6:] + hot[:8]
    print("primary", chosen)
    params = []
    with api("aa") as b:

        def run(suite, label, k, p, it=0):
            params.append((suite, label, k, it, p))

        for i in range(6):
            for k in chosen if not i % 2 else chosen[::-1]:
                run("first", "first", k, dict(account=d[k], limit=100), i)
        for k in d:
            if k.startswith(("hot", "p")):
                run("popular", "first", k, dict(account=d[k], limit=100))
            run("other", "one", k, dict(account=d[k], limit=1, include_accounts=True))
        keys = (
            hot[:5]
            + [next(k for k in d if k.startswith("p" + str(n) + "_")) for n in [19, 26, 39, 113]]
            + mid[-4:]
            + mid[:2]
        )
        for k in keys:
            addr = d[k]
            base = dict(account=addr, limit=100, include_accounts=True)
            s, v, t = b(dict(account=addr, limit=1))
            if s != 200 or not v.get("actions"):
                continue
            a = v["actions"][0]
            cases = [
                ("asc", dict(sort="asc")),
                ("time", dict(start_utime=1)),
                ("timeasc", dict(start_utime=1, sort="asc")),
                ("type", dict(action_type=a["type"])),
                ("init", dict(initiated_by_account=True)),
                ("other", dict(initiated_by_account=False)),
                ("exclude", dict(exclude_action_type=a["type"])),
                ("rare", dict(action_type="dns_release")),
                ("large", dict(limit=1000)),
                ("trace_id", dict(trace_id=a["trace_id"])),
                ("action_id", dict(action_id=a["action_id"])),
                ("mc", dict(mc_seqno=a["trace_mc_seqno_end"])),
                ("v1", dict(supported_action_types="v1")),
                ("v7", dict(supported_action_types="v7")),
                ("offset", dict(offset=1000)),
                (
                    "timerange",
                    dict(start_utime=int(a["trace_end_utime"]) - 1000, end_utime=a["trace_end_utime"]),
                ),
                (
                    "ltrange",
                    dict(start_lt=max(1, int(a["trace_end_lt"]) - 10000000000), end_lt=a["trace_end_lt"]),
                ),
            ]
            for name, extra in cases:
                run("filters", name, k, base | extra)
            for axis, ex in [("lt", {}), ("time", dict(start_utime=1))]:
                for sort in ["asc", "desc"]:
                    depthset = sorted(set([100, 1000, 15000, int(0.9 * count[k])]))
                    for dep in depthset:
                        if dep < 1 or count[k] <= dep:
                            continue
                        p = base | ex | dict(sort=sort)
                        s, v, _ = b(p | dict(offset=dep - 1, limit=1, include_accounts=False))
                        if s == 200 and v.get("next_cursor"):
                            run(
                                "cursor",
                                axis + "_" + sort + "_" + str(dep),
                                k,
                                p | dict(cursor=v["next_cursor"]),
                            )
        for i in range(6):
            for lim in (10, 100, 1000):
                run("include", str(lim), "all", dict(limit=lim, include_accounts=True), i)
        for i, (acc, th, mh) in enumerate(
            q(
                "select a.accounts[1]::text,t.hash::text,m.msg_hash::text from transactions t join messages m on m.tx_hash=t.hash join actions a on a.trace_id=t.trace_id and t.hash=any(a.tx_hashes) and a.trace_mc_seqno_end>=113999000 where a.accounts[1] is not null and m.msg_hash is not null limit 10"
            )
        ):
            for name, args in [("tx", dict(tx_hash=th)), ("msg", dict(msg_hash=mh))]:
                run(
                    "lookup", name, "hash" + str(i), dict(account=acc, include_accounts=True, limit=10) | args
                )
        Path("test1.args").write_text(json.dumps(params))
        print("done", len(params))


if __name__ == "__main__":
    generate()
