import base64
import json
from pathlib import Path

import msgpack
from paired import api, q


def flip(cur):
    obj = msgpack.unpackb(base64.urlsafe_b64decode(cur + "==="))
    assert len(obj) == 6 and isinstance(obj[1], bool)
    obj[1] = not obj[1]
    return base64.urlsafe_b64encode(msgpack.packb(obj)).decode().rstrip("=")


d, count = json.loads(Path("profiles.json").read_text())
keys = [k for k in d if count[k] == 20001][:12]
keys += [k for k in d if k.startswith("p") and k not in keys][:10]
extra = []
with api("aa") as b:

    def run(label, k, args, it=0):
        extra.append(("end" if label.startswith("end") else "cross", label, k, it, args))
        code, x, t = b(args)
        assert code == 200
        return x

    for i, k in enumerate(keys):
        for sort in ("asc", "desc"):
            for axis, ex in [("lt", {}), ("time", dict(start_utime=1))]:
                p = dict(account=d[k], sort=sort, limit=100, include_accounts=True) | ex
                s, v, _ = b(p | dict(sort="asc" if sort == "desc" else "desc", limit=1))
                if s == 200 and v.get("next_cursor"):
                    x = run("end_" + axis + "_" + sort, k, p | dict(cursor=flip(v["next_cursor"])), i % 2)
                    if x.get("actions"):
                        print("unexpected end", k)
    mc = 113000000
    pivot = q(
        "select trace_end_lt,trace_end_utime from actions where trace_mc_seqno_end=%s limit 1", (mc,)
    ).fetchone()
    sql = """with a as (select trace_mc_seqno_end as h,unnest(accounts)::text as p from actions where trace_mc_seqno_end between %s and %s)
                select p from a group by p having min(h)<%s and max(h)>=%s and count(*) between 4 and 70 order by count(*) desc,p limit 8"""
    for i, (addr,) in enumerate(q(sql, (mc - 20, mc + 20, mc, mc)).fetchall()):
        for sort in ("asc", "desc"):
            for axis, at, width in [("lt", pivot[0], 22000000), ("utime", pivot[1], 80)]:
                p = {
                    "start_" + axis: at - width,
                    "end_" + axis: at + width,
                    "account": addr,
                    "limit": 100,
                    "include_accounts": True,
                    "sort": sort,
                }
                label = axis + "_" + sort
                k = "point" + str(i)
                x = run(label, k, p, i % 2)
                heights = [a["trace_mc_seqno_end"] for a in x.get("actions", [])]
                if heights and min(heights) < mc <= max(heights):
                    p["limit"] = sum(1 for h in heights if (h < mc) == (sort == "asc"))
                    s, v, t = b(p)
                    if s == 200 and v.get("next_cursor"):
                        run(label + "_cursor", k, p | dict(cursor=v["next_cursor"]), 1 - i % 2)
print("done")

Path("extra.args").write_text(json.dumps(extra))
print(len(extra))
