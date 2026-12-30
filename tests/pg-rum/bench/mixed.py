import json
from pathlib import Path

d, c = json.loads(Path("profiles.json").read_text())
cases = json.loads(Path("test1.args").read_text())
first = {k: p for s, n, k, i, p in cases if n == "type" and s == "filters"}
test = []
for k in first:
    addr = d[k]
    base = dict(account=addr, include_accounts=True, limit=20)
    typ = first[k]["action_type"]
    tim = next(p for s, n, a, i, p in cases if s == "filters" and n == "timerange" and a == k)
    lt = next(p for s, n, a, i, p in cases if s == "filters" and n == "ltrange" and a == k)
    for sort in ("asc", "desc"):
        for flags in ({}, {"initiated_by_account": True}, {"initiated_by_account": False}):
            for n, args in [
                ("type", dict(action_type=typ)),
                ("rare", dict(action_type=["dns_release", "dns_edit_content"])),
                ("time", dict(start_utime=int(tim["end_utime"]) - 25, end_utime=tim["end_utime"])),
                ("point", dict(start_lt=lt["end_lt"], end_lt=lt["end_lt"])),
                ("range", dict(start_lt=int(lt["end_lt"]) - 200000000, end_lt=lt["end_lt"])),
                ("mixed", dict(start_lt=int(lt["end_lt"]) - 200000000, end_utime=tim["end_utime"])),
            ]:
                opts = base | flags | {"sort": sort} | args
                test.append(
                    ["mix", n + "_" + sort + "_" + str(flags.get("initiated_by_account", "any")), k, 0, opts]
                )
Path("mixed.args").write_text(json.dumps(test))
print(len(test))
