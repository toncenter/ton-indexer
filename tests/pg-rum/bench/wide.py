import json
from pathlib import Path

from paired import q

d, c = json.loads(Path("profiles.json").read_text())
out = []
for k in ["hot0", "hot1", "hot3", "p19_0", "p113_0", "sample26_13", "absent"]:
    if k not in d:
        continue
    pts = q(
        """select trace_end_lt,trace_end_utime from action_accounts where account=%s::tonaddr
        order by trace_end_lt limit 1 offset 15000""",
        (d[k],),
    ).fetchone()
    if not pts:
        pts = (124359661000008, 1797756040)
    a, t = pts
    for sort in ("asc", "desc"):
        base = dict(account=d[k], sort=sort, limit=20, include_accounts=True)
        for label, p in [
            ("all", dict(start_lt=1, start_utime=1)),
            ("near", dict(start_lt=a - 200000000, end_utime=t)),
            ("reverse", dict(end_lt=a, start_utime=t - 100)),
            ("past", dict(end_lt=a, end_utime=t)),
            ("future", dict(start_lt=a, start_utime=t)),
            ("both", dict(start_lt=a - 400000000, end_lt=a, start_utime=t - 1000, end_utime=t)),
            ("empty", dict(start_lt=a + 10000000000, end_utime=t)),
            ("uint", dict(end_lt=18446744073709551615)),
            ("excluded", dict(action_type="ton_transfer", exclude_action_type="ton_transfer")),
        ]:
            out.append(["wide", label + "_" + sort, k, 0, base | p])
Path("wide.args").write_text(json.dumps(out))
print(len(out))
