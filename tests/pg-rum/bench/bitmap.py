import csv
import json
import random
import statistics
from pathlib import Path

from paired import api

allqs = sum((json.loads(Path(t + ".args").read_text()) for t in ("test1", "extra", "mixed", "wide")), [])


def key(r):
    return r["suite"], r["query"], r["alias"], int(r["round"])


group = {}
for row in csv.DictReader(open("reads.csv")):
    group.setdefault(key(row), []).append(row)
idx = {
    k
    for k, rows in group.items()
    if statistics.median(float(x["rum_ms"]) for x in rows)
    > statistics.median(float(x["aa_ms"]) for x in rows) + 5
}
print("Scenarios with >5 ms regression", len(idx))
with open("bitmap.csv", "w") as f, api("aa") as base, api("rum") as normal:
    w = csv.writer(f)
    w.writerow(
        "rep suite query alias round aa_ms regular_ms no_bitmap_ms aa_status regular_status no_bitmap_status same".split()
    )
    with api("rum", "-c enable_bitmapscan=off") as alternative:
        for i in range(3):
            qs = [p for p in allqs if i == 0 or tuple(p[:4]) in idx]
            random.Random(i + 1903).shuffle(qs)
            for j, (s, n, k, r, p) in enumerate(qs):
                code, x, a = base(p)
                b = bs = 0
                y = x
                if tuple((s, n, k, r)) in idx:
                    if (i + j) % 2 == 0:
                        bs, y, b = normal(p)
                        cs, z, c = alternative(p)
                    else:
                        cs, z, c = alternative(p)
                        bs, y, b = normal(p)
                else:
                    cs, z, c = alternative(p)
                w.writerow(
                    [
                        i,
                        s,
                        n,
                        k,
                        r,
                        a,
                        b,
                        c,
                        code,
                        bs,
                        cs,
                        code == cs == 200 and bs in (0, 200) and x == y == z,
                    ]
                )
                if j % 100 == 0:
                    f.flush()
            print(i, len(qs), flush=True)
