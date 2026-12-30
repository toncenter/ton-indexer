import collections
import random

import psycopg

random.seed(707)
db = psycopg.connect(autocommit=True, prepare_threshold=None)
q = db.execute
q("set statement_timeout='10s'")
q("create temp table demo (id bigint primary key, tokens bytea[], val bigint)")
q("""insert into demo
select i, array[int4send(i % 2), int4send(2 + i % 47)], (i/16)::bigint
from generate_series(1,90000) i order by (i::bigint*104729)%90001""")
q("""create index demo_rum on demo using rum(tokens rum_anyarray_addon_ops,val rum_int8_attach_ops)
with (attach='val',to='tokens',order_by_attach=true)""")


def check(stage):
    q("analyze demo")
    q("set enable_seqscan=off")
    q("set enable_bitmapscan=off")
    q("set enable_sort=off")
    count = 0
    bad = 0
    plans = collections.Counter()
    for keys in (
        [1],
        [0, 1],
        [1, 52],
        [50],
        [2, 3, 4],
        [1, 2],
        list(range(47, 194)),
        list(range(80, 256)),
        list(range(180, 50, -1)) + [3, 42],
    ):
        ks = "array[" + ",".join("int4send(" + str(k) + ")" for k in keys) + "]"
        expect = q(f"select val,id from demo where (tokens && {ks}) is true order by val,id").fetchall()
        for desc in [True, False]:
            sign, dist, way = ("<", "<=|", "desc") if desc else (">", "|=>", "asc")
            scan = expect[::-1] if desc else expect[:]
            for i in [0, min(1, len(scan)), len(scan) // 2, max(0, len(scan) - 1), len(scan)] + [
                random.randrange(len(scan) + 1) for _ in range(8)
            ]:
                a, j = scan[i - 1] if i else ((6000, 999999) if desc else (0, -1))
                anchor = a if desc else a - 1
                for width in [0, 5, 8000]:
                    c = 100
                    edge = a - width if desc else a + width
                    filt = f"val between {min(a, edge)}::bigint and {max(a, edge)}::bigint and (val,id) {sign} ({a},{j})"
                    sql = f"select val,id from demo where tokens && {ks} and {filt} order by val {dist} ({anchor})::bigint, val {way},id {way} limit {c}"
                    if count % 15 == 0:
                        plan = q("explain (costs off) " + sql).fetchall()
                        plans[
                            "rum" if any("Index Scan using demo_rum" in s for (s,) in plan) else "other"
                        ] += 1
                    found = q(sql).fetchall()
                    want = [p for p in scan[i : i + c] if min(a, edge) <= p[0] <= max(a, edge)]
                    count += 1
                    if found != want:
                        bad += 1
                        if bad < 4:
                            print("WRONG", keys, desc, i, width, len(found), len(want), found[:3], want[:3])
    print(stage, count, bad, dict(plans), flush=True)
    assert bad == 0 and plans["rum"]


check("bulk")
q("delete from demo where id%13=0 or val between 600 and 740")
q("update demo set tokens=array[int4send(1),int4send(4)],val=val+100 where id%19=0")
q("insert into demo select id+90000,tokens,val+1 from demo where id%8=1")
check("churn")
q("vacuum analyze demo")
check("vacuum")
