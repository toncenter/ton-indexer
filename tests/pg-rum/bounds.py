import random
import statistics
import time

import psycopg

db = psycopg.connect(autocommit=True, prepare_threshold=None)
q = db.execute


def axisof(c, i):
    return 125000000000000 + ((i - 1) // 8) * 1000000 if c == "lt" else 1750000000 + (i - 1) // 250


q("""create temp table sy as select i::bigint id, array[('0:'||repeat('1',64))::tonaddr,
        ('0:'||lpad(to_hex(i%60000+2),64,'0'))::tonaddr] accounts,
        125000000000000+((i-1)/8)*1000000::bigint lt, 1750000000+(i-1)/250::bigint ut
        from generate_series(1,3000000) i""")
for col in ["lt", "ut"]:
    q(
        f"create index sy_{col}_attach on sy using rum(accounts rum_anyarray_addon_ops,{col} rum_int8_attach_ops) with(attach='{col}',to='accounts',order_by_attach=true)"
    )
q("analyze sy")

random.seed(123)


def check(c, desc, cur, n, offset=0):
    e = 1 if desc else -1
    a = axisof(c, cur)
    anchor = a if desc else a - 1
    sign, order, way = ("<", "<=|", "desc") if desc else (">", "|=>", "asc")
    pred = f"accounts @> ARRAY['0:{'1' * 64}'::tonaddr] and {c} {sign}= {a} and ({c}, id) {sign} ({a},{cur})"
    sql = f"select id from sy where {pred} order by {c} {order} {anchor}::bigint, {c} {way}, id {way} limit {n} offset {offset}"
    want = [i for i in range(cur - e * (offset + 1), cur - e * (offset + 1 + n), -e) if 1 <= i <= 3000000]
    t = time.perf_counter()
    found = [i[0] for i in q(sql)]
    assert found == want, (c, desc, cur, n, offset, found[:5], want[:5])
    ms = round((time.perf_counter() - t) * 1000, 3)

    return ms


q("set statement_timeout=8000")
for c in ["lt", "ut"]:
    for desc in [True, False]:
        times = []
        for cur in [0, 1, 2, 3, 99, 249, 250, 251, 983, 1000, 1001, 32768, 2999999, 3000000, 3000001] + [
            random.randint(1, 3000000) for _ in range(150)
        ]:
            times.append(
                check(c, desc, cur, random.choice([1, 10, 100, 1000]), random.choice([0, 0, 1, 100]))
            )
        print(c, desc, len(times), statistics.median(times), sorted(times)[156], max(times))

q("set statement_timeout=15000")
q("set enable_bitmapscan=off")
q("set enable_seqscan=off")
q("set enable_sort=off")
for dr in ("desc", "asc"):
    cmp, oper = ("<", "<=|") if dr == "desc" else (">", "|=>")
    for width in (0, 10, 100):
        origin = 125000000000000 - 1000000 if dr == "desc" else 125000000000000 + 375000 * 1000000
        if width:
            origin = 125000000000000 + 182000 * 1000000
        far = origin + (width * 1000000 if dr == "asc" else -width * 1000000)
        pivot = origin if dr == "desc" else origin - 1
        order = f"lt {oper} {pivot}::bigint,lt {dr}, id {dr}"
        pred = f"accounts @> ARRAY['0:{'1' * 64}'::tonaddr] and lt between {min(origin, far)}::bigint and {max(origin, far)}::bigint"
        sql = "select id from sy where " + pred + " order by " + order + " limit 1000"
        expected = q(
            "select id from sy where (" + pred + ") is true order by lt " + dr + ", id " + dr + " limit 1000"
        ).fetchall()
        assert q(sql).fetchall() == expected
        plan = q("explain(analyze,timing off,buffers,format json) " + sql).fetchone()[0][0]
        a = plan["Plan"]
        print(
            dr,
            width,
            a["Actual Rows"],
            a["Shared Hit Blocks"] + a["Shared Read Blocks"],
            plan["Execution Time"],
            "Index Scan" in str(plan),
            flush=True,
        )
# If predicates allow rows on both sides of the pivot, keep the second pass.
q(
    "create temp table ranges_demo as select i::bigint id, array[1, i%31] a, (i/10)::bigint lt from generate_series(1,6000) i"
)
q(
    "create index both_rum on ranges_demo using rum(a rum_anyarray_addon_ops,lt rum_int8_attach_ops) with(attach='lt',to='a',order_by_attach=true)"
)
q("analyze ranges_demo")
for op in ["<=|", "|=>"]:
    for bound in (
        "",
        "and lt>=300::bigint",
        "and lt>300::bigint",
        "and lt<=300::bigint",
        "and lt<300::bigint",
        "and lt between 250::bigint and 350::bigint",
    ):
        for pred in ("a @> array[1]", "a @> array[3]", "true"):
            sql = f"select id from ranges_demo where {pred} {bound} order by lt {op} 300::bigint,id"
            q("set enable_indexscan=on")
            q("set enable_seqscan=off")
            q("set enable_sort=off")
            v = q(sql).fetchall()
            q("set enable_indexscan=off")
            q("set enable_seqscan=on")
            q("set enable_sort=on")
            control = q(sql).fetchall()
            if v != control:
                print("wrong", op, bound, pred, len(v), len(control), v[:2], control[:2])
                raise AssertionError()
print("36 bounded and unbounded scans ok")
