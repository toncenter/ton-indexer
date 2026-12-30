import collections

import psycopg

d = psycopg.connect(autocommit=True, prepare_threshold=None)
q = d.execute
q("set statement_timeout='12s'")
q("create temp table probe(id int, keys int[], v bigint)")
q("""insert into probe select i,case when i%29=0 then null when i%23=0 then '{}'::int[]
     when i%11=0 then array[1,null] else array[1,2+i%17] end,
     i/10 from generate_series(1,15000)i""")
q(
    "create index att on probe using rum(keys rum_anyarray_addon_ops,v rum_int8_attach_ops) with(attach='v',to='keys',order_by_attach=true)"
)
q("set enable_bitmapscan=off")
q("set enable_seqscan=off")
q("set enable_sort=off")


def compare(stage):
    q("analyze probe")
    totals = collections.Counter()
    for flag in ("on", "off"):
        q("set enable_bitmapscan=" + flag)
        for col in (
            "true",
            "v>=300::bigint",
            "v=500::bigint",
            "v<600::bigint",
            "v between 128::bigint and 1823::bigint",
        ):
            for x in (
                "true",
                "keys && array[1,5]",
                "keys @> array[3]",
                "keys @> array[1,2]",
                "keys @> '{}'::int[]",
                "keys && array[99]",
            ):
                for op in ("", "<=|", "|=>"):
                    if col == x == "true" and not op:
                        continue
                    if flag == "on" and op:
                        continue
                    order = "v " + op + " 500::bigint, id" if op else "id"
                    sql = f"select id from probe where {x} and {col} order by {order}"
                    q("set enable_indexscan=off")
                    q("set enable_bitmapscan=off")
                    q("set enable_seqscan=on")
                    q("set enable_sort=on")
                    want = q(sql).fetchall()
                    q("set enable_seqscan=off")
                    q("set enable_indexscan=" + ("off" if flag == "on" else "on"))
                    q("set enable_bitmapscan=" + flag)
                    q("set enable_sort=off")
                    plan = q("explain (costs off) " + sql).fetchall()
                    scan = (
                        "bitmap"
                        if any("Bitmap Index Scan on att" in r for (r,) in plan)
                        else ("index" if any("Index Scan using att" in r for (r,) in plan) else "seq")
                    )
                    totals[scan] += 1
                    got = q(sql).fetchall()
                    if got != want:
                        i = next(
                            (i for i in range(min(len(want), len(got))) if want[i] != got[i]),
                            min(len(want), len(got)),
                        )
                        print(
                            "ERROR",
                            stage,
                            scan,
                            sql,
                            len(got),
                            len(want),
                            i,
                            got[i : i + 3],
                            want[i : i + 3],
                            plan,
                        )
                        raise AssertionError
    print(stage, dict(totals))
    assert totals["index"] > 0 and totals["bitmap"] > 0


compare("built")
q("insert into probe select i,array[1,3], i/10 from generate_series(15001,53000) i")
q("insert into probe select i,array[1,2], i%2300 from generate_series(53001,60000) i")
q("delete from probe where id%7=0")
q("update probe set v=200 where id%101=0")
q("vacuum analyze probe")
compare("changed")
q("reindex index att")
compare("reindexed")
for ddl in ("v rum_int8_attach_ops", "keys rum_anyarray_addon_ops, v rum_int8_attach_ops"):
    try:
        q("create index invalid_att on probe using rum(" + ddl + ")")
    except psycopg.errors.InvalidObjectDefinition:
        pass
    else:
        raise AssertionError("invalid index accepted")
print("misuse rejected")

q("create temp table nullprobe as select array[1] as keys, null::bigint as v")
for sql in (
    "insert into probe values(-1, array[1], null)",
    "create index null_att on nullprobe using rum(keys rum_anyarray_addon_ops, v rum_int8_attach_ops) with(attach='v',to='keys',order_by_attach=true)",
):
    try:
        q(sql)
    except psycopg.errors.NotNullViolation:
        pass
    else:
        raise AssertionError("null scalar accepted")
print("nulls rejected")
