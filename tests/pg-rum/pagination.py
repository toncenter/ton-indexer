import random

import psycopg

db = psycopg.connect(autocommit=True, prepare_threshold=None)
q = db.execute

random.seed(3404)
q("set statement_timeout=10000")
q(
    "create temp table churn as select i as id, ('0:'||repeat('2',64))::tonaddr as who, array[('0:'||repeat('1',64))::tonaddr,('0:'||lpad(to_hex((i%237)+2),64,'0'))::tonaddr] accounts, (i/7)*177::bigint lt,(i/167)::bigint ut from generate_series(1,150000) i order by (i*65537::bigint)%150001"
)
for axis in ("lt", "ut"):
    q(
        f"create index churn_{axis} on churn using rum(accounts rum_anyarray_addon_ops,{axis} rum_int8_attach_ops) with (attach='{axis}',to='accounts',order_by_attach=true)"
    )


def check(stage):
    q("analyze churn")
    q("set enable_seqscan=off")
    q("set enable_bitmapscan=off")
    total = 0
    wrong = 0
    for k in ["1" * 64, format(2, "064x"), format(102, "064x"), "2" * 64, "9" * 64]:
        who = f"ARRAY['0:{k}'::tonaddr]"
        for c in ("lt", "ut"):
            expected = q(
                f"select {c},id from churn where ({'accounts @> ' + who}) is true order by {c},id"
            ).fetchall()
            for desc in [False, True]:
                seq = expected[::-1] if desc else expected[:]
                sign, dist, way = ("<", "<=|", "desc") if desc else (">", "|=>", "asc")
                for i in sorted(
                    set(
                        [0, 1, 17, 100, len(seq) // 2, max(0, len(seq) - 101), len(seq)]
                        + [random.randint(0, len(seq)) for _ in range(7)]
                    )
                ):
                    if i > len(seq):
                        continue
                    a, j = seq[i - 1] if i else ((2**63 - 1, 2**31 - 1) if desc else (0, -1))
                    anchor = a if desc else a - 1
                    param = f"and {c} {sign}= {a} and ({c},id) {sign} ({a},{j})"
                    for cnt in [5, 1000]:
                        sql = f"select {c},id from churn where accounts @> {who} {param} order by {c} {dist} ({anchor})::bigint,{c} {way},id {way} limit {cnt}"
                        res = q(sql).fetchall()
                        total += 1
                        if res != seq[i : i + cnt]:
                            wrong += 1
                            if wrong < 8:
                                print(
                                    "WRONG", stage, k[-2:], c, desc, i, cnt, len(res), res[:2], seq[i : i + 2]
                                )
    print(stage, total, wrong)
    assert wrong == 0


check("bulk")
q("insert into churn select id+150000,who,accounts,lt+100000,ut+400 from churn where id%8=1")
q("delete from churn where id%13=1")
q("update churn set accounts=array[who],lt=lt+100,ut=ut+7 where id%17=1")
check("write")
q("vacuum analyze churn")
check("vacuum")
