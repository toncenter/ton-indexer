from common import connect, stream

db = connect()
q = db.execute
out = stream("storage", "variant table_name part heap indexes total")
ix = stream("indexes", "variant table_name name am size")
for v, s, tbl in [
    ("aa", "control", "actions"),
    ("aa", "control", "action_accounts"),
    ("rum", "hotread", "actions"),
    ("rum", "hotread", "action_time_bounds"),
]:
    t = s + "." + tbl
    parts = (
        [t]
        if tbl == "action_time_bounds"
        else [x[0] for x in q("select relid::text from pg_partition_tree(%s) where isleaf", (t,))]
    )
    totalix = 0
    for p in parts:
        row = q(
            "select pg_table_size(%s),pg_indexes_size(%s),pg_total_relation_size(%s)", (p, p, p)
        ).fetchone()
        assert row[0] + row[1] == row[2]
        totalix += row[1]
        out(v, tbl, p, *row)
    sumix = 0
    for i, am in q(
        "select c.relname,a.amname from pg_class c join pg_index x on x.indexrelid=c.oid join pg_am a on a.oid=c.relam where x.indrelid=%s::regclass and x.indisvalid and x.indisready",
        (t,),
    ):
        idx = s + "." + i
        if tbl == "action_time_bounds":
            size = q("select pg_total_relation_size(%s)", (idx,)).fetchone()[0]
        else:
            size = int(
                q(
                    "select sum(pg_total_relation_size(relid)) from pg_partition_tree(%s) where isleaf",
                    (idx,),
                ).fetchone()[0]
            )
        ix(v, tbl, i, am, size)
        sumix += size
    assert totalix == sumix, (totalix, sumix)
q("set search_path=hotread,public")
assert not q("select to_regclass('action_accounts')").fetchone()[0]
print(q("select count(*) from action_time_bounds").fetchone()[0])
