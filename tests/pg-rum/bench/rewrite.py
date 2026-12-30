from common import connect, getcols, measure, stream

db = connect()
q = db.execute
q("set work_mem='64MB'")
cols = getcols(q)


def payload(src, columns="*", extra=""):
    with db.cursor().copy(
        "copy (select "
        + columns
        + " from trial."
        + src
        + " where trace_mc_seqno_end>=113996000 order by trace_mc_seqno_end,trace_id,action_id"
        + extra
        + ") to stdout (format binary)"
    ) as cp:
        return b"".join(map(bytes, cp))


actions = {"aa": payload("growth", cols), "rum": payload("growth")}
links = payload("rels", "*", ",account")
ns = list(range(113996000, 114000000))


def put(t, rows):
    with db.cursor().copy("copy " + t + " from stdin (format binary)") as cp:
        cp.write(rows)


def rewrite(v):
    with db.transaction():
        if v == "aa":
            links_deleted = q(
                "delete from action_accounts where trace_mc_seqno_end=any(%s::integer[])", (ns,)
            ).rowcount
            assert links_deleted == 104180
        deleted = q("delete from actions where trace_mc_seqno_end=any(%s::integer[])", (ns,)).rowcount
        assert deleted == 46744
        put("actions", actions[v])
        if v == "aa":
            put("action_accounts", links)


def size(v):
    return sum(
        q("select pg_total_relation_size(%s)", (t + "_p_113000000_114000000",)).fetchone()[0]
        for t in (["actions"] if v == "rum" else ["actions", "action_accounts"])
    )


emit = stream("rewrite", "variant ms wal records fpi fpi_bytes before after vacuum_ms vacuum_wal")
for v, s in [("aa", "control"), ("rum", "hotread")]:
    q("set search_path=" + s + ",public")
    assert q("select current_schema").fetchone()[0] == s
    q("checkpoint")
    prev = size(v)
    vals = measure(q, lambda: rewrite(v))
    after = size(v)

    def clean():
        q("vacuum actions_p_113000000_114000000")
        if v == "aa":
            q("vacuum action_accounts_p_113000000_114000000")

    cleaned = measure(q, clean)
    emit(v, *vals, prev, after, *cleaned[:2])
    assert q("select count(*) from actions where trace_mc_seqno_end>=113996000").fetchone()[0] == 46744
    if v == "aa":
        assert (
            q("select count(*) from action_accounts where trace_mc_seqno_end>=113996000").fetchone()[0]
            == 104180
        )
