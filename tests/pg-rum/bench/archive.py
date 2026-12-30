from common import (
    RUM,
    connect,
    create_schema,
    getcols,
    indexlist,
    measure,
    secondary,
    stream,
)

db = connect()
q = db.execute
ns = [113, 112, 39, 19, 26]
s = {"aa": "control", "rum": "hotread"}
assert q("select count(*) from public.actions").fetchone()[0] == 8585792
assert q("select count(*) from public.action_accounts").fetchone()[0] == 18893277
print("input ok", flush=True)
for line in indexlist():
    if any(" on " + x + " " in line for x in ["transactions", "messages", "blocks"]):
        q(line)
for name in ["blocks", "transactions", "messages", "traces"]:
    q("analyze public." + name)
q("set work_mem='96MB'")
q("set synchronize_seqscans=off")
q("set enable_hashjoin=on")
q("set enable_nestloop=off")
q("set enable_mergejoin=off")
q("create schema trial")
for n in ns:
    suf = f"_p_{n * 1000000}_{(n + 1) * 1000000}"
    # Prepare the common feed outside the measured interval.
    sql = f"""create unlogged table trial.feed{n} as select a.*,t.root_account as trace_root_account
    from public.actions{suf} a join public.traces{suf} t
    on a.trace_id=t.trace_id and a.trace_mc_seqno_end=t.mc_seqno_end"""
    count = q(sql).rowcount
    assert count == q(f"select count(*) from public.actions{suf}").fetchone()[0]
    print("feed", n, count, flush=True)
q("reset enable_mergejoin")
q("reset enable_nestloop")
cols = getcols(q)
for v in s:
    create_schema(q, s[v], v, ns)
emit = stream("archive", "variant step part ms wal records fpi fpi_bytes")


def schema(v):
    q("set search_path=" + s[v] + ",public")


for i, n in enumerate(ns):
    for v in ["aa", "rum"] if i % 2 == 0 else ["rum", "aa"]:
        schema(v)
        q("checkpoint")
        sel = cols if v == "aa" else "*"
        emit(v, "actions", n, *measure(q, lambda: q(f"insert into actions select {sel} from trial.feed{n}")))
        if v == "aa":
            emit(
                v,
                "links",
                n,
                *measure(
                    q,
                    lambda: q(
                        f"insert into action_accounts select * from public.action_accounts_p_{n * 1000000}_{(n + 1) * 1000000}"
                    ),
                ),
            )
    q(f"drop table trial.feed{n}")
for v in ["rum", "aa"]:
    schema(v)
    q("checkpoint")
    for i, (tag, line) in enumerate(secondary(v)):
        emit(v, tag, i, *measure(q, lambda: q(line)))
    if v == "rum":
        emit(v, "bounds", 0, *measure(q, lambda: q((RUM / "ranges.sql").read_text())))
    q("analyze actions")
    if v == "aa":
        q("analyze action_accounts")
    assert q("select count(*) from actions").fetchone()[0] == 8585792
    if v == "aa":
        assert q("select count(*) from action_accounts").fetchone()[0] == 18893277
q("set search_path=public")
# Prevent a silent fallback to public.action_accounts via search_path.
q("alter table public.action_accounts rename to raw_links")
assert q("select count(*) from hotread.action_time_bounds").fetchone()[0] > 0
q("checkpoint")
print("done", flush=True)
