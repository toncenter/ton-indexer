from common import connect, stream

db = connect()
q = db.execute
q("set default_transaction_read_only=on")
q("set work_mem='144MB'")
q("set enable_hashjoin=on")
q("set enable_nestloop=off")
q("set enable_mergejoin=off")
q("set synchronize_seqscans=off")
emit = stream(
    "integrity",
    "part actions refs links missing_actions unknown_members different_initiator different_type different_sort bounds_missing",
)
for n in (39, 112, 113, 19, 26):
    suff = f"_p_{n * 1000000}_{(n + 1) * 1000000}"
    # Every link belongs to a unique action plus address. Equal cardinality and inclusion imply the same set.
    total, refs, bad = q(f"""select count(*),sum(cardinality(accounts)),count(*) filter(
        where lo is null or a.trace_end_utime not between lo and hi)
        from hotread.actions{suff} a left join
        (select bucket,min(lo) lo,max(hi) hi from hotread.action_time_bounds group by bucket) k
        on k.bucket=a.trace_end_lt/1000000000""").fetchone()
    res = q(f"""select count(*),count(*) filter(where a.trace_id is null),
        count(*) filter(where (l.account=any(a.accounts)) is not true),
        count(*) filter(where l.is_trace_initiator is distinct from (l.account=a.trace_root_account)),
        count(*) filter(where l.type is distinct from a.type),
        count(*) filter(where (l.trace_end_lt,l.trace_end_utime,l.action_end_lt,l.action_end_utime)
                     is distinct from (a.trace_end_lt,a.trace_end_utime,a.end_lt,a.end_utime))
        from control.action_accounts{suff} l left join hotread.actions{suff} a
        using(trace_id,action_id,trace_mc_seqno_end)""").fetchone()
    emit(n, total, refs, *res, bad)

    assert refs == res[0] and not any(res[1:]) and not bad, n
