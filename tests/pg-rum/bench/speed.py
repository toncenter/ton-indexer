import csv
import random
import time

from common import RUM, connect, create_schema, getcols, measure, secondary, stream

db = connect()
q = db.execute
q("set synchronize_seqscans=off")
q("set work_mem='64MB'")
cols = getcols(q)


def prepare():
    if q("select to_regclass('trial.growth')").fetchone()[0]:
        return
    with db.transaction():
        for name, src, key in [
            ("growth", "hotread.actions", ""),
            ("rels", "control.action_accounts", ",account"),
        ]:
            q(f"""create unlogged table trial.{name} as select * from {src} where trace_mc_seqno_end>=113992000 and trace_mc_seqno_end<114000000
                order by trace_mc_seqno_end,trace_id,action_id{key}""")


def files(kind, low):
    tbl = "rels" if kind == "links" else "growth"
    col = cols if kind == "actions" else "*"
    where = f"trace_mc_seqno_end>={low} and trace_mc_seqno_end<114000000"
    query = f"select {col} from trial.{tbl} where {where} order by trace_mc_seqno_end,trace_id,action_id" + (
        ",account" if kind == "links" else ""
    )
    counts = q(
        f"select trace_mc_seqno_end,count(*) from trial.{tbl} where {where} group by 1 order by 1"
    ).fetchall()
    with db.cursor().copy("copy (" + query + ") to stdout (format binary)") as cp:
        chunks = list(map(bytes, cp))
    assert len(chunks) == sum(x[1] for x in counts) + 1 and chunks[-1] == b"\xff\xff"
    hdr = chunks[0][:19]
    chunks[0] = chunks[0][19:]
    assert hdr[:7] == b"PGCOPY\n"
    if low == 113996000:
        return {0: (sum(a[1] for a in counts), hdr + b"".join(chunks))}
    result = {}
    i = 0
    for mc, n in counts:
        result[mc] = (n, hdr + b"".join(chunks[i : i + n]) + chunks[-1])
        i += n
    return result


def copyto(tbl, buf):
    with db.cursor().copy(f"copy {tbl} from stdin (format binary)") as cp:
        cp.write(buf)


def create(v, mode):
    name = "speed_" + v
    q("drop schema if exists " + name + " cascade")
    create_schema(q, name, v, [113])
    if mode != "backfill":
        q(
            "insert into actions select "
            + ("*" if v == "rum" else cols)
            + " from trial.growth where trace_mc_seqno_end<113996000"
        )
        if v != "rum":
            q("insert into action_accounts select * from trial.rels where trace_mc_seqno_end<113996000")
        for tag, line in secondary(v):
            q(line)
        if v == "rum":
            q((RUM / "ranges.sql").read_text())
        q("analyze actions")
        if v != "rum":
            q("analyze action_accounts")
    if mode == "checkpoint":
        q("checkpoint")


def run(v, mode, rep, data):
    create(v, mode)
    actions = data["rum" if v == "rum" else "actions"]
    rels = data["links"]
    bins = []
    for mc in actions:
        na, rows = actions[mc]
        nl, links = rels.get(mc, (0, None))
        bins.append((mc, na, nl, rows, links))
    assert set(rels) <= set(actions)
    times = []

    def insert():
        for mc, na, nl, rows, links in bins:
            start = time.perf_counter()
            with db.transaction():
                copyto("actions", rows)
                if v != "rum" and nl:
                    copyto("action_accounts", links)
            times.append((mc, na, nl, round((time.perf_counter() - start) * 1000, 4)))

    res = measure(q, insert)
    drain = [0] * 5
    if mode != "backfill" and v == "aa":
        idx = q("""select indexrelid::regclass::text from pg_index join pg_class on oid=indexrelid
                where indrelid='actions_p_113000000_114000000'::regclass and relam=(select oid from pg_am where amname='gin')""").fetchone()[
            0
        ]
        drain = measure(q, lambda: q("select gin_clean_pending_list(%s::regclass)", (idx,)))
    nrows = sum(x[1] for x in times)
    nrel = sum(x[2] for x in times)
    assert q("select count(*) from actions where trace_mc_seqno_end>=113996000").fetchone()[0] == nrows
    if v != "rum":
        assert (
            q("select count(*) from action_accounts where trace_mc_seqno_end>=113996000").fetchone()[0]
            == nrel
        )
    if mode != "blocks":
        assert nrows == 46744 and nrel == 104180
    if mode == "blocks":
        for row in times:
            live.writerow([v, rep, *row])
        live_out.flush()
    emit(v, mode, rep, nrows, nrel, len(times), *res, drain[0], drain[1])


prepare()
random.seed(16813)
emit = stream("writes", "variant mode rep actions links txns ms wal records fpi fpi_bytes drain_ms drain_wal")
live_out = open("blocks.csv", "w")
live = csv.writer(live_out)
live.writerow("variant rep mc_seqno actions links ms".split())
variants = ["aa", "bare", "rum"]
for mode, reps in [("backfill", 6), ("seed", 6), ("blocks", 4), ("checkpoint", 4)]:
    data = {
        name: files(name, 113999500 if mode == "blocks" else 113996000)
        for name in ["rum", "actions", "links"]
    }
    for rep in range(reps):
        q("checkpoint")
        random.shuffle(variants)
        for v in variants:
            run(v, mode, rep, data)
