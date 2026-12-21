"""Exercise client-visible pgton behavior on a disposable server from run.sh."""
import argparse
import base64
from pathlib import Path
import random
import struct

import psycopg


def scalar(db, sql, args=None):
    return db.execute(sql, args).fetchone()[0]


def copy_in(db, table, payload, fmt):
    with db.cursor().copy(f"COPY {table} FROM STDIN (FORMAT {fmt})") as stream:
        stream.write(payload)


def copy_out(db, query, fmt):
    with db.cursor().copy(f"COPY ({query}) TO STDOUT (FORMAT {fmt})") as stream:
        return b"".join(stream)


def binary_copy(rows):
    buf = bytearray(b"PGCOPY\n\xff\r\n\x00" + bytes(8))
    for row in rows:
        buf.extend(struct.pack("!h", len(row)))
        for value in row:
            buf.extend(struct.pack("!i", -1 if value is None else len(value)))
            if value is not None:
                buf.extend(value)
    return bytes(buf) + b"\xff\xff"


def addresses():
    # Yield in logical order. Build wire bytes independently from the extension.
    yield "addr_none", bytes.fromhex("80000000")
    for kind in ("ext", "std", "var"):
        if kind == "std":
            for wc in (-1001, -1, 0, 1, 2147483647):
                for data in (bytes(32), bytes(range(32)), b"\xff" * 32):
                    yield f"{wc}:{data.hex().upper()}", struct.pack("!i", wc) + data
            continue
        for n in range(512):
            size = (n + 7) // 8
            data = (((1 << n) - 1) << (size * 8 - n)).to_bytes(size, "big")
            digits = data.hex().upper()[:(n + 3) // 4]
            if kind == "ext":
                yield f"ext${n}:{digits}", struct.pack("!HH", 0x8002, n) + data
            else:
                yield f"var$-2:{n}:{digits}", struct.pack("!HHi", 0x8001, n, -2) + data


def check_io(db):
    rng = random.Random(14)
    rows = []
    lines = []
    for i, (address, wire) in enumerate(addresses()):
        h = rng.randbytes(32)
        body = rng.randbytes(1 << 20 if i == 1 else i % 257)
        rows.append((struct.pack("!i", i), h, wire, body))
        lines.append(b"\t".join([str(i).encode(), base64.b64encode(h), address.encode(), base64.b64encode(body)]))
    lines.append(b"-1\t\\N\t\\N\t\\N")
    rows.append((struct.pack("!i", -1), None, None, None))
    text = b"\n".join(lines) + b"\n"
    binary = binary_copy(rows)
    db.execute("CREATE TABLE samples(id int, h tonhash, a tonaddr, b tonbytes)")
    db.execute("CREATE TABLE decoded (LIKE samples)")
    copy_in(db, "samples", text, "text")
    copy_in(db, "decoded", binary, "binary")
    for table in ("samples", "decoded"):
        query = f"SELECT * FROM {table} ORDER BY id=-1, id"
        assert copy_out(db, query, "binary") == binary
        assert copy_out(db, query, "text") == text

    # Sorting hashes as Base64 would break webhook cursors for equal LT.
    for col, pos, typ in [("a", 2, "tonaddr"), ("h", 1, "tonhash"), ("b", 3, "tonbytes")]:
        ids = list(range(len(rows) - 1))
        if col != "a":
            ids.sort(key=lambda i: rows[i][pos])
        actual = scalar(db, f"SELECT array_agg(id ORDER BY {col},id) FROM samples WHERE id>=0")
        assert actual == ids, typ
        assert scalar(db, f"""
            SELECT bool_and(x = y AND {typ}_cmp(x,y)=0 AND
                       {typ}_hash(x)={typ}_hash_extended(y,0)::bit(32)::int AND
                       {typ}_hash_extended(x,42)={typ}_hash_extended(y,42))
            FROM (SELECT s.{col} x,d.{col} y FROM samples s JOIN decoded d USING(id) WHERE id>=0) q
        """), typ
        assert scalar(db, f"""
            SELECT bool_and(x <= y AND y >= x AND (x < y) = (y > x)
                       AND {typ}_cmp(x,y)<=0 AND {typ}_cmp(y,x)>=0
                       AND (x=y)=({typ}_cmp(x,y)=0) AND (x=y)=({typ}_send(x)={typ}_send(y)))
            FROM (SELECT {col} x,lead({col}) OVER (ORDER BY {col},id) y FROM samples) q
        """), typ
    print(f"PASS text/binary COPY, ordering and hash consistency: {len(rows)} rows including NULL and 1 MiB BOC-sized data")


def expect_error(fn, codes):
    try:
        fn()
    except psycopg.Error as exc:
        if exc.sqlstate not in codes:
            raise
    else:
        raise AssertionError(f"expected SQLSTATE {codes}")


def check_inputs(db):
    raw = b"\xfb\xff" + bytes(range(30))
    canonical = base64.b64encode(raw).decode()
    url = base64.urlsafe_b64encode(raw).decode()
    for value in (raw.hex(), raw.hex().upper(), canonical, canonical[:-1], url, url[:-1]):
        assert scalar(db, "SELECT tonhash_send(%s::tonhash)", (value,)) == raw
    assert scalar(db, "SELECT 'ext$12:abc'::tonaddr::text") == "ext$12:ABC"
    for typ, values in {
        "tonaddr": ["", "1:00", "0:" + "g" * 64, "2147483648:" + "0" * 64,
                    "ext$512:", "ext$5:AF", "var$-1:1:F", "var$0:8:A"],
        "tonhash": ["", "Z" * 42, "!" * 44, "Z" * 64],
        "tonbytes": ["!", "AB!D"],
    }.items():
        for value in values:
            expect_error(lambda: db.execute(f"SELECT %s::{typ}", (value,)), {"22P02", "22023"})
    for h, a in [(bytes(31), None), (bytes(33), None), (None, bytes(35)),
                 (None, bytes.fromhex("80020005af")), (None, bytes.fromhex("8001000700000000ad"))]:
        payload = binary_copy([(bytes(4), h, a, None)])
        expect_error(lambda: copy_in(db, "decoded", payload, "binary"), {"22P03"})
    print("PASS input aliases, malformed text, binary sizes and unused bits")


def plan(db, query):
    return "\n".join(row[0] for row in db.execute("EXPLAIN (COSTS OFF) " + query))


def check_queries(db):
    db.execute("CREATE TABLE probe AS SELECT * FROM samples WHERE id>1")
    db.execute("ANALYZE probe")
    db.execute("SET plan_cache_mode=force_generic_plan")
    db.execute("SET enable_seqscan=off")
    for col, typ in [("a", "tonaddr"), ("h", "tonhash"), ("b", "tonbytes")]:
        key = scalar(db, f"SELECT {col}::text FROM probe WHERE id=10")
        for method in ("hash", "btree"):
            index = f"{col}_{method}"
            db.execute(f"CREATE INDEX {index} ON probe USING {method}({col})")
            query = f"SELECT id FROM probe WHERE {col}='{key}'::{typ}"
            assert index in plan(db, query), query
            assert db.execute(query).fetchall() == [(10,)]
            if method == "hash":
                db.execute(f"DROP INDEX {index}")
        db.execute(f"PREPARE typed_{col}({typ}[]) AS SELECT id FROM probe WHERE {col}=ANY($1)")
        query = f"EXECUTE typed_{col}(ARRAY['{key}','{key}',NULL]::{typ}[])"
        assert f"{col}_btree" in plan(db, query)
        assert db.execute(query).fetchall() == [(10,)]
        with db.transaction():
            db.execute("SET LOCAL enable_seqscan=on")
            db.execute("SET LOCAL enable_indexscan=off")
            db.execute("SET LOCAL enable_bitmapscan=off")
            sequential = f"SELECT id FROM probe WHERE {col}=ANY(ARRAY['{key}',NULL]::{typ}[])"
            assert "Seq Scan" in plan(db, sequential)
            assert db.execute(sequential).fetchall() == [(10,)]
        db.execute(f"PREPARE scalar_{col} AS SELECT id FROM probe WHERE {col}=$1")
        assert scalar(db, f"EXECUTE scalar_{col}('{key}')") == 10
        ordered = f"SELECT {col} FROM probe ORDER BY {col}"
        assert f"{col}_btree" in plan(db, ordered)
        assert copy_out(db, ordered, "binary") == copy_out(
            db, f"SELECT {col} FROM samples WHERE id>1 ORDER BY {col}", "binary")
    db.execute("RESET enable_seqscan")
    assert scalar(db, "SELECT count(DISTINCT a) FROM probe") == scalar(db, "SELECT count(*) FROM probe")
    with db.transaction():
        db.execute("SET LOCAL enable_nestloop=off")
        db.execute("SET LOCAL enable_mergejoin=off")
        query = "SELECT count(*) FROM probe l JOIN probe r ON l.h=r.h"
        assert "Hash Join" in plan(db, query)
        assert scalar(db, query) == scalar(db, "SELECT count(*) FROM probe")
    print("PASS typed prepared statements, ANY, B-tree/hash indexes, sequential scans, DISTINCT and hash join")


def check_gaps(db):
    # Only the exact 0.1 deficiencies below are allowed during the transition.
    gaps = []
    classes = dict(db.execute("""
        SELECT c.opcname,amvalidate(c.oid) FROM pg_opclass c
        WHERE opcintype IN ('tonhash'::regtype,'tonaddr'::regtype,'tonbytes'::regtype)
    """))
    for typ in ("tonhash", "tonaddr", "tonbytes"):
        for name in [typ + "_ops", typ + "_hash_ops"]:
            if not classes[name]:
                assert typ != "tonbytes", name
                gaps.append("amvalidate " + name)
        eq = db.execute("""
            SELECT oprcanmerge,oprnegate<>0,oprcanhash FROM pg_operator
            WHERE oprleft=%s::regtype AND oprright=oprleft AND oprname='='
        """, (typ,)).fetchone()
        assert eq and eq[2], typ
        if not eq[0]:
            gaps.append(typ + " MERGES")
        if not eq[1]:
            gaps.append(typ + " <> negator")
        if typ != "tonbytes" and not scalar(db, f"""
            SELECT to_regprocedure('min({typ})') IS NOT NULL AND to_regprocedure('max({typ})') IS NOT NULL
        """):
            gaps.append(typ + " min/max")
        try:
            assert not scalar(db, "SELECT pg_input_is_valid('!', %s)", (typ,))
        except psycopg.errors.InvalidTextRepresentation:
            gaps.append(typ + " soft input errors")

    unsafe = scalar(db, """
        SELECT count(*) FROM pg_proc p JOIN pg_depend d ON d.objid=p.oid AND d.classid='pg_proc'::regclass
        JOIN pg_extension e ON e.oid=d.refobjid AND d.refclassid='pg_extension'::regclass
        WHERE e.extname='pgton' AND d.deptype='e' AND p.proparallel<>'s'
    """)
    if unsafe:
        assert unsafe <= 56
        gaps.append(f"parallel safety ({unsafe} functions)")
    with db.transaction():
        db.execute("SET LOCAL enable_nestloop=off")
        db.execute("SET LOCAL enable_hashjoin=off")
        query = "SELECT count(*) FROM probe l JOIN probe r ON l.a=r.a"
        if "Merge Join" not in plan(db, query):
            gaps.append("merge join plan")
        else:
            assert scalar(db, query) == scalar(db, "SELECT count(*) FROM probe")
    with db.transaction():
        db.execute("SET LOCAL min_parallel_table_scan_size=0")
        db.execute("SET LOCAL parallel_setup_cost=0")
        db.execute("SET LOCAL parallel_tuple_cost=0")
        db.execute("SET LOCAL enable_indexscan=off")
        db.execute("SET LOCAL enable_bitmapscan=off")
        assert "Gather" in plan(db, "SELECT count(*) FROM probe WHERE id>1")
        if "Gather" not in plan(db, "SELECT count(*) FROM probe WHERE a>'addr_none'"):
            gaps.append("parallel scan plan")

    for typ in ("text", "varchar"):
        # Future releases may reject the uncast mixed comparison during parsing.
        with db.transaction():
            db.execute("SET LOCAL enable_seqscan=off")
            try:
                with db.transaction():
                    db.execute(f"PREPARE mixed_{typ}({typ}[]) AS SELECT id FROM probe WHERE a=ANY($1)")
                    result = db.execute(f"EXECUTE mixed_{typ}('{{ext$1:8,ext$2:C}}')")
                    assert sorted(result.fetchall()) == [(2,), (3,)]
            except psycopg.errors.UndefinedFunction:
                pass
            except psycopg.InternalError as exc:
                if exc.sqlstate != "XX000" or "missing support function 1(" not in str(exc):
                    raise
                gaps.append(f"indexed tonaddr = ANY({typ}[])")
    for typ, value in (("tonbytes", "AQ==Ag=="), ("tonbytes", "AR=="), ("tonhash", "A" * 42 + "B=")):
        try:
            db.execute(f"SELECT %s::{typ}", (value,))
        except psycopg.errors.InvalidTextRepresentation:
            continue
        gaps.append(f"noncanonical {typ} input {value}")
    return gaps


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("socket", type=Path)
    parser.add_argument("image")
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--benchmark", type=int, metavar="ROWS")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions must be enabled")
    if (args.benchmark is None) != (args.output is None) or (args.output and args.benchmark < 1000):
        parser.error("provide --benchmark ROWS (>=1000) together with --output FILE")
    with psycopg.connect(host=str(args.socket), port=5432, dbname="postgres", user="postgres",
                         autocommit=True, prepare_threshold=None) as db:
        assert db.info.server_version // 10000 == 18
        db.execute("CREATE EXTENSION pgton")
        version = scalar(db, "SELECT extversion FROM pg_extension WHERE extname='pgton'")
        print(f"PostgreSQL {db.info.server_version}, pgton {version}, {args.image}")
        check_io(db)
        check_inputs(db)
        check_queries(db)
        gaps = check_gaps(db)
        for name in gaps:
            print("GAP", name)
        print(f"{len(gaps)} known contract gaps")
        if gaps and (args.strict or version != "0.1"):
            raise SystemExit("pgton contract incomplete")
        if args.benchmark:
            from benchmark import benchmark
            db.execute("RESET ALL")
            benchmark(db, args.benchmark, args.image, version, gaps, args.output)


if __name__ == "__main__":
    main()
