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
            for wc in (-2147483647, -2147418113, -2147287040, -1001, -2, -1, 0, 1, 2147483647):
                for data in (bytes(32), bytes(range(32)), b"\xff" * 32):
                    yield f"{wc}:{data.hex().upper()}", struct.pack("!i", wc) + data
            continue
        workchains = (None,) if kind == "ext" else (-2147483648, -2, -1, 0, 1, 2147483647)
        for wc in workchains:
            for n in range(512):
                size = (n + 7) // 8
                data = (((1 << n) - 1) << (size * 8 - n)).to_bytes(size, "big")
                digits = data.hex().upper()[:(n + 3) // 4]
                if wc is None:
                    yield f"ext${n}:{digits}", struct.pack("!HH", 0x8002, n) + data
                else:
                    yield f"var${wc}:{n}:{digits}", struct.pack("!HHi", 0x8001, n, wc) + data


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
                       AND (x<>y)=({typ}_cmp(x,y)<>0) AND (x=y)=({typ}_cmp(x,y)=0) AND (x=y)=({typ}_send(x)={typ}_send(y)))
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
    for value in (b"", b"abc", bytes(1 << 20), bytes.fromhex("8000000000"),
                  bytes.fromhex("80020000ff"), bytes.fromhex("80020001ff"),
                  bytes.fromhex("80010000"), bytes.fromhex("8001020000000000") + bytes(64)):
        payload = binary_copy([(bytes(4), None, value, None)])
        expect_error(lambda: copy_in(db, "decoded", payload, "binary"), {"22P03"})
    print("PASS input aliases, malformed text, binary sizes and unused bits")


def check_storage(db):
    fixture = Path(__file__).resolve().parents[2] / "ton-index-go/index/models/testdata/pgton.txt"
    for line in fixture.read_text().splitlines():
        typ, value, expected, wire = line.split("|")
        assert typ in ("tonaddr", "tonhash", "tonbytes")
        if expected == "-":
            assert not scalar(db, "SELECT pg_input_is_valid(%s,%s)", (value, typ)), line
        else:
            result = db.execute(f"SELECT v::text, {typ}_send(v) FROM (SELECT %s::{typ} v) q", (value,)).fetchone()
            assert result == (expected, bytes.fromhex(wire)), line

    db.execute("CREATE TABLE packed AS SELECT true AS flag,a,h,b FROM samples")
    assert db.execute("""
        SELECT min(pg_column_size(a)), max(pg_column_size(a))
        FROM packed WHERE a::text ~ '^(-1|0):'
    """).fetchone() == (34, 34)
    assert scalar(db, "SELECT typalign='c' FROM pg_type WHERE oid='tonhash'::regtype")
    assert scalar(db, """
        SELECT bool_and(a=a::text::tonaddr AND tonaddr_hash(a)=tonaddr_hash(a::text::tonaddr)
                   AND a=ANY(ARRAY[a,NULL]) AND h=ANY(ARRAY[h,NULL])
                   AND b::bytea=tonbytes_send(b) AND b::bytea::tonbytes=b)
        FROM packed
    """)
    for col in ("h", "a", "b"):
        ordered = f"SELECT {col} FROM packed ORDER BY {col}"
        assert copy_out(db, ordered, "binary") == copy_out(
            db, f"SELECT {col} FROM samples ORDER BY {col}", "binary")
    assert scalar(db, """
        SELECT count(*)=2 FROM pg_cast WHERE castmethod='b' AND castcontext='e' AND
            (castsource,casttarget) IN (('tonbytes'::regtype,'bytea'::regtype),('bytea'::regtype,'tonbytes'::regtype))
    """)
    db.execute("CREATE TABLE toasted (b tonbytes)")
    for mode in ("EXTENDED", "EXTERNAL"):
        db.execute(f"ALTER TABLE toasted ALTER COLUMN b SET STORAGE {mode}")
        db.execute("INSERT INTO toasted VALUES (decode(repeat('abc0',65536),'hex')::tonbytes)")
    assert scalar(db, "SELECT count(pg_column_compression(b)) FROM toasted") == 1
    assert scalar(db, """
        SELECT bool_and(x.b=y.b AND tonbytes_hash(x.b)=tonbytes_hash(y.b) AND x.b<>''::tonbytes
                   AND x.b::bytea=tonbytes_send(y.b) AND x.b::text::tonbytes=x.b)
        FROM toasted x CROSS JOIN toasted y
    """)
    print("PASS shared vectors, packed and unaligned attributes, binary casts and TOAST")


def plan(db, query):
    return "\n".join(row[0] for row in db.execute("EXPLAIN (COSTS OFF) " + query))


def check_sort_support(db):
    # Distinct keys share their first machine word. The final bytes decide ties.
    keys = [bytes([i // 4]) + bytes(29) + struct.pack("!H", i) for i in range(1024)]
    rng = random.Random(18)
    shuffled = keys * 16
    rng.shuffle(shuffled)
    db.execute("CREATE TABLE ties(h tonhash, a tonaddr, b tonbytes)")
    copy_in(db, "ties", binary_copy((k, bytes(4) + k, k) for k in shuffled), "binary")
    db.execute("VACUUM ANALYZE ties")
    with db.transaction():
        db.execute("SET LOCAL max_parallel_workers_per_gather=0")
        for col in ("h", "a", "b"):
            wire = [(bytes(4) + k if col == "a" else k,) for k in keys]
            expected = binary_copy(row for row in wire for _ in range(16))
            ordered = f"SELECT {col} FROM ties ORDER BY {col}"
            for mem in ("16MB", "64kB"):
                db.execute(f"SET LOCAL work_mem='{mem}'")
                assert "Sort" in plan(db, ordered)
                assert copy_out(db, ordered, "binary") == expected
                assert copy_out(db, f"SELECT DISTINCT {col} FROM ties ORDER BY {col} DESC",
                                "binary") == binary_copy(reversed(wire))

            db.execute(f"CREATE INDEX plain ON ties({col}) WITH (deduplicate_items=off)")
            plain = scalar(db, "SELECT pg_relation_size('plain')")
            db.execute("DROP INDEX plain")
            db.execute(f"CREATE INDEX compact ON ties({col})")
            assert scalar(db, "SELECT pg_relation_size('compact')") < plain, col
            db.execute("SET LOCAL enable_seqscan=off")
            assert "Index Only Scan using compact" in plan(db, ordered)
            assert copy_out(db, ordered, "binary") == expected
            db.execute("SET LOCAL enable_seqscan=on")
            db.execute("DROP INDEX compact")

        db.execute("SET LOCAL work_mem='16MB'")
        db.execute("CREATE TEMP TABLE bodies(hash tonhash PRIMARY KEY, body tonbytes) ON COMMIT DROP")
        inserted = db.execute("""
            INSERT INTO bodies SELECT h,b FROM ties ORDER BY h ON CONFLICT DO NOTHING
            RETURNING tonhash_send(hash)
        """)
        assert [k for k, in inserted] == keys
        # One prefix for the entire sort exercises the low-cardinality fallback.
        assert scalar(db, """
            SELECT array_agg(i ORDER BY lpad(to_hex(i),64,'0')::tonhash)
            FROM generate_series(20000,1,-1) g(i)
        """) == list(range(1, 20001))
    print("PASS prefix ties, external sort, B-tree deduplication, index-only reads and body insertion order")


def check_queries(db):
    db.execute("CREATE TABLE probe AS SELECT * FROM samples WHERE id>1")
    db.execute("VACUUM ANALYZE probe")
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
        db.execute(f"PREPARE strings_{col}(text[]) AS SELECT id FROM probe WHERE {col}=ANY($1::{typ}[])")
        query = f"EXECUTE strings_{col}(ARRAY['{key}',NULL])"
        assert f"{col}_btree" in plan(db, query)
        assert db.execute(query).fetchall() == [(10,)]
        for condition in (f"'{key}'={col}", f"{col} IN ('{key}','{key}',NULL)"):
            assert db.execute("SELECT id FROM probe WHERE " + condition).fetchall() == [(10,)]
        for other in ("text", "varchar"):
            for expr in (f"{col}=$1::{other}", f"$1::{other}={col}", f"{col}=ANY($1::{other}[])"):
                expect_error(lambda: db.execute("PREPARE bad AS SELECT id FROM probe WHERE " + expr), {"42883"})
        ordered = f"SELECT {col} FROM probe ORDER BY {col}"
        assert f"Index Only Scan using {col}_btree" in plan(db, ordered)
        assert copy_out(db, ordered, "binary") == copy_out(
            db, f"SELECT {col} FROM samples WHERE id>1 ORDER BY {col}", "binary")
        if typ != "tonbytes":
            assert scalar(db, f"""
                SELECT min({col}) = ({ordered} LIMIT 1) AND max({col}) = ({ordered} DESC LIMIT 1)
                FROM probe
            """)
    db.execute("RESET enable_seqscan")
    for col in ("a", "h", "b"):
        counts = [row[0] for row in db.execute(f"SELECT count(*) FROM probe GROUP BY {col}")]
        assert scalar(db, f"SELECT count(DISTINCT {col}) FROM probe") == len(counts)
        for disabled, expected in (("mergejoin", "Hash Join"), ("hashjoin", "Merge Join")):
            with db.transaction():
                db.execute("SET LOCAL enable_nestloop=off")
                db.execute(f"SET LOCAL enable_{disabled}=off")
                query = f"SELECT count(*) FROM probe l JOIN probe r ON l.{col}=r.{col}"
                assert expected in plan(db, query)
                assert scalar(db, query) == sum(n * n for n in counts)
    print("PASS typed parameters, IN/ANY, mixed type rejection, B-tree/hash, index-only and sequential scans")
    print("PASS min/max, GROUP BY, DISTINCT, hash and merge joins")


def check_catalog(db):
    classes = dict(db.execute("""
        SELECT c.opcname,amvalidate(c.oid) FROM pg_opclass c
        WHERE opcintype IN ('tonhash'::regtype,'tonaddr'::regtype,'tonbytes'::regtype)
    """))
    assert len(classes) == 6 and all(classes.values()), classes
    for typ in ("tonhash", "tonaddr", "tonbytes"):
        assert scalar(db, """
            SELECT array_agg(p.amprocnum ORDER BY p.amprocnum)
            FROM pg_opclass c JOIN pg_am a ON a.oid=c.opcmethod
            JOIN pg_amproc p ON p.amprocfamily=c.opcfamily
            WHERE c.opcintype=%s::regtype AND a.amname='btree'
        """, (typ,)) == [1, 2, 4], typ
        assert scalar(db, """
            SELECT count(*)=6 AND bool_and(c.oprcom=o.oid AND n.oprnegate=o.oid
                       AND o.oprrest<>0 AND o.oprjoin<>0
                       AND (o.oprname<>'=' OR (o.oprcanmerge AND o.oprcanhash)))
            FROM pg_operator o JOIN pg_operator c ON c.oid=o.oprcom JOIN pg_operator n ON n.oid=o.oprnegate
            WHERE o.oprleft=%s::regtype AND o.oprright=o.oprleft
        """, (typ,)), typ
    unsafe = scalar(db, """
        SELECT count(*) FROM pg_proc p JOIN pg_depend d ON d.objid=p.oid AND d.classid='pg_proc'::regclass
        JOIN pg_extension e ON e.oid=d.refobjid AND d.refclassid='pg_extension'::regclass
        WHERE e.extname='pgton' AND d.deptype='e' AND p.proparallel<>'s'
    """)
    assert unsafe == 0
    with db.transaction():
        db.execute("SET LOCAL min_parallel_table_scan_size=0")
        db.execute("SET LOCAL parallel_setup_cost=0")
        db.execute("SET LOCAL parallel_tuple_cost=0")
        db.execute("SET LOCAL enable_indexscan=off")
        db.execute("SET LOCAL enable_bitmapscan=off")
        query = "SELECT min(a),max(a),min(h),max(h) FROM probe WHERE a>'addr_none'"
        assert "Gather" in plan(db, query) and "Partial Aggregate" in plan(db, query)
        assert db.execute(query).fetchone() == db.execute(
            "SELECT min(a),max(a),min(h),max(h) FROM samples WHERE id>1").fetchone()
    print("PASS six operator classes, planner metadata and parallel aggregation")


def check_errors(db):
    invalid = {
        "tonaddr": ["!", "0:" + "X" * 64, "ext$1:F", "var$0:8:ZZ"],
        "tonbytes": ["!", "AQ==Ag==", "AR==", "AA=A", "A===", "    ", "AABB    CCDD"],
        "tonhash": ["!", "A" * 42 + "B=", "Z" * 64],
    }
    for typ, values in invalid.items():
        for value in values:
            assert not scalar(db, "SELECT pg_input_is_valid(%s,%s)", (value, typ))
            assert scalar(db, "SELECT sql_error_code FROM pg_input_error_info(%s,%s)", (value, typ)) == "22P02"
            expect_error(lambda: db.execute(f"SELECT %s::{typ}", (value,)), {"22P02"})
    print("PASS invalid input, SQLSTATE and soft errors")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("socket", type=Path)
    parser.add_argument("image")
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
        assert version == "1.0"
        check_io(db)
        check_inputs(db)
        check_storage(db)
        check_sort_support(db)
        check_queries(db)
        check_catalog(db)
        check_errors(db)
        if args.benchmark:
            from benchmark import benchmark
            db.execute("RESET ALL")
            benchmark(db, args.benchmark, args.image, version, args.output)


if __name__ == "__main__":
    main()
