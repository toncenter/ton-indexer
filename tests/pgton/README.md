# pgton contract and baseline

See the [type contract](../../ton-index-worker/pgton/README.md). Run from the repository
root on Linux with Docker BuildKit, Python 3.10+ and psycopg 3.2+. No TON node,
external PostgreSQL server or submodule checkout is needed for the isolated runs.

```bash
python3 -m pip install 'psycopg[binary]>=3.2,<4'
tests/pgton/run.sh
```

The script uses the repository's PostgreSQL 18 Docker stages. It installs pgton
in a disposable builder to run `pg_regress basic`, then tests the production image
using a private Unix socket with networking disabled. The database and container
are removed on exit. Use a local Docker daemon with access to the temporary directory.

All checks are mandatory for pgton 1.0. The CI job runs the
contract suite on changes to the extension, Dockerfile, CMake helpers or tests.

The independent COPY fixtures cover network byte order, exact text and binary
output, 0..511-bit external and variable addresses, extended workchains, hash
aliases, empty values, NULL and a 1 MiB value. Tests compare raw byte order
with sorted rows, index scans with sequential scans, and check hashes, typed
parameters, hash and merge joins, min/max, parallel plans and all six operator
classes. Mixed text/varchar comparisons must fail with SQLSTATE 42883 at
prepare time. Cast parameters to the native scalar or array type.

The sort tests use keys with identical prefixes and differing suffixes.
They check in-memory and disk sorts, ascending and descending order, lossless
index-only reads, size against `deduplicate_items=off`, and insertion order
for staged message bodies. A separate input has only one hash prefix.

[Shared vectors](../../ton-index-go/index/models/testdata/pgton.txt) contain the
type, input, canonical output and binary payload in hex, separated by `|`. A dash
in the output marks invalid input. The SQL and Go tests cover input validation.
The C++ `pgton_writer` test checks the canonical output and binary fields of
the worker's typed values. With the Go version from `ton-index-go/go.mod`,
`PGTON_TEST_GO=1 tests/pgton/run.sh` also tests pgx scalar and array parameters
and results against the same server. CI enables this option.

## Synthetic measurements

```bash
mkdir -p build/pgton
tests/pgton/run.sh --benchmark 1000000 --output build/pgton/baseline.json
```

Use a new filename for each run. Allow at least 3 GiB of free space for a
million rows. The generated table has one integer, a hash, a standard address
and 256 bytes of data per row. At one million rows there are 400,000 distinct
hashes and 100,000 distinct addresses. Data generation and preparation of the
two COPY files are outside the timers. Each run truncates a logged table with
no indexes, loads it from a local server file and checks row counts and three
seeded hash sums against the source. WAL covers COPY only. Timings for index
builds, scans computing hashes and comparisons, sorting, and output serialization
are independent. Indexes are dropped before the next load. Neither network
transfer nor worker-side row preparation contributes to these measurements.

One warmup per format is followed by four measured pairs with alternating order.
The JSON contains settings, raw measurements, medians and image ID.
Compare the same PostgreSQL version and settings on the same host. Use a fixed
block replay for end-to-end performance, see the [live scenario](../pg-state/README.md#live-latency-on-a-fixed-mc-range).

## Read-only reference

Only this separate command connects to a supplied database using libpq
environment variables. It requires the stage 10.1 standalone reference from MC
111856200 through 111876199 inclusive and verifies the ordered MC root digest
and row counts in a read-only repeatable-read transaction.

```bash
PGDATABASE=i101c_solo_standalone PGPORT=5010 \
  python3 tests/pgton/benchmark.py --mainnet build/pgton/mainnet.json
```

PostgreSQL 18 `EXPLAIN (ANALYZE, SERIALIZE ...)` measures server output
conversion for message bodies with hashes and for account addresses with
code and data hashes. It excludes network transfer and client decoding.

## Compare storage on mainnet rows

Use an unused directory on the same Linux machine. Obtain the old server image
before changing the extension. The export uses libpq settings and one read-only
snapshot of the reference above. The two replays use private Docker instances.
Only replay a trusted export, as it contains schema and index definitions.

```bash
out="$PWD/build/pgton"
mkdir -p "$out"
PGDATABASE=i101c_solo_standalone PGPORT=5010 \
  python3 tests/pgton/storage.py "$out/sample"
tests/pgton/replay.sh "$OLD_IMAGE" "$out/sample" "$out/before"
tests/pgton/replay.sh "$(docker build -q --target postgres-pgton .)" "$out/sample" "$out/after"
```

Both versions load the same binary COPY files into fresh heaps. Transactions
and messages use one heap each, without partition overhead. Re-export in primary
key order must match each file's SHA-256. The report includes table sizes with
TOAST, separate index sizes, average row widths and server serialization timings.
The TOAST comparison uses BOCs of at least 2 KiB, four measured passes after
warmup, shared buffer accesses (hits plus reads), and backend CPU time from
Linux `/proc/self/schedstat`. This measures warm scans, not physical disk latency.

`indexes.json` records the sizes of the actual indexes and repeated builds
of five additional single-column B-trees. The probes on account and body
primary keys use non-unique indexes over distinct values as controls. Probes
are dropped before query timings. Index scans, hash aggregation, hash joins
and nested loops are disabled for the query measurements to isolate the sort
paths for DISTINCT, GROUP BY and merge join. Version 0.1 lacks merge-join
support. The staging test shuffles the 270,698 message bodies deterministically
and times the ordered SELECT before the insert. Each timing is the median of
four runs following a warmup, with 128 MiB each for work and maintenance memory.

## Binary clients

Use a new, disposable PostgreSQL 18 database with pgton installed on the
server and the trusted snapshot exported above. Set libpq connection
parameters in the environment. The replay creates the extension and tables.

```bash
export PGDATABASE=pgton_clients
createdb "$PGDATABASE"
python3 tests/pgton/storage.py "$out/sample" --replay "$out/clients"
python3 tests/pgton/client_copy.py "$out/copy.json"
(cd ton-index-go && PGTON_MAINNET_DSN="dbname=$PGDATABASE" \
  go test -count=1 -v ./index/rowdata -run '^TestPgtonMainnet$')
```

`client_copy.py` prepares both formats before timing 64 KiB writes into
temporary tables and verifies the binary results in primary-key order.
It times the COPY step alone, excluding upserts and commit. To measure
the worker including preparation and commit use the [fixed live interval](../pg-state/README.md#live-latency-on-a-fixed-mc-range).

The Go test alternates formats after a warmup (round zero). For `bodies`
and `accounts`, 0 and 1 select text and binary results respectively. Timings
include pgx scans into the HTTP model types. Sizes count field payloads only.
