# pgton contract and baseline

See the [type contract](../../ton-index-worker/pgton/README.md). Run from the repository
root on Linux with Docker BuildKit, Python 3.10+ and psycopg 3.2+. No TON node,
external PostgreSQL server or submodule checkout is needed for the isolated runs.

```bash
python3 -m pip install 'psycopg[binary]>=3.2,<4'
tests/pgton/run.sh
tests/pgton/run.sh --strict
```

The script uses the repository's PostgreSQL 18 Docker stages. It installs pgton
in a disposable builder to run `pg_regress basic`, then tests the production image
using a private Unix socket with networking disabled. The database and container
are removed on exit. Use a local Docker daemon with access to the temporary directory.

Any unexpected failure stops the test. For the current 0.1 release, `GAP` lines
report known deviations from the target contract. The strict run must fail until
all of them are fixed. Every subsequent extension version automatically uses
strict behavior. Remove each allowance as its fix lands. The CI job runs the
contract suite on changes to the extension, Dockerfile, CMake helpers or tests.

The independent COPY fixtures cover network byte order, exact text and binary
output, 0..511-bit external and variable addresses, extended workchains, hash
aliases, empty values, NULL and a 1 MiB value. Tests compare raw byte order
with sorted rows, index scans with sequential scans, and check hashes, typed
parameters, joins and planner metadata. A mixed array parameter must either
work or be rejected by the SQL type checker. An internal index error is a gap.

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
The JSON contains settings, raw measurements, medians, image ID and contract gaps.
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
