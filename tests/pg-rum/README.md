# Action account comparisons

## Regression tests

Use [the patched extensions](../../ton-index-worker/rum/README.md) in a private
PostgreSQL 19 installation. Follow the [API test setup](../pg-api/README.md),
put PostgreSQL tools on PATH and run as a user who can create databases and
extensions. Use Python 3.10+ with psycopg 3 and requests, with assertions enabled.

```sh
tests/pg-rum/run.sh
python3 tests/pg-api/history.py
INDEX_ACTIONS_RUM=1 python3 tests/pg-api/history.py
```

The suite creates and drops its own database. It covers attached values,
role and type filters, ordering and cursor boundaries, time bounds and
concurrent updates. The crash recovery test starts a separate temporary
cluster, stops it in immediate mode and checks results after WAL replay.

## Archive benchmark

Use a **disposable cluster**. The scripts rename `public.action_accounts`,
create schemas and indexes, drop `speed_*` schemas, issue CHECKPOINT and
rewrite a partition range. Keep generated files outside the checkout.
The HTTP harness also needs Python msgpack.

The benchmark expects a fixed mainnet sample. Prepare a v1.4 cold database
`bench` without secondary indexes and a state database `localstate` with
finalized height and state watermark respectively set to 113999999. Install
rum and load [attach.sql](../../ton-index-worker/rum/attach.sql) in public
in `bench`. Use million-block partitions named `<table>_p_<lo>_<hi>`.
Load actions, action_accounts and matching traces with the following
half-open trace completion ranges.

| First MC block | Exclusive end |
| ---: | ---: |
| 19000000 | 20000000 |
| 26000000 | 27000000 |
| 39996000 | 39996400 |
| 112985000 | 113015000 |
| 113940000 | 114000000 |

The input checks expect 8,585,792 actions and 18,893,277 links. Include MC
headers for queried heights and transactions and messages for the final
1,000 blocks for hash lookups. The snapshot and generated address lists
are external inputs. Run PostgreSQL from `$PWD/db` in the scratch directory,
listening on a Unix socket there on port 55339. The scripts check the
server location before changing the database.

```sh
set -e
bench="$PWD/tests/pg-rum/bench"
export INDEX_API=/absolute/path/to/ton-index-go
cd /path/to/disposable
export PGHOST="$PWD" PGPORT=55339
for step in archive storage speed validate; do
    python3 "$bench/$step.py"
done
TIMEOUT=15000 python3 "$bench/profiles.py"
PGOPTIONS='-c plan_cache_mode=force_custom_plan' TIMEOUT=15000 python3 "$bench/extra.py"
python3 "$bench/mixed.py"
python3 "$bench/wide.py"
python3 "$bench/paired.py" reads 3
PGOPTIONS='-c plan_cache_mode=force_custom_plan' TIMEOUT=18000 RETRY=reads.csv python3 "$bench/paired.py" retry 1
python3 "$bench/rewrite.py"
TIMEOUT=10000 python3 "$bench/bitmap.py"
```

The control uses v1.4 with GIN. The `bare` write case omits GIN. The
`hotread` schema contains the two RUM indexes and time bounds. The HTTP
test runs the same API binary twice, enabling RUM only for `hotread`.
Set `INDEX_API_BASE` to compare with a separate control binary. Profiles
use PostgreSQL statistics and sampling. Keep the generated `*.args` and
`profiles.json` together to reuse the same requests.

Read the CSV files in the scratch directory. Sum `archive.csv` times and
backend WAL per variant, and `storage.csv` totals across leaf partitions.
For `writes.csv`, discard repetition zero per mode and take medians. GIN
pending list cleanup is timed separately. For `reads.csv`, group by suite,
query, alias and round, then compare median HTTP times. Check both HTTP
statuses and JSON equality. A blank comparison means a failed request.
Keep retries separate from latency measurements. The bitmap diagnostic
changes planner settings on an additional API connection only.

## Reference run

PostgreSQL 19 on a shared host with one writer, 768 MiB shared buffers,
fsync and full page writes enabled. JIT, parallel builds, parallel plans,
WAL compression and autovacuum were disabled. Archive loading used prepared
input with primary keys followed by serial index builds. The results omit
C++ preparation and other history tables.

| Measurement | action_accounts + GIN | RUM |
| --- | ---: | ---: |
| Actions, links, indexes and bounds, GiB | 15.55 | 8.68 |
| Archive load and secondary indexes, s | 216.69 | 117.82 |
| Archive WAL, GiB | 25.75 | 18.37 |
| Indexed COPY and commit, ms | 1,012 | 1,852 |
| Indexed COPY WAL, MiB | 146.64 | 206.12 |
| HTTP p95 across scenario medians, ms | 30.57 | 5.39 |

Indexed COPY appended 46,744 actions to 47,327 existing actions. The control
also wrote 104,180 links. The HTTP run compared 1,621 scenarios three times.
All 4,859 successful pairs matched. Four control timeouts matched on retry.
RUM lost more than 5 ms in 18 scenarios. Disabling bitmap scans on a test
connection improved all 18. The API leaves planner settings unchanged.
