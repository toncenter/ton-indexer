# Archive and live history indexing

Initialize an empty cold database with the v1.4 migrator. For standalone,
omit `--role cold`. A bounded import writes history and optional classification
only, even in a database with state tables. Use libpq environment
variables for connection settings and credentials. Give each worker a separate
writable working directory and a read-only view of the node database.

```bash
pg=build/ton-index-worker/ton-index-postgres/ton-index-postgres
"$pg-migrate" --pg "dbname=$PGDATABASE" --role cold --custom-types
"$pg" --pg "dbname=$PGDATABASE" --db "$TON_DB" --working-dir "$WORK" \
  --from "$A" --to "$B" --no-leader
```

The interval is inclusive. The worker prepares partitions covering this
interval before scheduling inserts. Use the same `--pg-partition-size-mc-seqnos`
for all workers. Live partition management, retention and progress advancement
are disabled. The bounded writer uses COPY and requires no Kvrocks connection.
Add `--enable-classifier` to compute actions during import.

Parallel workers must use disjoint ranges. Preserve the trace prewarm window
at each boundary. Restart with the original arguments to fill missing blocks.
A forced reindex uses staged upserts. It does not remove obsolete rows.

## Recover missing classifications

Classification commits separately after history. A completed block has a
`_blocks_classified` row even when there are no actions. Verify that the
entire history interval is present before running tasks. For each contiguous
gap in classification, enqueue the inclusive bounds and process the queue
using the same node archive.

```bash
"$pg" --pg "dbname=$PGDATABASE" --mch-enqueue-range "$FIRST_GAP" "$LAST_GAP"
"$pg" --pg "dbname=$PGDATABASE" --db "$TON_DB" --working-dir "$WORK" \
  --mch-task-mode --mch-task-once --no-leader
```

Ordinary resume skips imported blocks. A task worker can also exit with
deferred tasks. Always recheck the interval for missing markers and unresolved
writes. The following psql query takes `-v a="$A" -v b="$B"`.

```sql
SELECT k, i.reason
FROM generate_series(:a, :b) AS s(k)
LEFT JOIN _blocks_classified b ON b.mc_seqno = k
LEFT JOIN _classifier_block_issues i ON i.mc_seqno = k
WHERE b.mc_seqno IS NULL OR i.mc_seqno IS NOT NULL
ORDER BY k;
```

## Start a live history worker

At stage 4.2, live indexing supports a cold database without `--state-pg`.
A standalone database selects local state. A cold or hot database with
`--state-pg` selects a separate state database. These configurations fail
before writing until StateWriter is integrated. Hot requires a state DSN.
Partition management is independent of state selection.

Stop archive writers before initializing the archive frontier. For the
full archive use `A=1` and set `B` to the last imported block. Use `mch=true`
when actions are required. The script checks the entire interval, including
classification markers and unresolved issues, then inserts the progress row once.
For an empty cold database, skip the script and set `--from` to the first
block to index. Missing progress on populated history stops startup.

```bash
psql -X -v first="$A" -v last="$B" -v mch=true \
  -f ton-index-worker/ton-index-postgres/init-archive-progress.sql
"$pg" --pg "dbname=$PGDATABASE" --db "$TON_DB" --working-dir "$WORK" \
  --from "$((B+1))" --pg-manage-partitions --pg-partition-retention-mc-seqnos 0 \
  --enable-classifier
```

Use the same partition size as during import. On restart the worker acquires
leadership and advances the stored frontier through all contiguous commits
before resuming. Neither `--from` nor a higher isolated block overrides a gap.
A standby waits for the previous lease to expire. Keep its work directory separate.

## Compare with v1.3

Use the same Linux host requirements as [reference capture](../pg-reference/README.md).
Build the worker and migrator. Restore the v1.3 dump into a separate database.
The example uses the mainnet reference interval. For testnet set `TESTNET=1`.
Supply the password via `PGPASSWORD`. Each run requires a **new** scratch
database name and retains that database and the logs in `OUT` for inspection.

```bash
export TON_DB=/var/ton-work/db OUT="$PWD/build/archive-tests"
export PGHOST=127.0.0.1 PGUSER=postgres PGPORT=5010
export REFERENCE_PORT=5000 REFERENCE_DB=reference_restored
export A=111856200 B=111856263
tests/pg-archive/run.sh cold_single single
export COLD_CONTROL_DB=cold_single
tests/pg-archive/run.sh cold_resume resume
tests/pg-archive/run.sh cold_parallel parallel
tests/pg-archive/run.sh cold_mch mch
tests/pg-archive/run.sh cold_mixed mixed
ROLE=standalone tests/pg-archive/run.sh standalone_mch mch
PGPORT=5000 tests/pg-archive/run.sh hot_repair hot-tasks
export LIVE_CONTROL_DB=cold_mch
tests/pg-archive/run.sh cold_live live
tests/pg-archive/run.sh cold_live_mch live-mch
```

The hot task case seeds blocks and traces from `COLD_CONTROL_DB` on
`COLD_PORT` (default 5010) and compares reclassification with v1.3.
The live cases import the first half as an archive and follow the node
from the next block, deliberately passing a stale `--from`. They stop their
own test container once the verified frontier reaches B. The resulting
database can include additional blocks beyond B. With `LIVE_CONTROL_DB`
set to an uninterrupted v1.4 import, these cases compare the shared range,
including transactions, traces, and actions when enabled.

The single run also exercises `--force`. The resume test commits eight MC
blocks, blocks the next transaction inside COPY, kills its own container
and verifies rollback before restarting. The parallel run splits the
interval into two adjacent ranges. The comparison checks row multiplicity,
all common columns, exact BOCs, both sides of transaction state where v1.3
has the hash, paired missing intermediate states, and empty default partitions.
`COLD_CONTROL_DB` also checks the new transaction fields across v1.4 runs.
The canonical empty cell is the sole expected omission from message contents.

The MCH test compares all 30 action columns, including binary payloads,
unknowns, account links and block markers. It replays a gap and an individual
trace, rejects a replacement to verify rollback and deferral, forces capped
unknowns, and checks the monitoring queries. The mixed test runs two workers,
enabling MCH only on the lower half, then backfills the upper half via tasks.

For deterministic validator and PQ fixtures and transaction faults, run
[the PostgreSQL integration tests](../../ton-index-worker/ton-index-postgres/test/README.md).
