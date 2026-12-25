# Archive and live history indexing

Initialize an empty cold database with the v1.4 migrator. For standalone,
omit `--role cold`. A bounded import writes history and optional classification
only, even in a database with state tables. Use libpq environment
variables for connection settings and credentials. Give each worker a separate
writable working directory and a read-only view of the node database.

```bash
pg=build/ton-index-worker/ton-index-postgres/ton-index-postgres
"$pg-migrate" --pg "dbname=$PGDATABASE" --role cold
"$pg" --pg "dbname=$PGDATABASE" --db "$TON_DB" --working-dir "$WORK" \
  --from "$A" --to "$B" --no-leader
```

The interval is inclusive. The worker prepares partitions covering this
interval before scheduling inserts. Use the same `--pg-partition-size-mc-seqnos`
for all workers. Live partition management, retention and progress advancement
are disabled. The bounded writer uses COPY for history only.
Add `--enable-classifier` to compute actions during import.

Parallel workers must use disjoint ranges. Preserve the trace prewarm window
at each boundary. Restart with the original arguments to fill missing blocks.
A forced reindex uses staged upserts for raw history. Without MCH it leaves
actions and account links intact. For optional metrics, pass `--gramstat`
to the migrator and the worker. You can run the migrator with this flag on
an existing history database. Use it again when building deferred indexes.
With `--gramstat`, ordinary resume fills missing account deltas and deployments
without rewriting existing history.

## Classify or replace an explicit range

With `--enable-classifier`, each new block commits together with all actions
and account links. A block can have no actions. The worker stops on incomplete
input or an unrecoverable write error. A valid whole-trace `unknown` is a
complete result. The live frontier covers history and its actions together.

Operators choose the flag independently on each invocation. Use it consistently
on all writers if you need actions throughout the archive. Neither the flag nor
per-block coverage is tracked in PostgreSQL. Ordinary resume skips imported
blocks, including committed blocks beyond a gap on live restart.
With `--force --enable-classifier`, replay replaces the full set of
actions and account links for each processed block, including empty results.

To classify a known range imported without the flag, or to update existing
actions, verify history is present and enqueue its inclusive bounds. Use the
same node archive and a separate working directory. The example targets an
offline archive before frontier initialization.

```bash
"$pg" --pg "dbname=$PGDATABASE" --mch-repair-range "$A" "$B"
"$pg" --pg "dbname=$PGDATABASE" --db "$TON_DB" --working-dir "$WORK" \
  --mch-task-mode --mch-task-once --no-leader
psql -X -c 'SELECT mc_seqno, trace_id, trace_sort_seqno, claimed_at, start_after FROM _classifier_tasks ORDER BY id LIMIT 20'
```

Use `--mch-repair-range` for whole blocks, including traces that started
before A. `--mch-enqueue-range` selects only traces fully inside the range.
See the [task options](../../docs/runbooks/procedures/action-classifier.md).
The worker replaces results in batches. A failed write preserves the previous
results. The worker can exit with deferred tasks.

## Start a live history worker

This example runs a cold history worker without `--state-pg`. For standalone,
cold with state, and hot with state, see the [live startup procedure](../../docs/runbooks/procedures/live-indexing.md).
Partition management is independent of state selection.

Stop archive writers before initializing the archive frontier. For the
full archive use `A=1` and set `B` to the last imported block. The script
checks continuity of masterchain blocks throughout the interval, then inserts
the progress row once.
For an empty cold database, skip the script and set `--from` to the first
block to index. Missing progress on populated history stops startup.

```bash
psql -X -v first="$A" -v last="$B" \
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
Build the worker, migrator and v1.4 worker image (`docker compose build index-worker`).
Set `IMAGE` if the local tag differs. Restore the v1.3 dump into a separate database.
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
tests/pg-archive/run.sh cold_metrics gramstat
ROLE=standalone tests/pg-archive/run.sh standalone_mch mch
PGPORT=5000 tests/pg-archive/run.sh hot_repair hot-tasks
export LIVE_CONTROL_DB=cold_mch
tests/pg-archive/run.sh cold_live live
tests/pg-archive/run.sh cold_live_mch live-mch
```

The hot task case seeds blocks and traces from `COLD_CONTROL_DB` on
`COLD_PORT` (default 5010) and compares reclassification with v1.3.
The live cases import the first half, initialize progress and commit two
more blocks beyond a one-block gap. They follow the node from that gap
with a stale `--from`. Triggers reject any attempt to rewrite the two
blocks or delete actions or account links. The cases stop their
own test container once the verified frontier reaches B. The resulting
database can include additional blocks beyond B. With `LIVE_CONTROL_DB`
set to an uninterrupted v1.4 import, these cases compare the shared range,
including transactions, traces, and actions when enabled.

The Gramstat case backfills two old blocks, mixes missing metrics with
new blocks and retries the full range. Triggers guard history, actions,
account links and previously committed deltas.

The single run also exercises `--force`. The resume test commits eight MC
blocks, blocks the next transaction inside COPY, kills its own container
and verifies rollback before restarting. The parallel run splits the
interval into two adjacent ranges. The comparison checks row multiplicity,
all common columns, exact BOCs, both sides of transaction state where v1.3
has the hash, paired missing intermediate states, and empty default partitions.
`COLD_CONTROL_DB` also checks the new transaction fields across v1.4 runs.
The canonical empty cell is the sole expected omission from message contents.

The MCH test compares the 30 shared action columns with v1.3, including
binary payloads and unknowns. It also checks that `actions.accounts` is sorted
and unique, then compares the expanded arrays with `action_accounts` in both
directions using the full action key, type, LT, timestamps and initiator flag.
The full archive checks each trace's root account against the transaction
whose hash is the trace ID. The hot repair case has no transactions and
checks the flag against the root account stored with the trace.
It replays an explicit range and an individual
trace, rejects a replacement to verify rollback and deferral, forces capped
unknowns, and checks the monitoring queries. The mixed test runs two workers,
enabling MCH only on the lower half, then backfills the upper half via tasks.

For deterministic validator and PQ fixtures and transaction faults, run
[the PostgreSQL integration tests](../../ton-index-worker/ton-index-postgres/test/README.md).
