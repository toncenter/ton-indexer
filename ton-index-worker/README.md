# TON Indexer worker

`ton-index-postgres` reads a local TON node database and writes history and
current state to PostgreSQL. See the [build and systemd guide](../docs/runbooks/standard-deployment.md)
for dependencies and service setup. Use the top-level build directory.

```bash
cmake --build build --target ton-index-postgres ton-index-postgres-migrate ton-smc-scanner
```

## Standalone live indexing

Use the installed binaries, an empty PostgreSQL database, a DSN in `PG` and
libpq credentials in `PGPASSFILE`. Set `N` to the first available masterchain
block you want to index. Use a separate writable `WORK` directory per process.

```bash
ulimit -n 1000000
ton-index-postgres-migrate --pg "$PG" --role standalone
ton-index-postgres --pg "$PG" --db "$TON_DB" --working-dir "$WORK" \
  --from "$N" --enable-classifier --pg-manage-partitions \
  --pg-partition-retention-mc-seqnos 0
```

Install [pgton 1.0](pgton/README.md) on each PostgreSQL server before migration.
The migrator creates the extension on a fresh database if needed.
 A quick start only tracks accounts touched since `N`.
To start with all accounts, [prepare a snapshot](../docs/runbooks/procedures/shard-state-bootstrap.md)
before starting the worker. A [bounded archive import](../docs/runbooks/procedures/full-history.md)
writes history only.

## Recovery and separate databases

Each history database elects its own live writer. The baseline for recovery
is the continuous finalized height `F`. A worker that also writes state uses
`min(F, W) + 1` as its next block, where `W` is the state watermark. Keep
the node's block and state history for the whole recovery window.

See the [four layouts](../docs/deployment.md), [live commands](../docs/runbooks/procedures/live-indexing.md)
and [failover procedure](../docs/runbooks/high-availability.md).
