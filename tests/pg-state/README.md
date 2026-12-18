# PostgreSQL snapshot checks

Run from a configured Linux checkout. The scanner, migrator and scanner
fixture use the same Release build.

```bash
cmake --build build -j8 --target test-scanner-snapshot
ctest --test-dir build/ton-index-worker/ton-smc-scanner --output-on-failure
```

The test uses a temporary PostgreSQL cluster. It checks the state and
standalone schemas, rejects hot and cold, puts an NFT and its sale or auction
in separate transactions in each arrival order, and drops a COMMIT reply.
It checks rollback, whitelist replacement and rejection of older values.

## Compare with the 1.3 scanner

Use a [reference capture](../pg-reference/README.md) with the original
`accounts` file and both `state<height>.jsonl` files. The node must still
hold both shard states. Provide PostgreSQL credentials via the environment
including `PGPASSWORD`. The default worker image is the same as in the
[archive tests](../pg-archive/README.md). Run with fresh scratch database
names on PostgreSQL with pgton installed.

```bash
export TON_DB=/var/ton-work/db
export OUT="$PWD/build/validation14/stage51"
export REFERENCE="$PWD/build/validation14/references/reference_one"
export A=111856200 B=111856263
PGPORT=5020 tests/pg-state/scan.sh scanner_state state
PGPORT=5010 tests/pg-state/scan.sh scanner_alone standalone
```

The script mounts TON DB read-only. It reconstructs the old account shape
by joining `account_codes`, compares all fields including serialized cells,
repeats the newer snapshot, then submits the older one. It checks stable
account IDs and verifies that the scanner leaves the progress tables empty.
The reference sample should include contracts with detectable methods and
retain the same accounts at the second height. The script keeps logs and
the two scratch databases available for inspection.

## Cross-check the archived interfaces

Use a separate fresh scratch database. The v1.3 reference database must
contain the archive through B, with account states and methods enabled.

```bash
export REFERENCE_DB=reference_restored REFERENCE_PORT=5000
PGPORT=5020 tests/pg-state/scan.sh scanner_extended state --archive
```

This scans the archive's account list at B and compares the reconstructed
accounts, methods and token, marketplace and DNS tables. The archive retains
deleted accounts and timestamps the last change. The scanner sees existing
accounts at the shard snapshot time. The direct scanner comparison above
checks timestamps as well.

## Check the snapshot dependencies

From the repository root, build the 1.4 migrator and the two Go tools.
Use a new database prefix on a scratch PostgreSQL server with pgton.
The test uses the usual libpq environment variables and creates four
databases with this prefix. It leaves them available for inspection.

```bash
export OUT="$PWD/build/validation14/stage52"
mkdir -p "$OUT"
(cd ton-index-go && go build -o "$OUT/" ./cmd/dns-wallet-writers ./cmd/import-address-metadata)
PGPORT=5020 python3 tests/pg-state/dependencies.py deps_test --kvrocks
```

The test runs DNS recovery against cold and state with pgton and standalone
with plain domains. It covers missing history, wrong heights, missing bodies,
a newer destination row, dry runs, retries, metadata rollback across batches,
CSV validation and unchanged progress. Set `MIGRATE` to override the migrator
path. The optional `--kvrocks` test requires Docker and `redis-cli`. It starts
a temporary Kvrocks 2.14 instance on a random loopback port and stops it
after importing 1,001 test records.

## Full scan and publication

The scanner test builds a masterchain dictionary and two basechain shard
dictionaries. It runs the production scanner actors over every prefix. The test compares the resulting rows
with an uninterrupted scan after a parse error and a rejected account write.
It covers empty ranges and the all-ones address, then verifies that only
a complete snapshot can publish its height and initial writer epoch.

```bash
cmake --build build --target test-scanner-snapshot -j3
ctest --test-dir build/ton-index-worker/ton-smc-scanner --output-on-failure
```

CTest uses plain domains and 32 ranges on a private PostgreSQL server.
The pgton run covers all 65,552 ranges at the production prefix width and
checks the archive block hash and DNS recovery. Use a new prefix on a
scratch server. The script keeps both fresh databases for inspection.

```bash
export OUT="$PWD/build/validation14/stage53"
mkdir -p "$OUT"
(cd ton-index-go && go build -o "$OUT/" ./cmd/dns-wallet-writers)
PGPORT=5020 PREFIX=full_test python3 ton-index-worker/ton-smc-scanner/test/full_scan.py
```

For a node-backed check, follow the [snapshot procedure](../../docs/runbooks/procedures/shard-state-bootstrap.md).
Interrupt a full run after several ranges commit and check that publication
fails. Restart at the same height and verify that each shard resumes from
its own committed ranges. A targeted scan of the committed addresses in
another database can cross-check those rows independently. Only a full
run with both scanner flags can initialize the watermark.

## Isolated state writer

Use a node with both snapshots and the blocks between them, an archive with
complete transaction history for that range, and a scratch pgton server.
Supply libpq credentials as for the scanner tests above. Choose a new database
prefix and a range of 1 to 64 MC blocks. The example replays 63 blocks.

```bash
cmake --build build -j3 --target test-state-writer ton-smc-scanner
export TON_DB=/var/ton-work/db OUT="$PWD/build/validation14/stage6"
export A=111856200 B=111856263 ARCHIVE_DB=archive ARCHIVE_PORT=5010
PGPORT=5020 tests/pg-state/writer.sh replay
```

The script selects addresses with transactions in `(A, B]` and scans them at
both heights. It clones `replay_initial` for each run and seeds a test-only
watermark at A in each clone. A targeted scan cannot publish a full snapshot.
The writer reads the node database through a read-only mount, parses the
blocks, detects interfaces and events, then accepts blocks in reverse order
within each batch. The script leaves all five databases for inspection.

Compare `replay_single`, `replay_batch` and `replay_random` by natural key,
including heights and payloads. Check the final watermark, commit boundaries
and the last transaction height of each surviving account and interface
against the archive. Compare the result to `replay_final` without generated
IDs, row heights or account timestamps, which have different snapshot
semantics. Code and method dictionaries may retain additional entries.
The [synthetic cases](../../ton-index-worker/ton-index-postgres/test/README.md#state-writer)
cover historical DNS authors, which cannot be reconstructed from a snapshot.

## Live worker

Build `ton-index-postgres` and `ton-index-postgres-migrate`. Use the Linux
[archive test environment](../pg-archive/README.md) with Docker, pgton,
`PGPASSWORD`, a writable absolute `OUT` path and a readable node at `TON_DB`.
Choose a fresh prefix and an inclusive MC interval already loaded into
`LIVE_CONTROL_DB` by a continuous v1.4 archive run with MCH.

```bash
export LIVE_CONTROL_DB=archive_mch LIVE_CONTROL_PORT=5010
export A=111856200 B=111856263
for role in standalone split cold hot; do
    tests/pg-state/live.sh demo "$role" || exit 1
done
```

The script creates `demo_<role>` in hot (5000) or cold (5010). Split and
hot also create `demo_<role>_state` on 5020. Each worker reads the node
through a read-only mount. After the live frontier reaches B the script
stops its own container and compares blocks, transactions, messages, traces,
actions and account links in [A, B]. A live run can commit beyond B.

Split also creates `demo_split_restored` on both 5010 and 5020. It restarts
once with an older state and once with an older history, passing a different
`--from`. Triggers reject writes to previously committed data. Use these
databases only for testing.
