# PostgreSQL integration tests

Run from a configured Release build on Linux. Install the PostgreSQL client headers,
Python 3.9+ and the server tools (`pg_config`, `initdb`, `pg_ctl`, `psql`) before
configuring CMake. Install [pgton 1.0](../../pgton/README.md) for that server.
Run as a regular user.

```bash
pg=ton-index-worker/ton-index-postgres
cmake --build build -j4 --target ton-index-postgres ton-index-postgres-migrate test-gramstat-postgres test-pgton \
    classifier-failure-test test-pg-connection-actor test-archive-history test-state-writer test-live-state test-reclassify
ctest --test-dir "build/$pg" --output-on-failure
```

The archive test drops the response to the shared history and MCH COMMIT.
It checks transaction IDs for blocks, actions and account links, empty blocks,
capped traces with and without a summary, whole-trace fallback, and rollback
when classification is missing, incomplete or rejected. Forced archive replay
with MCH replaces obsolete actions and account links, clears empty blocks,
and preserves prior diagnostics across a lost COMMIT reply. Binary COPY
fixtures cover pgton arrays, duplicate addresses, non-byte-aligned addresses,
78-digit amounts, nullable fields, byte-exact payloads and a rejected link
after its action was inserted.
Metrics-only and mixed batches face both a deferred COMMIT failure and
a dropped successful reply. The test verifies account deltas, deployments,
transaction IDs, unchanged actions and rejection of a conflicting MC root.
The test also covers SQLSTATE 40001 and 40003 during COPY,
out-of-order validator snapshots, PQ commitments, sparse events, COPY
escaping and integer bounds. For a replay of historical blocks against a
v1.3 reference, see [cold archive checks](../../../tests/pg-archive/README.md).

The `reclassify_postgres` test covers trace selection, whole-block repair,
empty participant sets, duplicate action IDs, idempotent retries, rollback,
the live frontier, partition rotation and
routing expired blocks from a hot queue to cold.

The live test checks startup roles, explicit archive initialization, leader
fencing, per-block versus global body deduplication, and progress after
out-of-order commits. Two workers exercise idle lease expiry, a 32-second
action insert exceeding both the lease and the default request timeout,
takeover with the next block, and fencing
of the returning worker. A separate test kills a writer during a stalled
progress update and reconciles without new blocks.
It also exercises concurrent updates, transient errors and the window limit.

The `leader_handoff` test runs the production insert manager in standalone,
hot with state, cold with state and history-only cold. A worker with no
new block leaves the lease and any existing state generation untouched.
A second worker renews the lease during a 23-second write, then goes idle.
A successor takes over after natural expiry while both earlier processes
are still alive. Neither can write again from its old frontier. A separate
case holds up state recovery with no new history to write.

The `live_state` test uses the production insert manager. It holds back one
MC block until all 12 history connections have timed out and retried, then
checks heartbeat and commit order. It exercises both recovery directions,
loss of progress, a stale writer generation, quick starts, published and
interrupted scans, and the eight-table transfer to hot. The rotation case
uses five-block partitions, fails one split publication and holds a lock
on a message body partition. It checks the published split from another
connection, automatic retry, startup with a backlog, retention of DNS auction
events in hot, and preservation of cold and standalone data. See the
[live worker checks](../../../tests/pg-state/README.md#live-worker) for a run
against a node.

The tests start private PostgreSQL instances on Unix sockets. The schema test
checks migration and repeated startup for all four roles. It rejects 1.3,
legacy domains, incomplete extension membership and incompatible versions,
then exercises the production partition manager.
To repeat the partition tests on an external server, use **new, empty scratch databases**
for hot and cold. The test inserts fixtures and drops old hot partitions.

```bash
# Supply PGHOST, PGUSER and credentials through libpq.
for target in hot:5000 cold:5010; do
    export PGPORT=${target#*:} PGDATABASE=partition_test
    createdb "$PGDATABASE"
    "build/$pg/ton-index-postgres-migrate" --role "${target%:*}"
    "build/$pg/test-gramstat-postgres" "port=$PGPORT" partitions
done
```

## State writer

The `state_writer` test exercises the isolated actor on both `state` and
`standalone`. It sends out-of-order blocks, repeats them, leaves a gap in a
full buffer and sends more blocks during a write. It compares final rows
across batch schedules, including deletions, interface changes, marketplace
links, DNS authors and empty blocks. A lazy tree with a shared subtree checks
that parallel prefetch preserves the exact BOC bytes in PostgreSQL. The test
fills a 256-block range and checks that a one-block tail commits immediately.
It checks that the same staging tables survive successive commits, that
a retry of the first transaction recreates them after rollback, and that
an idle disconnect creates a fresh set on the next connection.
It also checks the data depth limit, a failed cell read, rollback, retry, an
epoch change during COPY and a lost COMMIT reply. History stays empty.

To repeat the database scenarios on an external server, provide libpq credentials and a
fresh prefix. This command creates `demo_state` and `demo_standalone`.
The dropped reply and idle disconnect tests run only on the private CTest cluster.

```bash
PGPORT=5020 python3 ton-index-worker/ton-index-postgres/test/state_writer.py demo
```

See the [node-backed comparison](../../../tests/pg-state/README.md#isolated-state-writer)
for a replay against an independent snapshot.

## Connection actor

Create `pg::PgConnectionActor` with `ActorOptions().with_poll()`. The actor
handles one request at a time. Use `Kind::Begin` and pass the returned
`Reply::transaction` to every subsequent request on that actor, including
`Kind::Commit` or `Kind::Rollback`. Between requests the lease expires after
60 seconds by default (the constructor's third argument). Expiry closes the
connection, rolls back the transaction and invalidates its token. The request
deadline defaults to 30 seconds. `HistoryWriter` and `StateWriter` disable it for
the SQL and COPY commands in a prepared batch, including action writes.
Explicit reclassification tasks retain a 30-second budget for their SQL.
Use `Kind::Query` for single SQL statements with nullable text
parameters and `Kind::Copy` for prepared COPY FROM STDIN chunks. The caller
retains the chunks and decides when to retry. Use an explicit transaction for
indexer writes. Check durable progress before replaying `pg::CommitUnknown`
(explicit COMMIT) or `pg::OutcomeUnknown` (statement outcome unknown).
Server SQLSTATE `40003` maps to `CommitUnknown` during COMMIT and to
`OutcomeUnknown` for other requests, including statements inside a transaction. Any SQL
statement, including a SELECT calling a function, can have side effects. A
client deadline can expire while the server is still executing. A definite
server rejection returns `pg::SqlError`. The actor discards asynchronous
notifications and never automatically resends a request.

A connect timeout reports `pg::Timeout` before any SQL is sent. While a
timed-out libpq connection step is still running, new requests return
`pg::Busy`. After that step finishes the next request can reconnect.

To test an existing **scratch database** use a local endpoint and credentials
in the environment. The test terminates its own backend. A private Unix socket
proxy drops the successful COMMIT response before delivery, then the test reads
the committed row over a fresh connection.

```bash
export PGHOST=127.0.0.1 PGPORT=5000 PGUSER=postgres PGDATABASE=actor_test
createdb "$PGDATABASE"
python3 "$pg/test/pg_connection_actor.py" "build/$pg/test-pg-connection-actor" --scratch-db
```

## Optional Patroni switchover

This changes the hot primary for the entire development stack. Use only on the
isolated test deployment with both replicas streaming. Run the actor against
the scratch database through HAProxy in one terminal.

```bash
PGAPPNAME=actor_switch "build/$pg/test-pg-connection-actor" switchover
```

After `SWITCH_READY`, verify that the test's sleep query is active. In another
terminal, use the same connection environment, inspect the cluster and perform
a planned switchover to a streaming candidate.

```bash
psql -XAtc "SELECT state,query FROM pg_stat_activity WHERE application_name='actor_switch'"
test_patroni_ctl() { docker compose -f docker-compose-patroni.yml exec -T patroni1 patronictl -c /tmp/patroni.yml "$@"; }
test_patroni_ctl list pg19-dev
test_patroni_ctl switchover pg19-dev --leader "$leader" --candidate "$candidate" --force
test_patroni_ctl list pg19-dev
```

The in-flight query must fail. The actor must reconnect to a different, writable
primary and exit successfully. Verify both replicas return to streaming.
