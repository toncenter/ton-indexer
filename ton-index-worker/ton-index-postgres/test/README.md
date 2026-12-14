# PostgreSQL integration tests

Run from a configured Release build on Linux. Install the PostgreSQL client headers,
Python 3.9+ and the server tools (`pg_config`, `initdb`, `pg_ctl`, `psql`) before
configuring CMake. Run as a regular user.

```bash
pg=ton-index-worker/ton-index-postgres
cmake --build build -j4 --target ton-index-postgres-migrate test-gramstat-postgres \
    classifier-failure-test test-pg-connection-actor
ctest --test-dir "build/$pg" --output-on-failure
```

The tests start private PostgreSQL instances on Unix sockets. The schema test
uses text domains to exercise the migrator without installing pgton. It tests
all three schemas, rejects 1.3, and exercises the production partition manager.
To repeat the partition tests with pgton, use **new, empty scratch databases**
for hot and cold. The test inserts fixtures and drops old hot partitions.

```bash
# Supply PGHOST, PGUSER and credentials through libpq.
for target in hot:5000 cold:5010; do
    export PGPORT=${target#*:} PGDATABASE=partition_test
    createdb "$PGDATABASE"
    "build/$pg/ton-index-postgres-migrate" --role "${target%:*}" --custom-types
    "build/$pg/test-gramstat-postgres" "port=$PGPORT" partitions
done
```

## Connection actor

Create `pg::PgConnectionActor` with `ActorOptions().with_poll()`. The actor
handles one request at a time. Use `Kind::Begin` and pass the returned
`Reply::transaction` to every subsequent request on that actor, including
`Kind::Commit` or `Kind::Rollback`. Keep the lease while waiting between
operations. Use `Kind::Query` for single SQL statements with nullable text
parameters and `Kind::Copy` for prepared COPY FROM STDIN chunks. The caller
retains the chunks and decides when to retry. On `pg::CommitUnknown`, check
durable progress before replay. The actor never automatically resends a request.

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
test_patroni_ctl list pg18-dev
test_patroni_ctl switchover pg18-dev --leader "$leader" --candidate "$candidate" --force
test_patroni_ctl list pg18-dev
```

The in-flight query must fail. The actor must reconnect to a different, writable
primary and exit successfully. Verify both replicas return to streaming.
