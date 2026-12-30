# PostgreSQL API

The v1.4 API checks the database roles on startup. Use these flags for each layout.

| Layout | Flags |
| --- | --- |
| Standalone | `-pg "$PG"` |
| Full history and separate state | `-pg "$COLD_PG" -pg-state "$STATE_PG"` |
| Recent history without an archive | `-pg "$HOT_PG" -pg-state "$STATE_PG"` |
| Recent history and an archive | `-pg "$COLD_PG" -pg-hot "$HOT_PG" -pg-state "$STATE_PG"` |

Only the last layout reads the published split. The role of the database serving
each query determines the key for message bodies. The API reads finalized
history up to that database's `_ton_indexer_progress.finalized_mc_seqno`.
State used for address books and metadata may already be newer.

## Standalone Compose smoke test

Build the default images with `docker compose build` after configuring the
[quick start](../../docs/runbooks/docker-compose.md). With Compose 2.24.4+
run `python3 tests/pg-api/compose.py FIRST_MC --db /var/ton-work/db` on the
node host. Add `--testnet` when appropriate. Choose a range with active
accounts and at least a few dozen available blocks. The test uses its own
project, password and volumes, exposes the API on a random loopback port,
checks SQL against the API before and after a worker restart, then removes
the test project and its volumes.

## Reading current state

The API reads current accounts, tokens, sales, DNS,
multisig, vesting, nominator pools, address books and metadata from PostgreSQL.
Use the state primary for `-pg-state` or the standalone primary for `-pg`.
The API reads a page and its state enrichment in a read-only repeatable read
transaction. For history pages it first releases the history connections,
then looks up the page's addresses together. Metadata tasks go to the writable
state database. If its regular user lacks privileges, set `-pg-master` to
a writable DSN for that same database.

Optionally pass `-pg-state-replica "$REPLICA_PG"`, including in standalone.
This can point at a load balancer. Each API process polls the primary for the
state watermark and writer epoch every 100 ms. Until the first sample, after a
failed poll or if the sample reaches 200 ms of age, reads go to the primary.
The extra interval lets an in-flight poll finish. Without a replica the API
does not poll.

The API checks the replica in the transaction that will serve the page.
The schema version and role must match, the writer epoch must equal the latest
sample and the watermark must be at least as high. If any check fails, the
API reads from the primary. A change on the primary can go unnoticed until
the next poll. A lagging history database does not limit current state.
`walletStates` checks retained key publications against the main history's
finalized height, even when hot has rotated the messages.

`-dns-self-assigned-only` restricts address book domains to those where
owner, wallet and [last writer](../../docs/runbooks/procedures/dns-self-assigned.md)
match. `dns/records` still lists all matches and adds `self_assigned`.
An unknown writer does not count as a match. This option requires the
external address cache to be disabled.

## Streaming and emulation

`ton-streaming-go` and `ton-emulate-go` use `-pg` for a single state source.
Pass either the standalone primary or the separate state primary. Both
services reject history-only databases and check schema 1.4 at startup.
Omit `-pg` to run without enrichment. Redis still carries notifications,
pending traces and emulation tasks.

```sh
build/ton-streaming-go/ton-streaming-go -redis "$STREAMING_REDIS_URL" -pg "$STATE_PG"
build/ton-emulate-go/ton-emulate-go -redis "$EMULATOR_REDIS_URL" -pg "$STATE_PG"
```

Both support `-dns-self-assigned-only` and `-pg-state-replica` with the
[checks above](#reading-current-state). A notification or emulation result
reads the requested address book and metadata in one state snapshot.
Emulation also includes metadata from detected interfaces for tokens that
only exist in the emulated trace. PostgreSQL data takes precedence.

## Run the regressions

Use a test server with PostgreSQL, pgton, Python 3, psycopg 3 and requests.
Set `PGHOST`, `PGUSER` and the usual libpq authentication options. The tests
create and drop temporary databases and start the API on loopback.
The default port is `PGPORT` or 5432. To use separate clusters, set
`STANDALONE_PORT`, `HOT_PORT`, `COLD_PORT` and `STATE_PORT`.

From a [configured build](../../docs/runbooks/standard-deployment.md) run

```sh
cmake --build build --target ton-index-go test-archive-history
python3 tests/pg-api/history.py
python3 tests/pg-api/state.py
```

Use `INDEX_API`, `INDEX_MIGRATE` and `INDEX_TRACKER` to override the paths
to the API, migrator and `test-archive-history` binaries.
For the optional [RUM prototype](../../ton-index-worker/rum/README.md),
run `INDEX_ACTIONS_RUM=1 python3 tests/pg-api/history.py` with both patched
extensions installed. This also tests standalone without `action_accounts`.

The test holds the transaction for block 102 open while 103 and 104 commit.
It runs the production progress tracker, checks HTTP responses before and
after committing 102, then runs the tracker again without another block.
It also checks grouped messages spanning two heights, empty cells, nullable
states, large fees, hot partition removal, archive fallback at a different
frontier, and rejection of incompatible database roles.

The four staking event and reward endpoints and `validators/events` apply
the selected database's finalized height before pagination. The test checks
that a gap hides later events and that `total_on_page` sums only the returned
rewards. With both history databases it also exercises a full hot page,
a page crossing the split margin and a short page retried in cold.

The trace starting in block 101 finishes in 103. Its actions and account
links become visible together at the trace's end height, even when an action
ended earlier. The test covers a block with no actions, a trace above the
transaction limit, message counts including external logs, and an invalid
action payload. It checks LT and time cursors in both directions, including
pages crossing the hot/cold split. Action filters cover repeated IDs across
traces, matching both sides of a message, initiators, account membership,
version and type precedence, and suppression by ancestor type.
After hot drops the root transaction, both values of `initiated_by_account`
are checked on hot alone and with cold, including ID and hash searches.

If hot has lost the beginning of a trace to rotation, the API retries the
whole page in the archive when it needs the missing transactions. With only
hot and state, the trace has `is_incomplete=true` and contains the retained
transactions. Its counters still describe the complete trace.

`state.py` checks all four layouts with one connection per pool, including
key publications, DNS authors, NFT sales, marketplace names, token events,
metadata flags and the task queue. It inserts and updates records between
pages sorted by ascending ID. It simulates a stale replica and a change of
writer using a separate schema, without pausing WAL replay. It also blocks a
primary poll and checks fallback and recovery with a single connection. Set
`STATE_REPLICA_PORT` to also verify a read on a physical replica of the
state cluster. Use the same host and credentials as the primary.

`enrichment.py` additionally needs `redis-server` on PATH and the Python
packages `redis`, `msgpack` and `websocket-client`. It starts a private
loopback Redis, runs the three APIs, and uses fixed MessagePack fixtures
for notifications and emulation replies. No TON node is required.
Set `STREAMING_API` and `EMULATE_API` to override the binary paths.

```sh
cmake --build build --target ton-index-go ton-streaming-go ton-emulate-go
python3 tests/pg-api/enrichment.py
```

The test covers pending transactions, actions and traces before and after
finalization, WebSocket events, SSE replay and both emulation endpoints.
It checks standalone and separate state, DNS filtering, optional fields,
image URLs, emulated tokens and operation without PostgreSQL enrichment.
