# PostgreSQL history API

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

## Run the regression

Use a test server with PostgreSQL, pgton, Python 3, psycopg 3 and requests.
Set `PGHOST`, `PGUSER` and the usual libpq authentication options. The test
creates and drops four temporary databases and starts the API on loopback.
The default port is `PGPORT` or 5432. To use separate clusters, set
`STANDALONE_PORT`, `HOT_PORT`, `COLD_PORT` and `STATE_PORT`.

From a [configured build](../../docs/runbooks/standard-deployment.md) run

```sh
cmake --build build --target ton-index-go test-archive-history
python3 tests/pg-api/history.py
```

Use `INDEX_API`, `INDEX_MIGRATE` and `INDEX_TRACKER` to override the paths
to the API, migrator and `test-archive-history` binaries.

The test holds the transaction for block 102 open while 103 and 104 commit.
It runs the production progress tracker, checks HTTP responses before and
after committing 102, then runs the tracker again without another block.
It also checks grouped messages spanning two heights, empty cells, nullable
states, large fees, hot partition removal, archive fallback at a different
frontier, and rejection of incompatible database roles.

The trace starting in block 101 finishes in 103. Its actions and account
links become visible together at the trace's end height, even when an action
ended earlier. The test covers a block with no actions, a trace above the
transaction limit, message counts including external logs, and an invalid
action payload. It checks both directions of cursor pagination when cold
is ahead of hot.

If hot has lost the beginning of a trace to rotation, the API retries the
whole page in the archive when it needs the missing transactions. With only
hot and state, the trace has `is_incomplete=true` and contains the retained
transactions. Its counters still describe the complete trace.
