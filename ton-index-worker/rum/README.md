# RUM prototype for action accounts

The Go API flag `-actions-rum` switches all history pools to the experimental
schema. It is off by default. A split deployment needs the same setup on both
hot and cold. The v1.4 migrator and writers still use `action_accounts`.
Run this branch on a disposable snapshot.

## Build

Use an isolated PostgreSQL 19 installation with its `pg_config` on PATH.
Install [pgton](../pgton/README.md) from this branch. Its shared library
provides the C function that builds the index keys. Build RUM in its own
Git checkout from the repository root.

```sh
mkdir -p build
git clone https://github.com/postgrespro/rum.git build/rum
git -C build/rum checkout --detach 06b24073fd5d4b06a62d1ba797fc88affc16c1ff
git -C build/rum apply --whitespace=error "$PWD/ton-index-worker/rum/rum.patch"
make -C build/rum USE_PGXS=1
nm -D build/rum/rum.so | grep -w rum_int8_attach_config
make -C build/rum USE_PGXS=1 install
make -C build/rum USE_PGXS=1 installcheck
```

The patch changes ordered scans and costing, caches RumState and provides
an attached-only int8 operator class. Use that class only for the attached
ordering column in [indexes.sql](indexes.sql). It omits the independent
posting tree for those values. PostgreSQL itself needs no patch.

## Prepare a copy of history

Pause all writes. Populate `actions.trace_root_account tonaddr NOT NULL`
from `traces.root_account` by matching `trace_id` and
`actions.trace_mc_seqno_end = traces.mc_seqno_end`. Check that every action
has a match. The [archive benchmark](../../tests/pg-rum/bench/archive.py)
does this when it prepares its input.

On a fresh copy with pgton installed, run the following once per history
database. Set PGDATABASE to that copy.

```sh
psql -X -v ON_ERROR_STOP=1 -c 'CREATE EXTENSION rum' \
    -f ton-index-worker/rum/attach.sql -f ton-index-worker/rum/keys.sql \
    -f ton-index-worker/rum/indexes.sql -f ton-index-worker/rum/ranges.sql \
    -c 'ANALYZE actions'
```

Each key encodes an address, its initiator flag and the action type. The two
indexes order matches by trace end LT and time. The API reads participants
from `actions.accounts`. The control schema retains the links and GIN for
comparison. The RUM benchmark schema omits both.

Mixed LT and time filters use `action_time_bounds`. Its statement triggers
cover inserts and updates through the parent. Loading a child directly,
attaching a populated partition or bypassing triggers requires refreshing
the bounds from all actions before serving reads. Incomplete bounds can
hide results. Deletes may leave a wider, safe interval.

See [regressions and benchmarks](../../tests/pg-rum/README.md). Live use
also requires handling the new column in every writer and reclassification
path, coordinating partition changes and packaging both extensions on
every server and replica.
