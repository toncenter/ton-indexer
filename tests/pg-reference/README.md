# PostgreSQL reference for the v1.4 reindex

Run from an unchanged **v1.3** checkout with a Release build of `ton-index-postgres-migrate`,
`ton-index-postgres`, `ton-index-go` and `ton-smc-scanner`. Point `scripts` at this directory
in the v1.4 checkout. Use a Linux host with Docker, GNU time, Python 3, psql, createdb,
a local TON node and an isolated PostgreSQL 18 primary with pgton on localhost.
Supply `PGPASSWORD` in the environment for the postgres user. The script mounts the node read-only,
uses the archive owner's UID, and runs the built binaries in a compatible worker image.
The image and ports can be overridden with `IMAGE`, `PGPORT`, `API_PORT`.

```bash
export TON_DB=/var/ton-work/db OUT="$PWD/build/references" TESTNET=0
export A=111856200 B=111856263 S=111856200 END_S=111856263
mkdir -p "$OUT"
"$scripts/capture.sh" reference_one
"$scripts/capture.sh" reference_two
"$scripts/compare.sh" "$OUT/reference_one" "$OUT/reference_two"
```

Choose heights still available on the node. Each invocation needs a new name. It creates
one history database and two sample scanner databases and leaves them in place.
The bounded PostgreSQL-only writer keeps the BOCs and account states queryable in the dump.
The two snapshot samples cover up to 16 accounts with code, including accounts that may
have been created between the heights. They do not measure a full snapshot scan.

The private output directory contains the revision, submodules, binary hashes, invocation
parameters, SQL, row digests, API requests and responses, state samples, logs and a custom
format dump. Keep it outside Compose volumes. Restore `db.dump` with PostgreSQL 18
`pg_restore --exit-on-error -d <empty_database>` and pgton installed. Re-run
`psql -XAt -v ON_ERROR_STOP=1 -v a="$A" -v b="$B" -d <database> -f checks.sql`.
Compare the output except `bytes` rows (table and index sizes can vary).
The reported rate includes startup and shutdown. CPU and maximum RSS are for the indexer
process, excluding PostgreSQL, node and API. Do not commit captured data or logs.
