#!/usr/bin/env bash
# Requires the patched extensions in an isolated PostgreSQL installation.
set -euo pipefail
cd "$(dirname "$0")"
sql=../../ton-index-worker/rum
export PGDATABASE="rum_actions_${BASHPID}"
createdb "$PGDATABASE"
trap 'dropdb "$PGDATABASE"' EXIT
psql -X -v ON_ERROR_STOP=1 -c 'CREATE EXTENSION pgton; CREATE EXTENSION rum' \
    -f "$sql/attach.sql" -f "$sql/keys.sql" -f keys.sql
for test in attached roles pagination rangecheck bounds replay; do
    python3 "$test.py"
done
