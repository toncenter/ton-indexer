#!/usr/bin/env bash
# Initialize three empty Patroni clusters (or rerun on a matching 1.4 schema).
set -eo pipefail
cd "$(dirname "$0")"
if [[ -f .env ]]; then
  set -a
  source .env
  set +a
fi
set -u
export PGHOST=127.0.0.1 PGUSER=postgres PGCONNECT_TIMEOUT=3
export PGPASSWORD="${PATRONI_POSTGRES_PASSWORD:?}"
: "${POSTGRES_DB:?}"
migrate=./build/ton-index-worker/ton-index-postgres/ton-index-postgres-migrate
[[ -x "$migrate" ]] || { echo "Build $migrate first" >&2; exit 1; }

bootstrap() {
  local role=$1 port=$2 deadline=$((SECONDS + 120))
  export PGPORT=$port
  echo "Waiting for $role primary on port $port"
  until [[ $(psql -XAt -d postgres -c 'SELECT NOT pg_is_in_recovery()' 2>/dev/null) == t ]]; do
    if (( SECONDS >= deadline )); then
      echo "No writable primary for $role" >&2
      return 1
    fi
    sleep 1
  done
  psql -X -d postgres -v ON_ERROR_STOP=1 -v db="$POSTGRES_DB" <<'SQL'
SELECT format('CREATE DATABASE %I', :'db')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db')\gexec
SQL
  PGDATABASE="$POSTGRES_DB" "$migrate" --pg "port=$port" --role "$role" --custom-types
}

bootstrap hot 5000
bootstrap cold 5010
bootstrap state 5020
