#!/usr/bin/env bash
# Replay a fixed mainnet range through the live hot + state writer.
set -euo pipefail
umask 077
: "${OUT:?}" "${A:?}" "${B:?}" "${TON_DB:?}" "${PGPASSWORD:?}"
: "${IMAGE:=toncenter/ton-indexer-worker:v1.4.0}" "${WARMUP:=100}" "${STATE_PORT:=5020}"
prefix=${1:?supply a new scratch database prefix}
[[ $prefix =~ ^[a-z][a-z0-9_]{0,32}$ && $A =~ ^[1-9][0-9]*$ && $B =~ ^[1-9][0-9]*$ ]]
[[ $WARMUP =~ ^(0|[1-9][0-9]*)$ && $A -gt $WARMUP && $B -ge $A && $B -le 2147483647 ]]
first=$((A-WARMUP))
export PGHOST=${PGHOST:-127.0.0.1} PGUSER=${PGUSER:-postgres} PGPORT=${PGPORT:-5000}
export PGDATABASE="${prefix}_hot"
dir=$(realpath "$(dirname "$0")")
. "$dir/../pg-archive/worker.sh"
pg="$PWD/build/ton-index-worker/ton-index-postgres"
binary=${BENCH_BIN:-$pg/bench-live-latency}
test -x "$binary"
out="$OUT/$prefix"
mkdir -p "$OUT"
mkdir "$out"
dsn="postgresql://$PGUSER@$PGHOST:$PGPORT/$PGDATABASE"
state="postgresql://$PGUSER@$PGHOST:$STATE_PORT/${prefix}_state"
createdb "$PGDATABASE"
createdb -p "$STATE_PORT" "${prefix}_state"
"$pg/ton-index-postgres-migrate" --pg "$dsn" --role hot --custom-types > "$out/hot.log" 2>&1
"$pg/ton-index-postgres-migrate" --pg "$state" --role state --custom-types > "$out/state.log" 2>&1

worker latency "$first" live --to "$B" --state-pg "$state" --enable-classifier \
    --pg-manage-partitions --pg-partition-retention-mc-seqnos 0 --celldb-cache-size 5368709120
[[ $(sql -c 'SELECT finalized_mc_seqno FROM _ton_indexer_progress') == "$B" ]]
[[ $(sql -p "$STATE_PORT" -d "${prefix}_state" -c 'SELECT value FROM _ton_state_watermark') == "$B" ]]
sql -c 'SELECT seqno,root_hash FROM blocks WHERE workchain=-1 ORDER BY seqno' > "$out/blocks.txt"
python3 "$dir/latency.py" "$out" "$A" "$B" "$WARMUP"
