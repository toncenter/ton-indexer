#!/usr/bin/env bash
# Run against a new scratch history database and a read-only TON node snapshot.
set -euo pipefail
umask 077
: "${PGPASSWORD:?}" "${TON_DB:?}" "${OUT:?}" "${A:?}" "${B:?}"
: "${PGPORT:=5010}" "${IMAGE:=toncenter/ton-indexer-worker:v1.3.0}"
export PGUSER=${PGUSER:-postgres} PGHOST=${PGHOST:-127.0.0.1} PGPORT
[[ $1 =~ ^[a-z][a-z0-9_]{0,40}$ && $A =~ ^[0-9]+$ && $B =~ ^[0-9]+$ ]]
export PGDATABASE=$1
dir=$(realpath "$(dirname "$0")")
dsn="postgresql://$PGUSER@$PGHOST:$PGPORT/$PGDATABASE"
binary="$PWD/build/ton-index-worker/ton-index-postgres/ton-index-postgres"
out="$OUT/$PGDATABASE"
mkdir -p "$out"
sql() { psql -XAtq -v ON_ERROR_STOP=1 "$@"; }
worker() {
  local name=$1 first=$2 last=$3 owner lib
  shift 3
  owner=$(stat -c '%u:%g' "$TON_DB/archive")
  lib=$(ldd "$binary" | awk '/libjemalloc.so.2/ {print $3}')
  install -m755 "$binary" "$out/$name.bin"
  local opts=(--user "$owner" --cap-drop=ALL --security-opt no-new-privileges --network host
    --ulimit nofile=1000000:1000000 --ulimit core=0 --env PGPASSWORD
    -v "$TON_DB:/tondb:ro" -v "$out/$name.bin:/bin/indexer:ro"
    -v /usr/bin/time:/usr/bin/time:ro --tmpfs "/work:rw,uid=${owner%:*},gid=${owner#*:}" -w /work)
  if [[ -n $lib ]]; then opts+=(-v "$lib:/usr/lib/x86_64-linux-gnu/libjemalloc.so.2:ro"); fi
  local args=(--db /tondb --working-dir /work/"$name" --pg "$dsn" --threads 5
    --max-active-tasks 5 --max-batch-blocks 8 --no-leader)
  if [[ $first == tasks ]]; then
    args+=(--mch-task-mode --mch-task-once)
  else
    args+=(--from "$first" --to "$last")
  fi
  if [[ ${TESTNET:-0} == 1 ]]; then args+=(--testnet); fi
  docker run --rm --cidfile "$out/$name.cid" "${opts[@]}" --entrypoint /usr/bin/time "$IMAGE" \
    -f 'metrics wall=%e user=%U sys=%S peakKiB=%M cpu=%P' /bin/indexer "${args[@]}" "$@" > "$out/$name.log" 2>&1 || return $?
  grep '^metrics ' "$out/$name.log"
}
init() {
  createdb "$PGDATABASE"
  "$binary-migrate" --pg "$dsn" --role "${ROLE:-cold}" --custom-types > "$out/migrate.log" 2>&1
}

compare() {
  python3 "$dir/compare.py"
  if [[ ${ROLE:-cold} == standalone ]]; then
    [[ $(sql -c 'SELECT NOT EXISTS (SELECT FROM latest_account_states)
                     AND NOT EXISTS (SELECT FROM _ton_state_watermark)') == t ]]
  fi
}
interrupt() {
  # The table trigger blocks the first message after blocks and transactions
  # have already been sent. Kill only this test's container, mid-transaction.
  worker prefix "$A" "$((A+7))"
  sql <<'SQL'
CREATE FUNCTION hold_archive() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_sleep(6); RETURN NEW; END $$;
CREATE TRIGGER hold_archive BEFORE INSERT ON messages FOR EACH STATEMENT EXECUTE FUNCTION hold_archive();
SQL
  local counts="SELECT (SELECT count(*) FROM blocks),(SELECT count(*) FROM transactions),(SELECT count(*) FROM messages)"
  local previous job
  previous=$(sql -c "$counts")
  worker interrupted "$A" "$B" --max-insert-actors 1 &
  job=$!
  for ((i=0; i<150; i++)); do
    if [[ $(sql -c "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
                     AND wait_event='PgSleep' AND query LIKE 'COPY messages %'") == 1 ]]; then
      docker kill "$(cat "$out/interrupted.cid")" >/dev/null
      wait "$job" && return 1
      sql -c "DROP TRIGGER hold_archive ON messages; DROP FUNCTION hold_archive()"
      [[ $(sql -c "$counts") == "$previous" ]]
      echo "Interrupted batch rolled back. Committed prefix counts $previous"
      worker resumed "$A" "$B"
      return
    fi
    kill -0 "$job"
    sleep .25
  done
  echo "Worker did not reach messages COPY" >&2
  return 1
}

(( A > 0 && B >= A+8 ))
[[ $2 =~ ^(single|resume|parallel|mixed|mch)$ ]]
init
case $2 in
  mch)
    export MCH=1 PYTHONDONTWRITEBYTECODE=1
    worker clean "$A" "$B" --enable-classifier
    compare
    source "$dir/mch.sh"
    ;;
  single)
    worker single "$A" "$B"
    compare
    worker replay "$A" "$B" --force
    ;;
  resume)
    interrupt
    ;;
  parallel|mixed)
    middle=$(((A+B)/2))
    opts=()
    if [[ $2 == mixed ]]; then opts+=(--enable-classifier); fi
    worker lower "$A" "$middle" "${opts[@]}" &
    first=$!
    worker upper "$((middle+1))" "$B" &
    second=$!
    wait "$first"
    wait "$second"
    if [[ $2 == mixed ]]; then
      export MCH=1
      worker skip_all "$A" "$B" --enable-classifier
      [[ $(sql -c "SELECT count(*) FROM _blocks_classified") == "$((middle-A+1))" ]]
      "$binary" --pg "$dsn" --mch-enqueue-range "$((middle+1))" "$B"
      worker upper_tasks tasks -
    fi
    ;;
esac
compare
