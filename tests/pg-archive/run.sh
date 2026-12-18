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
    --max-active-tasks 5 --max-batch-blocks 8)
  if [[ $first == tasks ]]; then
    args+=(--mch-task-mode --mch-task-once --no-leader)
  elif [[ $last == live ]]; then
    args+=(--from "$first")
  else
    args+=(--from "$first" --to "$last" --no-leader)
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

# Reject even a no-op UPSERT of an old block, or a DELETE matching zero
# actions. Comparing final rows alone cannot distinguish these from a skip.
protect_history() {
  sql -v first="$1" -v last="$2" <<'SQL'
CREATE FUNCTION reject_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'unexpected % on %', TG_OP, TG_TABLE_NAME; END $$;
CREATE TRIGGER protect_blocks BEFORE INSERT ON blocks FOR EACH ROW
  WHEN (NEW.workchain = -1 AND NEW.seqno BETWEEN :first AND :last) EXECUTE FUNCTION reject_rewrite();
CREATE TRIGGER protect_actions BEFORE DELETE ON actions EXECUTE FUNCTION reject_rewrite();
CREATE TRIGGER protect_links BEFORE DELETE ON action_accounts EXECUTE FUNCTION reject_rewrite();
SQL
}

live() {
  local middle=$(((A+B)/2)) mch=false job
  local opts=()
  if [[ $1 == live-mch ]]; then
    mch=true
    opts+=(--enable-classifier)
  fi
  worker prefix "$A" "$middle" "${opts[@]}"
  sql -v first="$A" -v last="$middle" -f ton-index-worker/ton-index-postgres/init-archive-progress.sql
  # Two later commits survived a crash with a gap at middle+1.
  worker suffix "$((middle+2))" "$((middle+3))" "${opts[@]}"
  protect_history "$((middle+2))" "$((middle+3))"
  # --from must not override persisted progress. Keep the following live
  # tail small and stop only our own disposable worker after reaching B.
  if [[ $mch == true ]]; then
    opts+=(--pg-manage-partitions --pg-partition-retention-mc-seqnos 0)
  fi
  worker follow "$A" live "${opts[@]}" &
  job=$!
  trap 'if [[ -s $out/follow.cid ]]; then docker kill "$(cat "$out/follow.cid")" >/dev/null 2>&1 || true; fi' EXIT
  for ((i=0; i<240; i++)); do
    kill -0 "$job" || { tail -20 "$out/follow.log"; return 1; }
    if [[ $(sql -c "SELECT finalized_mc_seqno >= $B FROM _ton_indexer_progress") == t ]]; then
      docker kill "$(cat "$out/follow.cid")" >/dev/null
      wait "$job" || true
      trap - EXIT
      grep "Resuming history at $((middle+1)) " "$out/follow.log"
      [[ $(grep -c "Found 2 committed MC blocks beyond the live frontier" "$out/follow.log") == 1 ]]
      [[ $(sql -c "SELECT min(seqno)=$A AND count(DISTINCT seqno) FILTER (WHERE seqno <= $B)=$((B-A+1))
                            FROM blocks WHERE workchain=-1") == t ]]
      [[ $(sql -c "SELECT count(*) FROM blocks_default") == 0 ]]
      if [[ -n ${LIVE_CONTROL_DB:-} ]]; then
        MCH="$mch" PYTHONPATH="$dir" python3 -c 'import compare,os; compare.compare_live(os.environ["MCH"] == "true")'
      fi
      sql -c "SELECT finalized_mc_seqno FROM _ton_indexer_progress"
      return
    fi
    sleep .25
  done
  echo "Live worker did not reach $B" >&2
  return 1
}

(( A > 0 && B >= A+8 ))
[[ $2 =~ ^(single|resume|parallel|mixed|mch|gramstat|live|live-mch|hot-tasks)$ ]]
if [[ $2 == hot-tasks ]]; then ROLE=hot; fi
init
case $2 in
  hot-tasks)
    # A hot live worker requires StateWriter. Seed only the metadata needed
    # for the production task path from a verified scratch archive.
    : "${COLD_CONTROL_DB:?}"
    for table in blocks traces; do
      sql -p "${COLD_PORT:-5010}" -d "$COLD_CONTROL_DB" -c "COPY (SELECT * FROM $table) TO STDOUT" |
        sql -c "COPY $table FROM STDIN"
    done
    "$binary" --pg "$dsn" --mch-enqueue-range "$A" "$B"
    worker tasks tasks -
    PYTHONPATH="$dir" python3 -c 'import compare; compare.compare_classification()'
    [[ $(sql -c 'SELECT count(*) FROM _ton_indexer_progress') == 0 ]]
    exit
    ;;
  live|live-mch)
    live "$2"
    exit
    ;;
  mch)
    export MCH=1 PYTHONDONTWRITEBYTECODE=1
    worker clean "$A" "$B" --enable-classifier
    compare
    source "$dir/mch.sh"
    ;;
  gramstat)
    export MCH=1
    middle=$(((A+B)/2))
    worker prefix "$A" "$middle" --enable-classifier
    protect_history "$A" "$middle"
    # Fill missing metrics only, then mix old and new blocks. Previously
    # committed deltas must be skipped even when the full range is retried.
    worker metrics "$A" "$((A+1))" --enable-classifier --gramstat
    [[ $(sql -c 'SELECT count(*) FROM gramstat.account_deltas') == 2 ]]
    sql -c 'CREATE TRIGGER protect_deltas BEFORE UPDATE ON gramstat.account_deltas
            FOR EACH ROW EXECUTE FUNCTION reject_rewrite()'
    worker mixed "$A" "$B" --enable-classifier --gramstat
    worker skipped "$A" "$B" --enable-classifier --gramstat
    [[ $(sql -c "SELECT count(*) FROM gramstat.account_deltas") == "$((B-A+1))" ]]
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
      [[ $(sql -c "SELECT count(*) FROM actions WHERE trace_mc_seqno_end > $middle") == 0 ]]
      [[ $(sql -c "SELECT count(*) FROM actions WHERE trace_mc_seqno_end <= $middle") -gt 0 ]]
      "$binary" --pg "$dsn" --mch-enqueue-range "$((middle+1))" "$B"
      worker upper_tasks tasks -
    fi
    ;;
esac
compare
