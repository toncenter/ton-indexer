#!/usr/bin/env bash
set -euo pipefail
umask 077
: "${OUT:?}" "${A:?}" "${B:?}" "${TON_DB:?}" "${LIVE_CONTROL_DB:?}" "${PGPASSWORD:?}"
: "${IMAGE:=toncenter/ton-indexer-worker:v1.4.0}"
[[ $1 =~ ^[a-z][a-z0-9_]{0,32}$ && $A =~ ^[1-9][0-9]*$ && $B =~ ^[1-9][0-9]*$ && $B -gt $A ]]
export PGHOST=${PGHOST:-127.0.0.1} PGUSER=${PGUSER:-postgres}
export REFERENCE_DB=${REFERENCE_DB:-$LIVE_CONTROL_DB} REFERENCE_PORT=${REFERENCE_PORT:-5010}
export LIVE_CONTROL_PORT=${LIVE_CONTROL_PORT:-5010}
export PGDATABASE="${1}_$2"
case "$2" in
  standalone) ROLE=standalone; PGPORT=5010 ;;
  cold|split) ROLE=cold; PGPORT=5010 ;;
  hot) ROLE=hot; PGPORT=5000 ;;
  *) exit 2 ;;
esac
export PGPORT
dir=$(realpath "$(dirname "$0")/../pg-archive")
. "$dir/worker.sh"
binary="$PWD/build/ton-index-worker/ton-index-postgres/ton-index-postgres"
out="$OUT/$PGDATABASE"
mkdir -p "$out"
dsn="postgresql://$PGUSER@$PGHOST:$PGPORT/$PGDATABASE"
state=$dsn
args=(--enable-classifier --pg-manage-partitions --pg-partition-retention-mc-seqnos 0 --failover-check-interval 1)
if [[ $2 == hot || $2 == split ]]; then
  state="postgresql://$PGUSER@$PGHOST:5020/${PGDATABASE}_state"
fi
init
if [[ $state != "$dsn" ]]; then
  createdb -p 5020 "${PGDATABASE}_state"
  "$binary-migrate" --role state --pg "$state" --custom-types > "$out/state.log" 2>&1
fi

stop_worker() {
  if [[ -s $out/$name.cid ]]; then docker kill "$(cat "$out/$name.cid")" >/dev/null 2>&1 || true; fi
  wait "$job" || true
}
follow() {
  local target=$2 first=$3 f w
  name=$1
  local extra=()
  if [[ $state != "$dsn" ]]; then extra+=(--state-pg "$state"); fi
  worker "$name" "$first" live "${args[@]}" "${extra[@]}" &
  job=$!
  trap stop_worker EXIT
  for ((i=0; i<360; ++i)); do
    kill -0 "$job" || { tail -15 "$out/$name.log"; return 1; }
    f=$(sql -c "SELECT finalized_mc_seqno FROM _ton_indexer_progress")
    if [[ $f && $f -ge $target ]]; then break; fi
    sleep .25
  done
  trap - EXIT
  stop_worker
  [[ $f && $f -ge $target ]]
  f=$(sql -c "SELECT finalized_mc_seqno FROM _ton_indexer_progress")
  echo "$name F=$f"
  if [[ $role != cold ]]; then
    w=$(sql -d "$state" -c "SELECT value FROM _ton_state_watermark WHERE incomplete AND live_from=$A")
    [[ $w && $w -ge $f ]]
    echo "W=$w"
    [[ $(sql -d "$state" -c "SELECT count(*)>0 AND max(source_mc_seqno)<=$w FROM latest_account_states") == t ]]
  fi
  PYTHONPATH="$dir" python3 -c 'import compare; compare.compare_live(True)'
}
role=$2
follow "$role" "$B" "$A"
if [[ $role != split ]]; then exit 0; fi

# A restored state database at the quick-start boundary must catch up without
# touching committed blocks, actions and account links.
old_f=$(sql -c "SELECT finalized_mc_seqno FROM _ton_indexer_progress")
old_w=$(sql -d "$state" -c "SELECT value FROM _ton_state_watermark")
original=$state
state="postgresql://$PGUSER@$PGHOST:5020/${PGDATABASE}_restored"
createdb -p 5020 "${PGDATABASE}_restored"
"$binary-migrate" --role state --pg "$state" --custom-types >"$out/restored.log" 2>&1
sql -d "$state" -c "INSERT INTO _ton_state_watermark(id,value,writer_epoch,incomplete,live_from)
                   VALUES(1,$A-1,gen_random_uuid(),true,$A)"
sql -c "CREATE FUNCTION protect() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN
        RAISE EXCEPTION 'duplicate history'; END \$\$;
        CREATE TRIGGER guard BEFORE INSERT ON blocks FOR EACH ROW WHEN (NEW.mc_block_seqno<=$old_f)
          EXECUTE FUNCTION protect();
        CREATE TRIGGER guard BEFORE INSERT ON actions FOR EACH ROW
          WHEN (NEW.trace_mc_seqno_end<=$old_f) EXECUTE FUNCTION protect();
        CREATE TRIGGER guard BEFORE INSERT ON action_accounts FOR EACH ROW
          WHEN (NEW.trace_mc_seqno_end<=$old_f) EXECUTE FUNCTION protect();
        UPDATE _ton_indexer_leader SET last_heartbeat=now()-interval '1 minute'"
# Closing a gap can move F past W through previously committed blocks.
# Wait for a block beyond the entire old state range.
follow state_behind "$((old_w+1))" "$((B+123))"

# Restore just the history database. Fail if a previously committed state
# transition is submitted again, even when it would be idempotent.
state=$original
PGDATABASE=${PGDATABASE}_restored
dsn="postgresql://$PGUSER@$PGHOST:$PGPORT/$PGDATABASE"
init
sql -c "INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,$A-1)"
sql -d "$state" -c "CREATE FUNCTION protect() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN
        RAISE EXCEPTION 'duplicate state'; END \$\$;
        CREATE TRIGGER guard BEFORE INSERT ON latest_account_states FOR EACH ROW
          WHEN (NEW.source_mc_seqno<=$old_w) EXECUTE FUNCTION protect()"
follow history_behind "$((old_w+1))" "$((B+123))"
