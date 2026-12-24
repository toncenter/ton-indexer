#!/usr/bin/env bash
# Run from a v1.3 build root. The operator supplies the password through libpq's environment.
set -euo pipefail
umask 077
: "${PGPASSWORD:?}" "${TON_DB:?}" "${OUT:?}" "${A:?}" "${B:?}" "${S:?}" "${END_S:?}"
: "${PGPORT:=5000}" "${API_PORT:=18883}" "${IMAGE:=toncenter/ton-indexer-worker:v1.3.0}"
export PGUSER=postgres PGHOST=127.0.0.1 PGPORT
[[ $1 =~ ^[a-z][a-z0-9_]{0,40}$ ]]
for height in "$A" "$B" "$S" "$END_S"; do [[ $height =~ ^[0-9]+$ ]]; done
(( A <= B && S < END_S ))
dir=$(realpath "$(dirname "$0")")
run="$OUT/$1"
mkdir "$run"
git rev-parse HEAD > "$run/revision"
git submodule status > "$run/submodules"
printf '%s\n' "A=$A B=$B S=$S END_S=$END_S PGPORT=$PGPORT IMAGE=$IMAGE" > "$run/settings"
cp "$dir"/{capture.sh,checks.sql,examples.py} "$run"
bin="$PWD/build/ton-index-worker"
pg="$bin/ton-index-postgres/ton-index-postgres"
scanner="$bin/ton-smc-scanner/ton-smc-scanner"
api="$PWD/build/ton-index-go/ton-index-go"
sha256sum "$pg" "$scanner" "$pg-migrate" "$api" > "$run/binaries"
net=()
if [[ ${TESTNET:-0} == 1 ]]; then net=(--testnet); fi
sql() { psql -X -v ON_ERROR_STOP=1 -d "$db" "$@"; }
init_db() {
  db=$1
  dsn="postgresql://$PGUSER@$PGHOST:$PGPORT/$db"
  createdb "$db"
  # Only the v1.3 reference binary needs this flag.
  "$pg-migrate" --pg "$dsn" --custom-types > "$run/$db.migrate.log" 2>&1
}
run_node() {
  local name=$1 binary=$2
  shift 2
  local owner lib
  owner=$(stat -c '%u:%g' "$TON_DB/archive")
  lib=$(ldd "$binary" | awk '/libjemalloc.so.2/ {print $3}')
  install -m755 "$binary" "$run/$name.bin"
  local opts=(--user "$owner" --cap-drop=ALL --security-opt no-new-privileges --network host
    --ulimit nofile=1000000:1000000 --env PGPASSWORD
    -v "$TON_DB:/tondb:ro" -v "$run/$name.bin:/bin/indexer:ro"
    -v /usr/bin/time:/usr/bin/time:ro --tmpfs "/work:rw,uid=${owner%:*},gid=${owner#*:}" -w /work)
  if [[ -n $lib ]]; then opts+=(-v "$lib:/usr/lib/x86_64-linux-gnu/libjemalloc.so.2:ro"); fi
  if [[ $binary == "$scanner" ]]; then opts+=(-v "$run/accounts:/accounts:ro"); fi
  local args=(--db /tondb --working-dir /work/"$name" --pg "$dsn" --threads 5 "${net[@]}" "$@")
  printf '%q ' "$binary" "${args[@]}" >> "$run/settings"
  printf '\n' >> "$run/settings"
  local command=(docker run --rm --cidfile "$run/$name.cid" "${opts[@]}" --entrypoint /usr/bin/time "$IMAGE"
    -f 'metrics wall=%e user=%U sys=%S peakKiB=%M cpu=%P' /bin/indexer "${args[@]}")
  if [[ $binary == "$scanner" ]]; then
    # In 1.3 the scheduler stays alive even after all account-list actors finish.
    # Require a completion record for every requested address before stopping it.
    "${command[@]}" > "$run/$name.log" 2>&1 &
    local job=$! deadline=$((SECONDS + 180)) listed expected
    expected=$(wc -l < "$run/accounts")
    while :; do
      listed=$(awk -F'finished: listed ' 'NF==2 {n+=$2} END {print n+0}' "$run/$name.log")
      if (( listed == expected || SECONDS >= deadline )) || ! kill -0 "$job" 2>/dev/null; then
        break
      fi
      sleep 1
    done
    if [[ -s "$run/$name.cid" ]]; then
      docker stop -t 2 "$(cat "$run/$name.cid")" >/dev/null 2>&1 || true
    fi
    wait "$job" || true
    (( listed == expected )) || { echo "$name incomplete ($listed/$expected)" >&2; exit 1; }
    echo "$name completed $listed addresses"
  else
    "${command[@]}" > "$run/$name.log" 2>&1
    grep '^metrics ' "$run/$name.log"
  fi
  rm "$run/$name.bin"
}
init_db "$1"
run_node worker "$pg" --from "$A" --to "$B" --max-active-tasks 5 --no-leader --enable-classifier
awk -F'[ =]' -v n="$((B-A+1))" '/^metrics / {print n/$3, "MC blocks/s"}' "$run/worker.log" | tee "$run/rate"
sql -At -v a="$A" -v b="$B" -f "$dir/checks.sql" | tee "$run/checks"
[[ $(sql -Atc "select count(*) from blocks where workchain=-1 and seqno between $A and $B") == $((B-A+1)) ]]
[[ $(sql -Atc "select count(*) from _blocks_classified where mc_seqno between $A and $B") == $((B-A+1)) ]]
network=$(sql -Atc "select distinct global_id from blocks where workchain=-1")
if [[ $network == -239 && ${TESTNET:-0} != 0 || $network == -3 && ${TESTNET:-0} != 1 ]]; then
  echo "TESTNET setting does not match global_id $network" >&2
  exit 1
fi
sql -Atc "select account::text from latest_account_states where code_hash is not null order by 1 limit 16" > "$run/accounts"
test -s "$run/accounts"
chmod 644 "$run/accounts"
docker run --rm --network host --env PGPASSWORD postgres:19-bookworm pg_dump -Fc "$dsn" > "$run/db.dump"
"$api" -pg "$dsn" -bind "127.0.0.1:$API_PORT" -threads 2 "${net[@]}" > "$run/api.log" 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT
python3 "$dir/examples.py" "$run" "$API_PORT" "$B"
kill "$pid"
wait "$pid" || true
trap - EXIT
for height in "$S" "$END_S"; do
  init_db "${1}_s$height"
  run_node "scan$height" "$scanner" --seqno "$height" --accounts-file /accounts --account-states --interfaces
  sql -Atc 'select to_jsonb(t) - '\''id'\'' from latest_account_states t order by account::text' > "$run/state$height.jsonl"
  found=$(awk -F', found ' '/finished: listed / {n+=$2} END {print n+0}' "$run/scan$height.log")
  (( found > 0 && found == $(wc -l < "$run/state$height.jsonl") ))
done
