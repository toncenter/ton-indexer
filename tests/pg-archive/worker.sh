# Shared by the archive and live tests. Run the worker with the node mounted read-only.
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
