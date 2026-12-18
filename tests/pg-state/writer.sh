#!/usr/bin/env bash
# Exercise the isolated writer using only the accounts changed in (A,B].
set -euo pipefail
umask 077
: "${TON_DB:?}" "${OUT:?}" "${A:?}" "${B:?}" "${ARCHIVE_DB:?}" "${ARCHIVE_PORT:?}"
: "${PGPORT:=5020}" "${IMAGE:=toncenter/ton-indexer-worker:v1.3.0}"
[[ $1 =~ ^[a-z][a-z0-9_]{0,32}$ && $A =~ ^[1-9][0-9]*$ && $B =~ ^[1-9][0-9]*$ && $A -lt $B && B-A -le 64 ]]
export PGUSER=${PGUSER:-postgres} PGHOST=${PGHOST:-127.0.0.1} PGPORT
prefix=$1
out="$OUT/$prefix"
mkdir -p "$out"
bin="$PWD/build/ton-index-worker"
pgbin="$bin/ton-index-postgres"
install -m755 "$bin/ton-smc-scanner/ton-smc-scanner" "$out/scanner"
install -m755 "$pgbin/test-state-writer" "$out/writer"
owner=$(stat -c '%u:%g' "$TON_DB/archive")
lib=$(ldd "$out/scanner" | awk '/libjemalloc.so.2/ {print $3}')
psql -XqAt -v ON_ERROR_STOP=1 -p "$ARCHIVE_PORT" -d "$ARCHIVE_DB" \
    -c "SELECT DISTINCT account::text FROM transactions WHERE mc_block_seqno > $A AND mc_block_seqno <= $B ORDER BY 1" \
    >"$out/accounts"
test -s "$out/accounts"
chmod 644 "$out/accounts"
opts=(--user "$owner" --cap-drop=ALL --security-opt no-new-privileges --network host
      --ulimit nofile=1000000:1000000 --ulimit core=0 --env PGHOST --env PGPORT --env PGUSER --env PGPASSWORD
      --env PGDATABASE --env WRITER_EPOCH -v "$TON_DB:/tondb:ro" -v "$out/accounts:/accounts:ro"
      --tmpfs "/work:rw,uid=${owner%:*},gid=${owner#*:}" -w /work)
if [[ -n $lib ]]; then opts+=(-v "$lib:/usr/lib/x86_64-linux-gnu/libjemalloc.so.2:ro"); fi
execute() {
    local cmd=$1
    shift
    timeout 300 docker run --rm "${opts[@]}" -v "$out/$cmd:/bin/$cmd:ro" --entrypoint "/bin/$cmd" "$IMAGE" "$@" \
        > "$out/$PGDATABASE.log" 2>&1 || { tail -15 "$out/$PGDATABASE.log"; return 1; }
}
sql() { psql -XqAt -v ON_ERROR_STOP=1 -c "$1"; }
for marker in initial final; do
    height=$A
    if [[ $marker == final ]]; then height=$B; fi
    export PGDATABASE="${prefix}_$marker"
    createdb "$PGDATABASE"
    "$pgbin/ton-index-postgres-migrate" --pg "dbname=$PGDATABASE" --role state --custom-types > "$out/$marker.migrate.log" 2>&1
    execute scanner --db /tondb --pg "dbname=$PGDATABASE" --threads 5 --seqno "$height" --batch-size 150 \
        --accounts-file /accounts --account-states --interfaces
    echo "MC $height: $(sql 'SELECT count(*) FROM latest_account_states') accounts from scanner"
done
for mode in single batch random; do
    export PGDATABASE="${prefix}_$mode"
    createdb -T "${prefix}_initial" "$PGDATABASE"
    # Only the private fixture has a synthetic head. A targeted scan cannot publish a snapshot.
    WRITER_EPOCH=$(sql "INSERT INTO _ton_state_watermark (id,value,writer_epoch) VALUES (1,$A,gen_random_uuid()) RETURNING writer_epoch")
    export WRITER_EPOCH
    sql "CREATE TABLE test_commits(height int primary key);
         CREATE FUNCTION record_commit() RETURNS trigger LANGUAGE plpgsql AS \$\$
         BEGIN INSERT INTO test_commits VALUES(NEW.value); RETURN NEW; END \$\$;
         CREATE TRIGGER log_commit AFTER UPDATE ON _ton_state_watermark FOR EACH ROW EXECUTE FUNCTION record_commit()"
    execute writer "$mode" /tondb "$((A+1))" "$B"
    [[ $(sql 'SELECT value,writer_epoch FROM _ton_state_watermark') == "$B|$WRITER_EPOCH" ]]
    echo "$mode: $(sql 'SELECT count(*) FROM test_commits') state commits"
done
python3 "$(dirname "$0")/writer.py" "$prefix"
