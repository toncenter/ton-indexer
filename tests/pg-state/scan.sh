#!/usr/bin/env bash
# Run from the checkout root, against a new scratch database and a read-only TON node.
set -euo pipefail
umask 077
: "${PGPASSWORD:?}" "${TON_DB:?}" "${OUT:?}" "${REFERENCE:?}" "${A:?}" "${B:?}"
: "${PGPORT:=5020}" "${IMAGE:=toncenter/ton-indexer-worker:v1.4.0}"
[[ $1 =~ ^[a-z][a-z0-9_]{0,40}$ && $2 =~ ^(state|standalone)$ ]]
[[ $A =~ ^[0-9]+$ && $B =~ ^[0-9]+$ && $A -lt $B ]]
export PGDATABASE=$1 PGUSER=${PGUSER:-postgres} PGHOST=${PGHOST:-127.0.0.1} PGPORT
dsn="postgresql://$PGUSER@$PGHOST:$PGPORT/$PGDATABASE"
out="$OUT/$PGDATABASE"
mkdir -p "$out"
bin="$PWD/build/ton-index-worker"
scanner="$bin/ton-smc-scanner/ton-smc-scanner"
createdb "$PGDATABASE"
"$bin/ton-index-postgres/ton-index-postgres-migrate" --pg "$dsn" --role "$2" > "$out/migrate.log" 2>&1
sql() { psql -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
owner=$(stat -c '%u:%g' "$TON_DB/archive")
lib=$(ldd "$scanner" | awk '/libjemalloc.so.2/ {print $3}')
install -m755 "$scanner" "$out/scanner"
if [[ ${3:-} == --archive ]]; then
  : "${REFERENCE_DB:?}" "${REFERENCE_PORT:?}"
  psql -XAtq -v ON_ERROR_STOP=1 -p "$REFERENCE_PORT" -d "$REFERENCE_DB" \
    -c 'SELECT account::text FROM latest_account_states ORDER BY 1' > "$out/accounts"
  chmod 644 "$out/accounts"
else
  install -m644 "$REFERENCE/accounts" "$out/accounts"
fi
opts=(--user "$owner" --cap-drop=ALL --security-opt no-new-privileges --network host
  --ulimit nofile=1000000:1000000 --ulimit core=0 --env PGPASSWORD
  -v "$TON_DB:/tondb:ro" -v "$out/scanner:/bin/scanner:ro" -v "$out/accounts:/accounts:ro"
  --tmpfs "/work:rw,uid=${owner%:*},gid=${owner#*:}" -w /work)
if [[ -n $lib ]]; then opts+=(-v "$lib:/usr/lib/x86_64-linux-gnu/libjemalloc.so.2:ro"); fi

scan() {
  local name=$1 height=$2 size=${3:-3}
  local args=(--db /tondb --pg "$dsn" --threads 5 --seqno "$height"
    --batch-size "$size" --accounts-file /accounts --interfaces)
  if [[ $name != interfaces-only ]]; then args+=(--account-states); fi
  if [[ ${TESTNET:-0} == 1 ]]; then args+=(--testnet); fi
  timeout 180 docker run --rm "${opts[@]}" --entrypoint /bin/scanner "$IMAGE" "${args[@]}" \
    > "$out/$name.log" 2>&1 || { tail -15 "$out/$name.log"; return 1; }
  grep -q 'State scan finished successfully' "$out/$name.log"
}

check() {
  local height=$1
  sql "SELECT (to_jsonb(s) - 'source_mc_seqno') || jsonb_build_object('code_boc', c.code_boc)
       FROM latest_account_states s LEFT JOIN account_codes c USING(code_hash) ORDER BY s.account::text" \
    > "$out/state$height.jsonl"
  python3 - "$REFERENCE/state$height.jsonl" "$out/state$height.jsonl" <<'PY'
import json
import sys

with open(sys.argv[1]) as reference, open(sys.argv[2]) as snapshot:
    for old, new in zip(map(json.loads, reference), map(json.loads, snapshot), strict=True):
        old.pop("timestamp")
        if new["balance_extra_currencies"] is None:
            new["balance_extra_currencies"] = {}
        assert old == new, old["account"]
PY
  [[ $(sql "SELECT bool_and(source_mc_seqno=$height) FROM latest_account_states") == t ]]
  [[ $(sql 'SELECT count(*) FROM _ton_state_watermark') == 0 ]]
  [[ $(sql 'SELECT count(*) FROM contract_methods WHERE cardinality(methods)>0') -gt 0 ]]
  [[ $(sql 'SELECT count(*) FROM contract_methods m LEFT JOIN account_codes c USING(code_hash)
            WHERE c.code_hash IS NULL') == 0 ]]
  echo "$PGDATABASE MC $height verified $(wc -l < "$out/state$height.jsonl") accounts including BOCs"
}

if [[ ${3:-} == --archive ]]; then
  scan interfaces-only "$B" 100
  [[ $(sql 'SELECT count(*) FROM latest_account_states') == 0 ]]
  [[ $(sql 'SELECT count(*) FROM jetton_wallets WHERE code_hash IS NOT NULL AND data_hash IS NOT NULL') -gt 0 ]]
  python3 "$(dirname "$0")/archive.py" --interfaces-only
  scan extended "$B" 100
  [[ $(sql 'SELECT count(*) FROM _ton_state_watermark') == 0 ]]
  python3 "$(dirname "$0")/archive.py"
  exit
fi
scan initial "$A"
check "$A"
scan next "$B"
check "$B"
scan replay "$B"
scan older "$A"
check "$B"
if [[ $2 == standalone ]]; then
  [[ $(sql 'SELECT count(*) FROM _ton_indexer_progress') == 0 ]]
  [[ $(sql 'SELECT count(*) FROM blocks') == 0 ]]
fi
sql "SELECT 'codes', count(*) FROM account_codes UNION ALL SELECT 'methods', count(*) FROM contract_methods"
