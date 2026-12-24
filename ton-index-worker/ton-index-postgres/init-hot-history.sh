#!/usr/bin/env bash
# Run before either live worker starts. Supply credentials through libpq.
set -euo pipefail
umask 077
: "${COLD_PG:?}" "${HOT_PG:?}" "${STATE_PG:?}"
[[ ${1:-} =~ ^[1-9][0-9]*$ ]] || { echo 'Expected snapshot MC seqno' >&2; exit 2; }
height=$1
tables=(validator_elections validator_election_participants validator_cycles validator_cycle_members
        validator_complaints validator_round_results pq_key_publications dns_auction_events)
sql() { psql -XqAt -v ON_ERROR_STOP=1 -d "$@"; }

snapshot=$(sql "$STATE_PG" -c "SELECT w.value,s.mc_root_hash::text FROM _ton_state_watermark w
    JOIN _ton_state_snapshot s USING(id) JOIN ton_db_version v USING(id)
    WHERE v.role='state' AND v.major=1 AND v.minor=4 AND s.mc_seqno=w.value
      AND w.live_from IS NULL AND NOT w.incomplete")
[[ $snapshot == "$height|"* ]] ||
    { echo "Expected a published state snapshot at $height" >&2; exit 1; }

archive=$(sql "$COLD_PG" -c "SELECT seqno,root_hash::text FROM blocks WHERE workchain=-1
    AND seqno=mc_block_seqno AND mc_block_seqno=$height")
[[ $archive == "$snapshot" ]] || { echo 'Cold and state snapshot roots differ' >&2; exit 1; }

# Use the same named columns on both sides, independently of physical order.
columns=()
for table in "${tables[@]}"; do
  columns+=("$(sql "$COLD_PG" -c "SELECT string_agg(quote_ident(attname), ',' ORDER BY attnum)
    FROM pg_attribute WHERE attrelid='public.$table'::regclass AND attnum > 0 AND NOT attisdropped")")
done

dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
cd "$dir"
{
  echo "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
    DO \$\$ BEGIN
    IF NOT EXISTS (SELECT FROM _ton_indexer_progress JOIN ton_db_version USING(id)
        WHERE role='cold' AND major=1 AND minor=4 AND finalized_mc_seqno=$height)
        OR EXISTS (SELECT FROM blocks WHERE mc_block_seqno>$height) THEN
      RAISE EXCEPTION 'Cold archive must end at $height';
    END IF; END \$\$;"
  for i in "${!tables[@]}"; do
    table=${tables[i]}
    echo "\copy $table (${columns[i]}) TO '$table.data'"
  done
  echo "COMMIT;"
} | sql "$COLD_PG"

{
  echo "BEGIN;
    LOCK TABLE _ton_indexer_progress IN EXCLUSIVE MODE;
    DO \$\$ BEGIN
    IF NOT EXISTS (SELECT FROM ton_db_version WHERE role='hot' AND major=1 AND minor=4)
        OR EXISTS (SELECT FROM _ton_indexer_progress) OR EXISTS (SELECT FROM blocks) THEN
      RAISE EXCEPTION 'Expected empty hot history';
    END IF; END \$\$;"
  for i in "${!tables[@]}"; do
    table=${tables[i]}
    cols=${columns[i]}
    echo "CREATE TEMP TABLE imported (LIKE $table) ON COMMIT DROP;"
    echo "\copy imported ($cols) FROM '$table.data'"
    echo "INSERT INTO $table ($cols) SELECT $cols FROM imported;
      DO \$\$ BEGIN
      IF EXISTS ((TABLE imported EXCEPT ALL TABLE $table) UNION ALL (TABLE $table EXCEPT ALL TABLE imported))
        THEN RAISE EXCEPTION 'Data mismatch in $table'; END IF; END \$\$;
      SELECT '$table', count(*) FROM imported;
      DROP TABLE imported;"
  done
  echo "INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,$height); COMMIT;"
} | sql "$HOT_PG"
echo "Verified ${#tables[@]} tables at MC $height"
