# Sourced from run.sh only after loading a new, isolated cold database.
enqueue() { "$binary" --pg "$dsn" --mch-repair-range "$1" "$2"; }
check_actions() { PYTHONPATH="$dir" python3 -c 'import compare; compare.compare_classification()'; }

python3 "$dir/monitoring.py"

# Ordinary resume skips the blocks. Forced replay recomputes their actions.
first_block=$((A+2))
last_block=$((A+4))
sql -c "UPDATE actions SET type='obsolete' WHERE trace_mc_seqno_end BETWEEN $first_block AND $last_block"
worker skipped "$A" "$B" --enable-classifier
[[ $(sql -c "SELECT count(*) FROM actions WHERE type='obsolete'") -gt 0 ]]
worker forced "$A" "$B" --enable-classifier --force
check_actions

# An explicit task can replace the same obsolete results independently.
sql -c "UPDATE actions SET type='obsolete' WHERE trace_mc_seqno_end BETWEEN $first_block AND $last_block"
enqueue "$first_block" "$last_block"
enqueue "$first_block" "$last_block"
[[ $(sql -c "SELECT count(*) FROM _classifier_tasks") == 3 ]]
worker recovery tasks -
check_actions

# Reclassify just one trace. The rest of the block must be unchanged.
sql <<'SQL'
WITH pick AS (SELECT trace_id FROM traces WHERE tx_count>1 ORDER BY mc_seqno_end,trace_id LIMIT 1)
INSERT INTO _classifier_tasks(trace_id) SELECT trace_id FROM pick;
UPDATE actions SET type='obsolete' WHERE trace_id=(SELECT trace_id FROM _classifier_tasks);
SQL
worker by_trace tasks -
check_actions

# Reject the result transaction. The old actions, and account links
# must survive. An empty ready queue still has one deferred task.
sql <<'SQL'
UPDATE actions SET type='obsolete' WHERE trace_mc_seqno_end=(SELECT min(trace_mc_seqno_end) FROM actions);
CREATE FUNCTION reject_replacement() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE serialization_failure; END $$;
CREATE TRIGGER reject_replacement BEFORE INSERT ON actions FOR EACH STATEMENT
EXECUTE FUNCTION reject_replacement();
SQL
with_actions=$(sql -c "SELECT min(trace_mc_seqno_end) FROM actions")
enqueue "$with_actions" "$with_actions"
action_digest() {
  sql -c "SELECT to_jsonb(a) FROM actions a UNION ALL SELECT to_jsonb(l) FROM action_accounts l ORDER BY 1" | sha256sum
}
before=$(action_digest)
worker rejected tasks -
sql -c "DROP TRIGGER reject_replacement ON actions; DROP FUNCTION reject_replacement()"
[[ $(sql -c "SELECT count(*) FROM _classifier_tasks WHERE start_after>now() AND claimed_at IS NULL") == 1 ]]
[[ $(action_digest) == "$before" ]]
sql -c "UPDATE _classifier_tasks SET start_after=NULL"
worker retried tasks -
check_actions

# Exercise the capped unknown path, then restore all original rows and links.
enqueue "$A" "$B"
worker capped tasks - --mch-trace-cap 1
PYTHONPATH="$dir" python3 -c 'import compare; compare.check_action_accounts()'
[[ $(sql -c "SELECT count(*) FROM _classifier_tasks") == 0 ]]
[[ $(sql -c "SELECT count(*) FROM traces WHERE tx_count>1") -gt 0 ]]
[[ $(sql -c "SELECT count(*) FROM traces t WHERE tx_count>1 AND NOT EXISTS
  (SELECT 1 FROM actions a JOIN action_accounts aa USING(trace_id,action_id,trace_mc_seqno_end)
   WHERE a.trace_id=t.trace_id AND a.trace_mc_seqno_end=t.mc_seqno_end AND a.action_id=t.trace_id
   AND a.type='unknown' AND a.payload=decode('0180','hex'))") == 0 ]]
enqueue "$A" "$B"
worker restored tasks -
