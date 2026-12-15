# Sourced from run.sh only after loading a new, isolated cold database.
enqueue() { "$binary" --pg "$dsn" --mch-enqueue-range "$1" "$2"; }
check_actions() { PYTHONPATH="$dir" python3 -c 'import compare; compare.compare_classification()'; }

python3 "$dir/monitoring.py"

# Simulate an interrupted post-commit transaction. Ordinary archive resume
# skips imported blocks, even when classification is missing.
first_gap=$((A+2))
last_gap=$((A+4))
sql <<SQL
BEGIN;
DELETE FROM action_accounts WHERE trace_mc_seqno_end BETWEEN $first_gap AND $last_gap;
DELETE FROM actions WHERE trace_mc_seqno_end BETWEEN $first_gap AND $last_gap;
DELETE FROM _blocks_classified WHERE mc_seqno BETWEEN $first_gap AND $last_gap;
INSERT INTO _classifier_block_issues(mc_seqno,reason) VALUES ($first_gap,'live_write_pending');
COMMIT;
SQL
worker skipped "$A" "$B" --enable-classifier
[[ $(sql -c "SELECT count(*) FROM _blocks_classified") == "$((B-A-2))" ]]
enqueue "$first_gap" "$last_gap"
enqueue "$first_gap" "$last_gap"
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

# Reject the result transaction. The old actions, account links and marker
# must survive. An empty ready queue still has one deferred task.
sql <<'SQL'
CREATE FUNCTION reject_replacement() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE serialization_failure; END $$;
CREATE TRIGGER reject_replacement BEFORE INSERT ON actions FOR EACH STATEMENT
EXECUTE FUNCTION reject_replacement();
SQL
with_actions=$(sql -c "SELECT min(trace_mc_seqno_end) FROM actions")
enqueue "$with_actions" "$with_actions"
worker rejected tasks -
sql -c "DROP TRIGGER reject_replacement ON actions; DROP FUNCTION reject_replacement()"
[[ $(sql -c "SELECT count(*) FROM _classifier_tasks WHERE start_after>now() AND claimed_at IS NULL") == 1 ]]
PYTHONPATH="$dir" python3 -c 'import compare; compare.compare_classification(expect_deferred=True)'
sql -c "UPDATE _classifier_tasks SET start_after=NULL"
worker retried tasks -
check_actions

# Exercise the capped unknown path, then restore all original rows and links.
enqueue "$A" "$B"
worker capped tasks - --mch-trace-cap 1
[[ $(sql -c "SELECT count(*) FROM _classifier_tasks") == 0 ]]
[[ $(sql -c "SELECT count(*) FROM traces WHERE tx_count>1") -gt 0 ]]
[[ $(sql -c "SELECT count(*) FROM traces t WHERE tx_count>1 AND NOT EXISTS
  (SELECT 1 FROM actions a JOIN action_accounts aa USING(trace_id,action_id,trace_mc_seqno_end)
   WHERE a.trace_id=t.trace_id AND a.trace_mc_seqno_end=t.mc_seqno_end AND a.action_id=t.trace_id
   AND a.type='unknown' AND a.payload=decode('0180','hex'))") == 0 ]]
enqueue "$A" "$B"
worker restored tasks -
