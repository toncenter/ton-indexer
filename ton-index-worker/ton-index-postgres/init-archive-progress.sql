-- Run with psql after stopping all archive writers. The supplied range must
-- start at 1 for a full archive. Smaller ranges are useful on a test node.
-- psql -X -v first=1 -v last=123456 -v mch=true -f init-archive-progress.sql
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ;
CREATE TEMP TABLE archive_bounds ON COMMIT DROP AS
  SELECT :'first'::integer AS lo, :'last'::integer AS hi, :'mch'::boolean AS mch;

DO $$
DECLARE
  b archive_bounds%rowtype;
  expected bigint;
BEGIN
  SELECT * INTO STRICT b FROM archive_bounds;
  IF b.lo < 1 OR b.hi < b.lo THEN RAISE EXCEPTION 'Invalid archive range'; END IF;
  IF NOT EXISTS (SELECT FROM ton_db_version WHERE id=1 AND major=1 AND minor=4
                 AND role IN ('cold','standalone')) THEN
    RAISE EXCEPTION 'Expected a v1.4 cold or standalone archive';
  END IF;
  IF EXISTS (SELECT FROM _ton_indexer_progress) THEN
    RAISE EXCEPTION 'History progress already initialized';
  END IF;
  expected := b.hi::bigint - b.lo + 1;
  IF (SELECT count(DISTINCT seqno) FROM blocks WHERE workchain=-1
      AND mc_block_seqno BETWEEN b.lo AND b.hi AND seqno=mc_block_seqno) <> expected THEN
    RAISE EXCEPTION 'Missing masterchain blocks in %..%', b.lo, b.hi;
  END IF;
  IF b.mch AND ((SELECT count(*) FROM _blocks_classified WHERE mc_seqno BETWEEN b.lo AND b.hi) <> expected
                OR EXISTS (SELECT FROM _classifier_block_issues WHERE mc_seqno BETWEEN b.lo AND b.hi)) THEN
    RAISE EXCEPTION 'Incomplete classification in %..%', b.lo, b.hi;
  END IF;
  INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES (1,b.hi);
END $$;
COMMIT;
