-- psql -X -v seqno=123456 -f init-state-watermark.sql
-- first=1 requires full DNS history, first=N a partial archive, first=0 no archive.
\set ON_ERROR_STOP on
\if :{?first}
\else
  \set first 1
\endif
BEGIN;
CREATE TEMP TABLE snapshot_bounds ON COMMIT DROP AS
    SELECT :'seqno'::integer AS height, :'first'::integer AS first_mc;

-- Use the same advisory lock as the scanner and DNS recovery.
DO $$
DECLARE
    b snapshot_bounds%rowtype;
    s _ton_state_snapshot%rowtype;
    expected bigint;
    actual bigint;
    generation uuid := gen_random_uuid();
BEGIN
    IF NOT EXISTS (SELECT FROM ton_db_version WHERE id=1 AND major=1 AND minor=4
                   AND role IN ('state','standalone')) THEN
        RAISE EXCEPTION 'Expected a v1.4 state or standalone database';
    END IF;
    IF NOT pg_try_advisory_xact_lock(5525326, 1405) THEN
        RAISE EXCEPTION 'Another snapshot operation is running';
    END IF;
    IF EXISTS (SELECT FROM _ton_state_watermark) THEN
        RAISE EXCEPTION 'State watermark already initialized';
    END IF;
    SELECT * INTO STRICT b FROM snapshot_bounds;
    SELECT * INTO s FROM _ton_state_snapshot WHERE id=1;
    IF NOT FOUND OR s.mc_seqno <> b.height OR b.first_mc NOT BETWEEN 0 AND b.height THEN
        RAISE EXCEPTION 'Expected a full scanner run at MC % and a valid archive range', b.height;
    END IF;
    SELECT sum(accounts) INTO expected FROM _ton_state_scan_ranges
        HAVING count(*)=s.range_count AND count(accounts)=s.range_count AND count(DISTINCT shard)=s.shard_count;
    IF expected IS NULL OR expected=0 THEN
        RAISE EXCEPTION 'Incomplete snapshot at MC %', b.height;
    END IF;
    IF b.first_mc = 0 THEN
        IF s.dns_from IS NOT NULL OR EXISTS (SELECT FROM dns_wallet_writers) THEN
            RAISE EXCEPTION 'Cannot declare no archive after DNS recovery';
        END IF;
        UPDATE _ton_state_snapshot SET dns_from=0, dns_writers=0;
    ELSIF s.dns_from IS DISTINCT FROM b.first_mc OR s.dns_writers IS DISTINCT FROM
            (SELECT count(*) FROM dns_wallet_writers WHERE source_mc_seqno BETWEEN b.first_mc AND b.height)
            OR EXISTS (SELECT FROM dns_wallet_writers WHERE source_mc_seqno NOT BETWEEN b.first_mc AND b.height) THEN
        RAISE EXCEPTION 'DNS recovery required for MC %..%', b.first_mc, b.height;
    END IF;
    IF b.first_mc <> 1 THEN
        RAISE WARNING 'DNS authors outside the available archive are unknown (first=%, snapshot=%)', b.first_mc, b.height;
    END IF;
    SELECT count(*) INTO actual FROM latest_account_states a
        LEFT JOIN account_codes c USING (code_hash)
        HAVING bool_and(a.source_mc_seqno=b.height AND (a.code_hash IS NULL OR c.code_hash IS NOT NULL));
    IF actual IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'Account count, height or code mismatch at MC % (expected % accounts)', b.height, expected;
    END IF;
    INSERT INTO _ton_state_watermark (id,value,writer_epoch) VALUES (1,b.height,generation);
    RAISE NOTICE 'Verified % shards and % accounts at MC %, writer epoch %', s.shard_count, actual, b.height, generation;
END $$;
COMMIT;
