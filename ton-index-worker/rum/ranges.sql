-- Test setup for a quiescent copy. Write through the partitioned parent.
CREATE TABLE action_time_bounds (
    bucket bigint NOT NULL,
    lo bigint NOT NULL,
    hi bigint NOT NULL
);

INSERT INTO action_time_bounds
SELECT trace_end_lt / 1000000000, min(trace_end_utime), max(trace_end_utime)
FROM actions GROUP BY 1;

CREATE INDEX action_time_bounds_bucket_idx ON action_time_bounds(bucket);

-- Deleting actions can leave a wider interval, which is still safe.
CREATE FUNCTION extend_action_time_bounds() RETURNS trigger
LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    span record;
BEGIN
    FOR span IN
        SELECT trace_end_lt / 1000000000 AS bucket,
               min(trace_end_utime) AS lo, max(trace_end_utime) AS hi
        FROM changed_actions GROUP BY 1
    LOOP
        IF EXISTS (SELECT 1 FROM action_time_bounds
                   WHERE bucket = span.bucket AND lo <= span.lo AND hi >= span.hi) THEN
            CONTINUE;
        END IF;

        -- Concurrent batches may own different rows for the same LT interval.
        UPDATE action_time_bounds SET lo = least(lo, span.lo), hi = greatest(hi, span.hi)
        WHERE ctid = (SELECT ctid FROM action_time_bounds WHERE bucket = span.bucket
                      LIMIT 1 FOR UPDATE SKIP LOCKED);
        IF NOT FOUND THEN
            INSERT INTO action_time_bounds VALUES (span.bucket, span.lo, span.hi);
        END IF;
    END LOOP;
    RETURN NULL;
END
$$;

CREATE TRIGGER action_bounds_insert AFTER INSERT ON actions
REFERENCING NEW TABLE AS changed_actions
FOR EACH STATEMENT EXECUTE FUNCTION extend_action_time_bounds();

CREATE TRIGGER action_bounds_update AFTER UPDATE ON actions
REFERENCING NEW TABLE AS changed_actions
FOR EACH STATEMENT EXECUTE FUNCTION extend_action_time_bounds();
ANALYZE action_time_bounds;
