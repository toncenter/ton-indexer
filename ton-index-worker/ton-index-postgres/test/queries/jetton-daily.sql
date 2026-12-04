CREATE MATERIALIZED VIEW IF NOT EXISTS public.jetton_wallet_counts_daily AS
WITH horizon AS (
    SELECT (to_timestamp(max(gen_utime)) AT TIME ZONE 'UTC')::date AS end_day
    FROM blocks WHERE workchain = -1
), samples AS (
    SELECT account, mc_seqno, (to_timestamp(gen_utime) AT TIME ZONE 'UTC')::date AS day,
           CASE WHEN existing IS TRUE THEN 1 ELSE 0 END::bigint AS known_existing,
           CASE WHEN nonzero IS TRUE THEN 1 ELSE 0 END::bigint AS known_nonzero,
           CASE WHEN existing IS NULL THEN 1 ELSE 0 END::bigint AS unknown
    FROM public.jetton_wallet_states
), changes AS (
    SELECT day,
           known_existing - lag(known_existing, 1, 0::bigint) OVER w AS de,
           known_nonzero - lag(known_nonzero, 1, 0::bigint) OVER w AS dn,
           unknown - lag(unknown, 1, 0::bigint) OVER w AS du
    FROM samples
    WINDOW w AS (PARTITION BY account ORDER BY mc_seqno)
), daily AS (
    SELECT day, sum(de) AS de, sum(dn) AS dn, sum(du) AS du
    FROM changes GROUP BY day
), days AS (
    SELECT (to_timestamp(gen_utime) AT TIME ZONE 'UTC')::date AS day, max(seqno) AS mc_seqno
    FROM blocks
    WHERE workchain = -1
    GROUP BY (to_timestamp(gen_utime) AT TIME ZONE 'UTC')::date
), totals AS (
    SELECT d.day, d.mc_seqno,
           sum(coalesce(de, 0)) OVER w AS known_existing,
           sum(coalesce(dn, 0)) OVER w AS known_nonzero,
           sum(coalesce(du, 0)) OVER w AS unknown_count
    FROM days d LEFT JOIN daily USING (day)
    WHERE d.day >= (SELECT min(day) FROM samples)
      AND d.day < (SELECT end_day FROM horizon)
    WINDOW w AS (ORDER BY d.day ROWS UNBOUNDED PRECEDING)
)
SELECT day, mc_seqno,
       CASE WHEN unknown_count = 0 THEN known_existing::bigint END AS existing_count,
       CASE WHEN unknown_count = 0 THEN known_nonzero::bigint END AS nonzero_count,
       unknown_count::bigint AS unknown_count
FROM totals
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS jetton_wallet_counts_daily_day_idx
ON public.jetton_wallet_counts_daily (day);
