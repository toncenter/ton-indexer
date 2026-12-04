WITH prefix AS (
    SELECT * FROM gramstat.account_deltas
    WHERE mc_seqno BETWEEN 1 AND $1
), daily AS (
    SELECT (to_timestamp(gen_utime) AT TIME ZONE 'UTC')::date AS day,
           sum(delta_uninit) AS du, sum(delta_active) AS da, sum(delta_frozen) AS df
    FROM prefix GROUP BY day
), cumulative AS (
    SELECT day,
           sum(du) OVER w AS uninit,
           sum(da) OVER w AS active,
           sum(df) OVER w AS frozen
    FROM daily
    WINDOW w AS (ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)
SELECT day, uninit, active, frozen, uninit + active + frozen AS total
FROM cumulative
WHERE day >= $2::date AND day < $3::date
  AND $1 > 0
  AND (SELECT count(*) FROM prefix) = $1
ORDER BY day;
