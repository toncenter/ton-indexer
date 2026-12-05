WITH prefix AS (
    SELECT * FROM gramstat.account_deltas FINAL
    WHERE mc_seqno BETWEEN 1 AND {end_mc:UInt32}
), daily AS (
    SELECT toDate(gen_utime, 'UTC') AS day,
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
WHERE day >= {from_day:Date} AND day < {to_day:Date}
  AND {end_mc:UInt32} > 0
  AND (SELECT count() FROM prefix) = {end_mc:UInt32}
ORDER BY day;
