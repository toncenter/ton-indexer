WITH first_wallet AS (
    SELECT DISTINCT ON (account) account, gen_utime
    FROM gramstat.deployments
    WHERE gen_utime < $3 AND init_code_hash = ANY($1::tonhash[])
    ORDER BY account, lt, tx_hash
)
SELECT (to_timestamp(gen_utime) AT TIME ZONE 'UTC')::date AS day,
       count(*) AS activations
FROM first_wallet
WHERE gen_utime >= $2
GROUP BY day ORDER BY day;
