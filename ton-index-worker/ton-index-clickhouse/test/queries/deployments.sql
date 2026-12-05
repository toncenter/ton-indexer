WITH first_wallet AS (
    SELECT account, argMin(gen_utime, tuple(lt, tx_hash)) AS first_time
    FROM gramstat.deployments FINAL
    WHERE gen_utime < toDateTime({to:UInt32}, 'UTC')
      AND init_code_hash IN {wallet_hashes:Array(String)}
    GROUP BY account
)
SELECT toDate(first_time, 'UTC') AS day, count() AS activations
FROM first_wallet
WHERE first_time >= toDateTime({from:UInt32}, 'UTC')
GROUP BY day ORDER BY day;
