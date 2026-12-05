WITH first_wallet AS (
    SELECT account, min(lt) AS first_lt
    FROM gramstat.deployments FINAL
    WHERE gen_utime < toDateTime({to:UInt32}, 'UTC')
      AND init_code_hash IN {wallet_hashes:Array(String)}
    GROUP BY account
), sends AS (
    SELECT tx_account AS account, toDate(toDateTime(tx_now, 'UTC'), 'UTC') AS day,
           max(tx_lt) AS last_send_lt
    FROM messages
    WHERE tx_lt >= {lt_from:UInt64} AND tx_lt < {lt_to:UInt64}
      AND tx_now >= {from:UInt32} AND tx_now < {to:UInt32}
      AND direction = 'out' AND source = tx_account
      AND (bounced = false OR isNull(bounced))
    GROUP BY account, day
), active AS (
    SELECT s.account, s.day
    FROM sends AS s INNER JOIN first_wallet AS w ON s.account = w.account
    WHERE s.last_send_lt >= w.first_lt
)
SELECT day, count() AS active_wallets
FROM active GROUP BY day ORDER BY day;
