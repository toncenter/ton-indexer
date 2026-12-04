SELECT utime_since,
       max(election_id) AS election_id,
       max(total_stake) AS total_stake,
       argMax(tuple(utime_until, total, main, total_weight), c.source_mc_seqno) AS config,
       max(c.source_mc_seqno) AS source_mc_seqno
FROM validator_cycles AS c FINAL
GROUP BY utime_since
