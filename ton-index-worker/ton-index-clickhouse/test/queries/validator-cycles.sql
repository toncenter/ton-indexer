-- Older imports also contain observations after activation.
SELECT utime_since, election_id, total_stake,
       tuple(utime_until, total, main, total_weight) AS config, source_mc_seqno
FROM validator_cycles FINAL
ORDER BY source_mc_seqno
LIMIT 1 BY utime_since
