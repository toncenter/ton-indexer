SELECT utime_since, validator_index, tuple(validator_pubkey, adnl_addr, weight) AS validator,
       stake, source_mc_seqno
FROM validator_cycle_members FINAL
ORDER BY source_mc_seqno
LIMIT 1 BY utime_since, validator_index
