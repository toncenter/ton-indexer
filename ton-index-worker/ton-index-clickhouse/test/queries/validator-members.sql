SELECT utime_since, validator_index,
       argMax(tuple(validator_pubkey, adnl_addr, weight), m.source_mc_seqno) AS validator,
       max(stake) AS stake,
       max(m.source_mc_seqno) AS source_mc_seqno
FROM validator_cycle_members AS m FINAL
GROUP BY utime_since, validator_index
