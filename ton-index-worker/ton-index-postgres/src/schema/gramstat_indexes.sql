CREATE INDEX IF NOT EXISTS account_deltas_gen_utime_idx
    ON gramstat.account_deltas (gen_utime, mc_seqno);
CREATE INDEX IF NOT EXISTS deployments_code_account_lt_idx
    ON gramstat.deployments (init_code_hash, account, lt);
CREATE INDEX IF NOT EXISTS deployments_gen_utime_idx
    ON gramstat.deployments (gen_utime);
CREATE INDEX IF NOT EXISTS deployments_mc_seqno_idx
    ON gramstat.deployments (mc_seqno);
