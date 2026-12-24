CREATE SCHEMA IF NOT EXISTS gramstat;

CREATE TABLE IF NOT EXISTS gramstat.account_deltas (
    mc_seqno integer PRIMARY KEY,
    gen_utime bigint NOT NULL,
    delta_uninit bigint NOT NULL,
    delta_active bigint NOT NULL,
    delta_frozen bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS gramstat.deployments (
    mc_seqno integer NOT NULL,
    gen_utime bigint NOT NULL,
    account tonaddr NOT NULL,
    lt bigint NOT NULL,
    tx_hash tonhash NOT NULL,
    init_code_hash tonhash,
    out_msgs_count integer NOT NULL,
    PRIMARY KEY (account, lt, tx_hash)
);
