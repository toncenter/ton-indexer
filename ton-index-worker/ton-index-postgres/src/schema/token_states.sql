CREATE TABLE IF NOT EXISTS public.jetton_wallet_states (
    gen_utime  bigint NOT NULL,
    last_tx_lt bigint NOT NULL,
    mc_seqno   integer NOT NULL,
    existing   boolean,
    account    tonaddr NOT NULL,
    balance    numeric(78, 0),
    nonzero    boolean GENERATED ALWAYS AS (existing AND balance > 0) STORED,
    PRIMARY KEY (account, mc_seqno),
    CHECK ((existing IS TRUE AND balance IS NOT NULL AND balance >= 0)
        OR (existing IS NOT TRUE AND balance IS NULL))
) PARTITION BY RANGE (mc_seqno);
CREATE TABLE IF NOT EXISTS public.jetton_wallet_states_default PARTITION OF public.jetton_wallet_states DEFAULT;

CREATE TABLE IF NOT EXISTS public.nft_item_states (
    account tonaddr NOT NULL,
    mc_seqno integer NOT NULL,
    gen_utime bigint NOT NULL,
    last_tx_lt bigint NOT NULL,
    existing boolean,
    owner tonaddr,
    PRIMARY KEY (account, mc_seqno),
    CHECK (existing IS TRUE OR owner IS NULL)
) PARTITION BY RANGE (mc_seqno);
CREATE TABLE IF NOT EXISTS public.nft_item_states_default PARTITION OF public.nft_item_states DEFAULT;
