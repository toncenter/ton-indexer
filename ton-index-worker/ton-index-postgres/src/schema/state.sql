create type pool_type as enum ('stable', 'volatile');
create type dex_type as enum ('dedust');

create table latest_account_states
(
    source_mc_seqno integer not null,
    id                       bigserial not null,
    account                  tonaddr   not null primary key,
    hash                     tonhash   not null,
    balance                  numeric(38,0),
    balance_extra_currencies jsonb,
    account_status           account_status_type,
    timestamp                bigint,
    last_trans_hash          tonhash,
    last_trans_lt            bigint,
    frozen_hash              tonhash,
    data_hash                tonhash,
    code_hash                tonhash,
    data_boc                 tonbytes
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table nft_collections
(
    source_mc_seqno integer not null,
    id                  bigserial not null,
    address             tonaddr   not null primary key,
    next_item_index     numeric,
    owner_address       tonaddr,
    collection_content  jsonb,
    last_transaction_lt bigint,
    code_hash           tonhash,
    data_hash           tonhash,
    destroyed           boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table nft_items
(
    source_mc_seqno integer not null,
    id                  bigserial not null,
    address             tonaddr   not null primary key,
    init                boolean,
    index               numeric,
    collection_address  tonaddr,
    owner_address       tonaddr,
    real_owner          tonaddr,
    content             jsonb,
    last_transaction_lt bigint,
    code_hash           tonhash,
    data_hash           tonhash,
    destroyed           boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table jetton_masters
(
    source_mc_seqno integer not null,
    id                      bigserial not null,
    address                 tonaddr   not null primary key,
    total_supply            numeric,
    mintable                boolean,
    admin_address           tonaddr,
    jetton_content          jsonb,
    jetton_wallet_code_hash tonhash,
    last_transaction_lt     bigint,
    code_hash               tonhash,
    data_hash               tonhash,
    destroyed               boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table jetton_wallets
(
    source_mc_seqno integer not null,
    id                  bigserial not null,
    address             tonaddr   not null primary key,
    balance             numeric,
    owner               tonaddr,
    jetton              tonaddr,
    last_transaction_lt bigint,
    code_hash           tonhash,
    data_hash           tonhash,
    destroyed           boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table getgems_nft_sales
(
    source_mc_seqno integer not null,
    address                 tonaddr   not null primary key,
    is_complete             boolean,
    created_at              bigint,
    marketplace_address     tonaddr,
    nft_address             tonaddr,
    nft_owner_address       tonaddr,
    full_price              numeric,
    marketplace_fee_address tonaddr,
    marketplace_fee         numeric,
    royalty_address         tonaddr,
    royalty_amount          numeric,
    last_transaction_lt     bigint,
    code_hash               tonhash,
    data_hash               tonhash,
    sold_at                 bigint,
    sold_query_id           numeric,
    jetton_price_dict       jsonb,
    destroyed               boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table getgems_nft_auctions
(
    source_mc_seqno integer not null,
    address             tonaddr   not null primary key,
    end_flag            boolean,
    end_time            bigint,
    mp_addr             tonaddr,
    nft_addr            tonaddr,
    nft_owner           tonaddr,
    last_bid            numeric,
    last_member         tonaddr,
    min_step            bigint,
    mp_fee_addr         tonaddr,
    mp_fee_factor       bigint,
    mp_fee_base         bigint,
    royalty_fee_addr    tonaddr,
    royalty_fee_factor  bigint,
    royalty_fee_base    bigint,
    max_bid             numeric,
    min_bid             numeric,
    created_at          bigint,
    last_bid_at         bigint,
    is_canceled         boolean,
    last_transaction_lt bigint,
    code_hash           tonhash,
    data_hash           tonhash,
    activated           boolean,
    step_time           bigint,
    last_query_id       numeric,
    jetton_wallet       tonaddr,
    jetton_master       tonaddr,
    is_broken_state     boolean,
    public_key          varchar,
    destroyed           boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table multisig
(
    source_mc_seqno integer not null,
    id                  bigserial not null,
    address             tonaddr   not null primary key,
    next_order_seqno    numeric,
    threshold           bigint,
    signers             tonaddr[],
    proposers           tonaddr[],
    last_transaction_lt bigint,
    code_hash           tonhash,
    data_hash           tonhash,
    destroyed           boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table multisig_orders
(
    source_mc_seqno integer not null,
    id                  bigserial not null,
    address             tonaddr   not null primary key,
    multisig_address    tonaddr,
    order_seqno         numeric,
    threshold           bigint,
    sent_for_execution  boolean,
    approvals_mask      numeric,
    approvals_num       bigint,
    expiration_date     bigint,
    order_boc           tonbytes,
    signers             tonaddr[],
    last_transaction_lt bigint,
    code_hash           tonhash,
    data_hash           tonhash,
    destroyed           boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table dns_entries
(
    source_mc_seqno integer not null,
    nft_item_address    tonaddr not null primary key,
    nft_item_owner      tonaddr,
    domain              varchar,
    dns_next_resolver   tonaddr,
    dns_wallet          tonaddr,
    dns_site_adnl       tonhash,
    dns_storage_bag_id  tonhash,
    max_bid_address     tonaddr,
    max_bid_amount      numeric,
    auction_end_time    bigint,
    last_fill_up_time   bigint,
    last_transaction_lt bigint,
    destroyed           boolean not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table vesting_contracts
(
    source_mc_seqno integer not null,
    id                     bigserial not null,
    address                tonaddr   not null primary key,
    vesting_start_time     bigint,
    vesting_total_duration bigint,
    unlock_period          bigint,
    cliff_duration         bigint,
    vesting_total_amount   numeric,
    vesting_sender_address tonaddr,
    owner_address          tonaddr,
    last_transaction_lt    bigint,
    code_hash              tonhash,
    data_hash              tonhash,
    destroyed              boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table vesting_whitelist
(
    source_mc_seqno integer not null,
    vesting_contract_address tonaddr not null,
    wallet_address           tonaddr not null,
    primary key (vesting_contract_address, wallet_address)
);

create table telemint_nft_items
(
    source_mc_seqno integer not null,
    address             tonaddr   not null primary key,
    token_name          varchar,
    bidder_address      tonaddr,
    bid                 numeric,
    bid_ts              bigint,
    min_bid             numeric,
    end_time            bigint,
    beneficiary_address tonaddr,
    initial_min_bid     numeric,
    max_bid             numeric,
    min_bid_step        numeric,
    min_extend_time     bigint,
    duration            bigint,
    royalty_numerator   bigint,
    royalty_denominator bigint,
    royalty_destination tonaddr,
    last_transaction_lt bigint,
    code_hash           tonhash,
    data_hash           tonhash,
    destroyed           boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table marketplace_names
(
    address tonaddr NOT NULL PRIMARY KEY,
    name    varchar NOT NULL
);

create table dex_pools
(
    source_mc_seqno integer not null,
    address             tonaddr   not null primary key,
    asset_1             tonaddr,
    asset_2             tonaddr,
    reserve_1           numeric,
    reserve_2           numeric,
    pool_type           pool_type,
    dex                 dex_type,
    fee                 double precision,
    last_transaction_lt bigint,
    code_hash           tonhash,
    data_hash           tonhash,
    destroyed           boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table nominator_pools
(
    source_mc_seqno integer not null,
    id                     bigserial not null,
    address                tonaddr   not null primary key,
    state                  integer,
    nominators_count       integer,
    stake_amount_sent      numeric,
    validator_amount       numeric,
    validator_address      tonaddr,
    validator_reward_share integer,
    max_nominators_count   integer,
    min_validator_stake    numeric,
    min_nominator_stake    numeric,
    active_nominators      jsonb     not null default '[]'::jsonb,
    last_transaction_lt    bigint,
    code_hash              tonhash,
    data_hash              tonhash,
    destroyed              boolean   not null default false
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 50000);

create table contract_methods
(
    code_hash tonhash not null primary key,
    methods   bigint[]
);

create table address_metadata
(
    address     tonaddr not null,
    type        varchar not null,
    valid       boolean default true,
    name        varchar,
    description varchar,
    extra       jsonb,
    symbol      varchar,
    image       varchar,
    updated_at  bigint,
    expires_at  bigint,
    reindex_allowed boolean not null default true,
    is_nsfw     boolean not null default false,
    is_scam     boolean not null default false,
    constraint address_metadata_pk primary key (address, type)
);

create table _background_tasks
(
    id         bigint generated always as identity
        constraint background_tasks_pk primary key,
    type       varchar,
    status     varchar,
    retries    integer default 0 not null,
    retry_at   bigint,
    started_at bigint,
    data       jsonb,
    error      varchar
);

create table account_codes
(
    code_hash tonhash primary key,
    code_boc  tonbytes not null
);

create table dns_wallet_writers
(
    nft_item_address tonaddr primary key,
    writer           tonaddr,
    write_lt         bigint not null,
    write_tx_hash    tonhash not null,
    write_op         varchar not null,
    source_mc_seqno  integer not null
);

-- A full scanner run registers every expected range before the first write.
-- NULL accounts means pending. Zero is a committed empty range.
create table _ton_state_scan_ranges
(
    shard    text not null,
    range_id integer not null check (range_id >= 0),
    accounts integer check (accounts >= 0),
    primary key (shard, range_id)
);

create table _ton_state_snapshot
(
    id             integer primary key check (id = 1),
    mc_seqno       integer not null check (mc_seqno > 0),
    mc_root_hash   tonhash not null,
    testnet        boolean not null,
    max_data_depth integer not null,
    shard_count    integer not null check (shard_count > 0),
    range_count    integer not null check (range_count >= shard_count),
    -- Set by DNS recovery. Publication without history explicitly records 0.
    dns_from       integer check (dns_from between 0 and mc_seqno),
    dns_writers    bigint check (dns_writers >= 0)
);

-- Empty until the snapshot and its dependent data have been verified.
create table _ton_state_watermark
(
    id           integer primary key check (id = 1),
    value        integer not null check (value >= 0),
    writer_epoch uuid not null,
    live_from    integer check (live_from > 0 AND live_from::bigint <= value::bigint + 1),
    incomplete   boolean not null default false,
    updated_at   timestamptz not null default now()
);
