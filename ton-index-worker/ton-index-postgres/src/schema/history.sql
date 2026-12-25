create type blockid as (workchain integer, shard bigint, seqno integer);
create type bounce_type as enum ('negfunds', 'nofunds', 'ok');
create type descr_type as enum ('ord', 'storage', 'tick_tock', 'split_prepare', 'split_install', 'merge_prepare', 'merge_install');
create type msg_direction as enum ('out', 'in');
create type skipped_reason_type as enum ('no_state', 'bad_state', 'no_gas', 'suspended');
create type status_change_type as enum ('unchanged', 'frozen', 'deleted');

create table blocks
(
    workchain                 integer not null,
    shard                     bigint  not null,
    seqno                     integer not null,
    root_hash                 tonhash not null,
    file_hash                 tonhash not null,
    mc_block_seqno            integer not null,
    global_id                 integer not null,
    version                   integer,
    after_merge               boolean,
    before_split              boolean,
    after_split               boolean,
    want_merge                boolean,
    want_split                boolean,
    key_block                 boolean,
    vert_seqno_incr           boolean,
    flags                     integer,
    gen_utime                 bigint not null,
    start_lt                  bigint not null,
    end_lt                    bigint not null,
    validator_list_hash_short integer,
    gen_catchain_seqno        integer,
    min_ref_mc_seqno          integer,
    prev_key_block_seqno      integer,
    vert_seqno                integer,
    master_ref_seqno          integer,
    rand_seed                 tonhash,
    created_by                tonhash,
    tx_count                  integer not null,
    prev_blocks               blockid[],
    transaction_fees          numeric(38,0),
    import_fees               numeric(38,0),
    created                   numeric(38,0),
    burned                    numeric(38,0),
    global_balance            numeric(38,0),
    out_msg_queue_size        bigint,
    check (workchain <> -1 or seqno = mc_block_seqno),
    primary key (workchain, shard, seqno, mc_block_seqno)
) partition by range (mc_block_seqno);
create table blocks_default partition of blocks default;

create table shard_state
(
    mc_seqno  integer not null,
    workchain integer not null,
    shard     bigint  not null,
    seqno     integer not null,
    primary key (mc_seqno, workchain, shard, seqno)
) partition by range (mc_seqno);
create table shard_state_default partition of shard_state default;

create table transactions
(
    lt                                            bigint  not null,
    now                                           bigint not null,
    block_shard                                   bigint not null,
    prev_trans_lt                                 bigint,
    compute_gas_used                              bigint,
    compute_gas_limit                             bigint,
    compute_gas_credit                            bigint,
    compute_vm_steps                              bigint,
    action_tot_msg_size_cells                     bigint,
    action_tot_msg_size_bits                      bigint,
    bounce_msg_size_cells                         bigint,
    bounce_msg_size_bits                          bigint,

    block_workchain                               integer not null,
    block_seqno                                   integer not null,
    mc_block_seqno                                integer not null,
    orig_status                                   account_status_type not null,
    end_status                                    account_status_type not null,
    descr                                         descr_type not null,
    account_state_status_before                   account_status_type,
    account_state_status_after                    account_status_type,
    storage_status_change                         status_change_type,
    skipped_reason                                skipped_reason_type,
    compute_exit_code                             integer,
    compute_exit_arg                              integer,
    action_status_change                          status_change_type,
    action_result_code                            int,
    action_result_arg                             int,
    action_tot_actions                            int,
    action_spec_actions                           int,
    action_skipped_actions                        int,
    action_msgs_created                           int,
    bounce                                        bounce_type,
    split_info_cur_shard_pfx_len                  int,
    split_info_acc_split_depth                    int,
    compute_mode                                  smallint,

    hash                                          tonhash not null,
    trace_id                                      tonhash,
    prev_trans_hash                               tonhash,
    -- Only the hash is guaranteed for intermediate states.
    account_state_hash_before                     tonhash not null,
    account_state_hash_after                      tonhash not null,
    account_state_frozen_hash_before              tonhash,
    account_state_data_hash_before                tonhash,
    account_state_code_hash_before                tonhash,
    account_state_frozen_hash_after               tonhash,
    account_state_data_hash_after                 tonhash,
    account_state_code_hash_after                 tonhash,

    aborted                                       boolean,
    destroyed                                     boolean,
    credit_first                                  boolean,
    is_tock                                       boolean,
    installed                                     boolean,
    compute_skipped                               boolean,
    compute_success                               boolean,
    compute_msg_state_used                        boolean,
    compute_account_activated                     boolean,
    -- To save space, zero VM hashes are stored as NULL when compute_skipped is false.
    compute_vm_init_state_hash                    tonhash,
    compute_vm_final_state_hash                   tonhash,
    action_success                                boolean,
    action_valid                                  boolean,
    action_no_funds                               boolean,
    action_action_list_hash                       tonhash,
    split_info_this_addr                          tonhash,
    split_info_sibling_addr                       tonhash,

    account                                       tonaddr not null,
    total_fees                                    numeric(38,0) not null,
    -- To save space, all empty extra currency maps are stored as NULL.
    total_fees_extra_currencies                   jsonb,
    account_state_balance_before                  numeric(38,0),
    account_state_balance_extra_currencies_before jsonb,
    account_state_balance_after                   numeric(38,0),
    account_state_balance_extra_currencies_after  jsonb,
    storage_fees_collected                        numeric(38,0),
    storage_fees_due                              numeric(38,0),
    credit_due_fees_collected                     numeric(38,0),
    credit                                        numeric(38,0),
    credit_extra_currencies                       jsonb,
    compute_gas_fees                              numeric(38,0),
    action_total_fwd_fees                         numeric(38,0),
    action_total_action_fees                      numeric(38,0),
    bounce_req_fwd_fees                           numeric(38,0),
    bounce_msg_fees                               numeric(38,0),
    bounce_fwd_fees                               numeric(38,0),
    primary key (hash, lt, mc_block_seqno)
) partition by range (mc_block_seqno);
create table transactions_default partition of transactions default;

create table messages
(
    tx_hash                tonhash,
    tx_lt                  bigint,
    mc_seqno               integer not null,
    msg_hash               tonhash,
    msg_hash_norm          tonhash,
    direction              msg_direction,
    trace_id               tonhash not null,
    source                 tonaddr,
    destination            tonaddr,
    value                  numeric(38,0),
    -- To save space, an empty map is stored as NULL when value is present.
    value_extra_currencies jsonb,
    fwd_fee                numeric(38,0),
    ihr_fee                numeric(38,0),
    extra_flags            numeric(38,0),
    created_lt             bigint,
    created_at             bigint,
    opcode                 integer,
    ihr_disabled           boolean,
    bounce                 boolean,
    bounced                boolean,
    import_fee             numeric(38,0),
    body_hash              tonhash not null,
    init_state_hash        tonhash,
    primary key (tx_hash, tx_lt, msg_hash, direction, mc_seqno)
) partition by range (mc_seqno);
create table messages_default partition of messages default;

create table nft_transfers
(
    tx_hash                tonhash not null,
    tx_lt                  bigint  not null,
    tx_now                 bigint not null,
    tx_aborted             boolean not null,
    mc_seqno               integer not null,
    query_id               numeric(20,0),
    nft_item_address       tonaddr,
    nft_item_index         numeric(78,0),
    nft_collection_address tonaddr,
    old_owner              tonaddr,
    new_owner              tonaddr,
    response_destination   tonaddr,
    custom_payload         tonbytes,
    forward_amount         numeric(38,0),
    forward_payload        tonbytes,
    trace_id               tonhash,
    primary key (tx_hash, tx_lt, mc_seqno)
) partition by range (mc_seqno);
create table nft_transfers_default partition of nft_transfers default;

create table jetton_burns
(
    tx_hash               tonhash not null,
    tx_lt                 bigint  not null,
    tx_now                bigint not null,
    tx_aborted            boolean not null,
    mc_seqno              integer not null,
    query_id              numeric(20,0),
    owner                 tonaddr,
    jetton_wallet_address tonaddr,
    jetton_master_address tonaddr,
    amount                numeric(38,0),
    response_destination  tonaddr,
    custom_payload        tonbytes,
    trace_id              tonhash,
    primary key (tx_hash, tx_lt, mc_seqno)
) partition by range (mc_seqno);
create table jetton_burns_default partition of jetton_burns default;

create table jetton_transfers
(
    tx_hash               tonhash not null,
    tx_lt                 bigint  not null,
    tx_now                bigint not null,
    mc_seqno              integer not null,
    tx_aborted            boolean not null,
    query_id              numeric(20,0),
    amount                numeric(38,0),
    source                tonaddr,
    destination           tonaddr,
    jetton_wallet_address tonaddr,
    jetton_master_address tonaddr,
    response_destination  tonaddr,
    custom_payload        tonbytes,
    forward_ton_amount    numeric(38,0),
    forward_payload       tonbytes,
    trace_id              tonhash,
    primary key (tx_hash, tx_lt, mc_seqno)
) partition by range (mc_seqno);
create table jetton_transfers_default partition of jetton_transfers default;

create table traces
(
    trace_id             tonhash not null,
    root_account         tonaddr not null,
    external_hash        tonhash,
    external_hash_norm   tonhash,
    mc_seqno_start       integer not null,
    mc_seqno_end         integer not null,
    start_lt             bigint not null,
    start_utime          bigint not null,
    end_lt               bigint not null,
    end_utime            bigint not null,
    msg_count              bigint not null,
    tx_count               bigint not null,
    primary key (trace_id, mc_seqno_end)
) partition by range (mc_seqno_end);
create table traces_default partition of traces default;

create table actions
(
    trace_id                              tonhash not null,
    action_id                             tonhash not null,
    start_lt                              bigint not null,
    end_lt                                bigint not null,
    start_utime                           bigint not null,
    end_utime                             bigint not null,
    source                                tonaddr,
    source_secondary                      tonaddr,
    destination                           tonaddr,
    destination_secondary                 tonaddr,
    asset                                 tonaddr,
    asset_secondary                       tonaddr,
    asset2                                tonaddr,
    asset2_secondary                      tonaddr,
    opcode                                bigint,
    tx_hashes                             tonhash[] not null,
    accounts                              tonaddr[] not null,
    type                                  varchar not null,
    value                                 numeric(78,0),
    amount                                numeric(78,0),
    success                               boolean not null default true,
    trace_end_lt                          bigint not null,
    trace_external_hash                   tonhash,
    trace_external_hash_norm              tonhash,
    trace_end_utime                       bigint not null,
    mc_seqno_end                          integer,
    trace_mc_seqno_end                    integer not null,
    parent_action_id                      tonhash,
    ancestor_type                         varchar[] default '{}',
    -- To save space, an empty extra currency map is stored as NULL.
    value_extra_currencies                jsonb,
    payload                               bytea not null,
    primary key (trace_id, action_id, trace_mc_seqno_end)
) partition by range (trace_mc_seqno_end);
create table actions_default partition of actions default;

create table action_accounts
(
    trace_end_lt       bigint  not null,
    action_end_lt      bigint  not null,
    trace_end_utime    bigint not null,
    action_end_utime   bigint not null,
    trace_mc_seqno_end integer not null,
    action_id          tonhash not null,
    trace_id           tonhash not null,
    account            tonaddr not null,
    type               varchar not null,
    is_trace_initiator boolean not null,
    primary key (account, trace_end_lt, trace_id, action_end_lt, action_id, trace_mc_seqno_end)
) partition by range (trace_mc_seqno_end);
create table action_accounts_default partition of action_accounts default;

create table nominator_pool_events
(
    tx_hash                 tonhash not null,
    tx_lt                   bigint  not null,
    tx_now                  bigint not null,
    mc_seqno                integer not null,
    trace_id                tonhash,
    pool_address            tonaddr not null,
    nominator_address       tonaddr not null,
    event_index             integer not null,
    event_type              varchar not null,
    amount                  numeric(38,0) not null,
    balance_delta           numeric(38,0) not null,
    pending_balance_delta   numeric(38,0) not null,
    balance_before          numeric(38,0) not null,
    balance_after           numeric(38,0) not null,
    pending_balance_before  numeric(38,0) not null,
    pending_balance_after   numeric(38,0) not null,
    withdraw_request_before boolean not null,
    withdraw_request_after  boolean not null,
    primary key (tx_hash, tx_lt, event_index, mc_seqno)
)
    partition by range (mc_seqno);
create table nominator_pool_events_default partition of nominator_pool_events default;

create table nominator_pool_validator_events
(
    tx_hash                tonhash not null,
    tx_lt                  bigint  not null,
    tx_now                 bigint not null,
    mc_seqno               integer not null,
    pool_address           tonaddr not null,
    validator_address      tonaddr not null,
    event_type             varchar not null,
    amount                 numeric(38,0) not null,
    balance_delta          numeric(38,0) not null,
    balance_before         numeric(38,0) not null,
    balance_after          numeric(38,0) not null,
    query_id               numeric(20,0),
    cycle_start            bigint,
    validator_reward_share integer not null,
    primary key (tx_hash, tx_lt, mc_seqno)
)
    partition by range (mc_seqno);
create table nominator_pool_validator_events_default partition of nominator_pool_validator_events default;

create table validator_events
(
    tx_hash                  tonhash not null,
    tx_lt                    bigint  not null,
    tx_now                   bigint not null,
    mc_seqno                 integer not null,
    event_type               varchar not null,
    stake_holder_address     tonaddr not null,
    validator_pubkey         tonhash,
    adnl_addr                tonhash,
    election_id              bigint,
    query_id                 numeric(20,0),
    amount                   numeric(38,0) not null,
    reason                   integer,
    primary key (tx_hash, tx_lt, mc_seqno)
)
    partition by range (mc_seqno);
create table validator_events_default partition of validator_events default;

create table validator_elections
(
    election_id     bigint not null primary key,
    elect_close     bigint not null,
    min_stake       numeric(38,0) not null,
    total_stake     numeric(38,0) not null,
    failed          boolean not null,
    finished        boolean not null,
    source_mc_seqno integer not null
);

create table validator_election_participants
(
    election_id          bigint not null,
    validator_pubkey     tonhash not null,
    stake                numeric(38,0) not null,
    max_factor           bigint not null,
    stake_holder_address tonaddr not null,
    adnl_addr            tonhash not null,
    source_mc_seqno      integer not null,
    primary key (election_id, validator_pubkey, stake_holder_address)
);

create table validator_cycles
(
    election_id             bigint,
    utime_since             bigint not null,
    utime_until             bigint not null,
    total                   integer not null,
    main                    integer not null,
    total_weight            numeric(20,0) not null,
    total_stake             numeric(38,0),
    source_mc_seqno         integer not null,
    validators_elected_for  bigint not null,
    elections_start_before  bigint not null,
    elections_end_before    bigint not null,
    stake_held_for          bigint not null,
    max_validators          integer not null,
    max_main_validators     integer not null,
    min_validators          integer not null,
    min_stake               numeric(38,0) not null,
    max_stake               numeric(38,0) not null,
    min_total_stake         numeric(38,0) not null,
    max_stake_factor        bigint not null,
    primary key (utime_since)
);

create table validator_cycle_members
(
    utime_since         bigint not null,
    validator_index     integer not null,
    validator_pubkey    tonhash not null,
    adnl_addr           tonhash not null,
    weight              numeric(20,0) not null,
    stake               numeric(38,0),
    source_mc_seqno     integer not null,
    primary key (utime_since, validator_index)
);

create table validator_complaints
(
    election_id          bigint not null,
    complaint_hash       tonhash not null,
    validator_pubkey     tonhash not null,
    adnl_addr            tonhash,
    description_boc      tonbytes not null,
    created_at           bigint not null,
    severity             bigint not null,
    reward_address       tonaddr not null,
    paid                 numeric(38,0) not null,
    suggested_fine       numeric(38,0) not null,
    suggested_fine_part  bigint not null,
    voted_validators     jsonb not null default '[]'::jsonb,
    vset_id              tonhash not null,
    weight_remaining     bigint not null,
    approved_percent     double precision not null,
    is_passed            boolean not null,
    source_mc_seqno      integer not null,
    primary key (election_id, complaint_hash)
);

create table _classifier_tasks
(
    id               serial primary key,
    mc_seqno         integer,
    trace_id         tonhash,
    trace_sort_seqno integer,
    claimed_at       timestamptz,
    start_after      timestamptz,
    check (num_nonnulls(mc_seqno, trace_id) = 1),
    check (trace_id is not null or trace_sort_seqno is null)
);

create table _classifier_failed_traces
(
    id       serial,
    trace_id tonhash,
    broken   boolean,
    error    varchar
);

create table _ton_indexer_leader
(
    id               integer primary key check (id = 1),
    leader_worker_id varchar     not null,
    last_heartbeat   timestamptz not null,
    started_at       timestamptz not null
);
insert into _ton_indexer_leader (id, leader_worker_id, last_heartbeat, started_at)
values (1, 'none', NOW() - INTERVAL '1 hour', NOW() - INTERVAL '1 hour')
on conflict (id) do nothing;

create table _ton_indexer_progress
(
    id                 integer primary key check (id = 1),
    finalized_mc_seqno integer     not null check (finalized_mc_seqno >= 0),
    updated_at         timestamptz not null default now()
);

-- Retained with the full auction history even after the hot blocks expire.
create table dns_auction_events
(
    tx_hash          tonhash primary key,
    tx_lt            bigint not null,
    tx_now           bigint not null,
    mc_seqno         integer not null,
    nft_item_address tonaddr not null,
    claimed          boolean not null,
    released         boolean not null,
    bidder           tonaddr,
    bid_amount       numeric(38,0),
    opens            text,
    auction_end_time bigint,
    outbid_address   tonaddr,
    refund_amount    numeric(38,0),
    check ((bidder is null) = (bid_amount is null)),
    check ((outbid_address is null) = (refund_amount is null))
);

create table pq_key_publications
(
    msg_hash               tonhash primary key,
    wallet                 tonaddr not null,
    network_global_id      integer not null,
    created_at             bigint not null,
    created_lt             bigint not null,
    mc_seqno               integer not null,
    ml_dsa_44_hash         bytea not null check (octet_length(ml_dsa_44_hash) = 64),
    slh_dsa_sha2_192s_hash bytea not null check (octet_length(slh_dsa_sha2_192s_hash) = 64)
);
