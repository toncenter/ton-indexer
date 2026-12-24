-- Relevant source schema based on ton-index-postgres/src/schema.
-- Full transaction/message/state columns, enums, partitioning and real pgton.
CREATE EXTENSION pgton WITH SCHEMA public VERSION '1.0';

create type account_status_type as enum ('uninit', 'frozen', 'active', 'nonexist');

create type blockid as (workchain integer, shard bigint, seqno integer);

create type descr_type as enum ('ord', 'storage', 'tick_tock', 'split_prepare', 'split_install', 'merge_prepare', 'merge_install');

create type bounce_type as enum ('negfunds', 'nofunds', 'ok');

create type msg_direction as enum ('out', 'in');

create type skipped_reason_type as enum ('no_state', 'bad_state', 'no_gas', 'suspended');

create type status_change_type as enum ('unchanged', 'frozen', 'deleted');

create table if not exists blocks
(
    workchain                 integer not null,
    shard                     bigint  not null,
    seqno                     integer not null,
    root_hash                 tonhash,
    file_hash                 tonhash,
    mc_block_seqno            integer not null,
    global_id                 integer,
    version                   integer,
    after_merge               boolean,
    before_split              boolean,
    after_split               boolean,
    want_merge                boolean,
    want_split                boolean,
    key_block                 boolean,
    vert_seqno_incr           boolean,
    flags                     integer,
    gen_utime                 bigint,
    start_lt                  bigint,
    end_lt                    bigint,
    validator_list_hash_short integer,
    gen_catchain_seqno        integer,
    min_ref_mc_seqno          integer,
    prev_key_block_seqno      integer,
    vert_seqno                integer,
    master_ref_seqno          integer,
    rand_seed                 tonhash,
    created_by                tonhash,
    tx_count                  integer,
    prev_blocks               blockid[],
    primary key (workchain, shard, seqno, mc_block_seqno)
) partition by range (mc_block_seqno);

create table blocks_default partition of blocks default;

create table if not exists transactions
(
    account                      tonaddr not null,
    hash                         tonhash not null,
    lt                           bigint  not null,
    block_workchain              integer,
    block_shard                  bigint,
    block_seqno                  integer,
    mc_block_seqno               integer not null,
    trace_id                     tonhash,
    prev_trans_hash              tonhash,
    prev_trans_lt                bigint,
    now                          bigint,
    orig_status                  account_status_type,
    end_status                   account_status_type,
    total_fees                   numeric(38,0),
    total_fees_extra_currencies  jsonb,
    -- Only the hash is guaranteed for intermediate states.
    account_state_hash_before                     tonhash not null,
    account_state_balance_before                  numeric(38,0),
    account_state_balance_extra_currencies_before jsonb,
    account_state_status_before                   account_status_type,
    account_state_frozen_hash_before              tonhash,
    account_state_data_hash_before                tonhash,
    account_state_code_hash_before                tonhash,
    account_state_hash_after                      tonhash not null,
    account_state_balance_after                   numeric(38,0),
    account_state_balance_extra_currencies_after  jsonb,
    account_state_status_after                    account_status_type,
    account_state_frozen_hash_after               tonhash,
    account_state_data_hash_after                 tonhash,
    account_state_code_hash_after                 tonhash,
    descr                        descr_type,
    aborted                      boolean,
    destroyed                    boolean,
    credit_first                 boolean,
    is_tock                      boolean,
    installed                    boolean,
    storage_fees_collected       numeric(38,0),
    storage_fees_due             numeric(38,0),
    storage_status_change        status_change_type,
    credit_due_fees_collected    numeric(38,0),
    credit                       numeric(38,0),
    credit_extra_currencies      jsonb,
    compute_skipped              boolean,
    skipped_reason               skipped_reason_type,
    compute_success              boolean,
    compute_msg_state_used       boolean,
    compute_account_activated    boolean,
    compute_gas_fees             numeric(38,0),
    compute_gas_used             bigint,
    compute_gas_limit            bigint,
    compute_gas_credit           bigint,
    compute_mode                 smallint,
    compute_exit_code            integer,
    compute_exit_arg             integer,
    compute_vm_steps             bigint,
    compute_vm_init_state_hash   tonhash,
    compute_vm_final_state_hash  tonhash,
    action_success               boolean,
    action_valid                 boolean,
    action_no_funds              boolean,
    action_status_change         status_change_type,
    action_total_fwd_fees        numeric(38,0),
    action_total_action_fees     numeric(38,0),
    action_result_code           int,
    action_result_arg            int,
    action_tot_actions           int,
    action_spec_actions          int,
    action_skipped_actions       int,
    action_msgs_created          int,
    action_action_list_hash      tonhash,
    action_tot_msg_size_cells    bigint,
    action_tot_msg_size_bits     bigint,
    bounce                       bounce_type,
    bounce_msg_size_cells        bigint,
    bounce_msg_size_bits         bigint,
    bounce_req_fwd_fees          numeric(38,0),
    bounce_msg_fees              numeric(38,0),
    bounce_fwd_fees              numeric(38,0),
    split_info_cur_shard_pfx_len int,
    split_info_acc_split_depth   int,
    split_info_this_addr         tonhash,
    split_info_sibling_addr      tonhash,
    primary key (hash, lt, mc_block_seqno)
) partition by range (mc_block_seqno);

create table transactions_default partition of transactions default;

create table if not exists messages
(
    tx_hash                tonhash,
    tx_lt                  bigint,
    mc_seqno               integer not null,
    msg_hash               tonhash,
    msg_hash_norm          tonhash,
    direction              msg_direction,
    trace_id               tonhash,
    source                 tonaddr,
    destination            tonaddr,
    value                  numeric(38,0),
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
    body_hash              tonhash,
    init_state_hash        tonhash,
    primary key (tx_hash, tx_lt, msg_hash, direction, mc_seqno)
) partition by range (mc_seqno);

create table messages_default partition of messages default;

create table if not exists message_contents
(
    hash tonhash not null primary key,
    body tonbytes
);

CREATE INDEX ON transactions(mc_block_seqno,lt);

CREATE INDEX ON messages(msg_hash);

CREATE INDEX ON blocks(start_lt);

CREATE TABLE _ton_indexer_progress(id integer PRIMARY KEY,finalized_mc_seqno integer NOT NULL);

CREATE TABLE ton_db_version(id integer PRIMARY KEY, major integer, minor integer, patch integer, role text);
CREATE TABLE _ton_state_watermark(id integer PRIMARY KEY, value integer NOT NULL, writer_epoch uuid NOT NULL);
INSERT INTO ton_db_version VALUES (1,1,4,0,'standalone');
INSERT INTO _ton_indexer_progress VALUES (1,103);
INSERT INTO _ton_state_watermark VALUES (1,103,gen_random_uuid());

INSERT INTO blocks(workchain,shard,seqno,mc_block_seqno) SELECT -1,-9223372036854775808,n,n FROM generate_series(100,103) n;

-- Synthetic tie-break fixtures. Distinct identities with deliberately awkward base64 ordering.
INSERT INTO transactions(account,hash,lt,block_workchain,block_shard,block_seqno,mc_block_seqno,
prev_trans_hash,prev_trans_lt,now,orig_status,end_status,total_fees,account_state_hash_before,account_state_hash_after,descr)
SELECT ('0:'||repeat('00',32))::tonaddr,
encode(decode(lpad(to_hex(prefix),2,'0')||lpad(to_hex(mc),8,'0')||lpad(to_hex(lt),16,'0')||repeat('00',19),'hex'),'base64')::tonhash,
lt,0,-9223372036854775808,mc,mc,encode(decode(repeat('00',32),'hex'),'base64')::tonhash,
0,0,'active','active',0,encode(decode(repeat('00',32),'hex'),'base64')::tonhash,
encode(decode(repeat('00',32),'hex'),'base64')::tonhash,'tick_tock'
FROM (VALUES (100,1000::bigint,0),(100,1000,1),(100,1000,208),(100,1000,255),
(100,1001,0),(101,0,255),(103,9223372036854775807,255)) v(mc,lt,prefix);

create table if not exists jetton_wallets
(
    id                  bigserial not null,
    address             tonaddr   not null primary key,
    balance             numeric,
    owner               tonaddr,
    jetton              tonaddr,
    last_transaction_lt bigint,
    code_hash           tonhash,
    data_hash           tonhash
) with (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.03);
create table if not exists jetton_transfers
(
    tx_hash               tonhash not null,
    tx_lt                 bigint  not null,
    tx_now                bigint not null,
    tx_aborted            boolean not null,
    mc_seqno              integer not null,
    query_id              numeric,
    amount                numeric,
    source                tonaddr,
    destination           tonaddr,
    jetton_wallet_address tonaddr,
    jetton_master_address tonaddr,
    response_destination  tonaddr,
    custom_payload        tonbytes,
    forward_ton_amount    numeric,
    forward_payload       tonbytes,
    trace_id              tonhash,
    primary key (tx_hash, tx_lt, mc_seqno)
) partition by range (mc_seqno);
create table jetton_transfers_default partition of jetton_transfers default;

-- Dedicated RO role as a second barrier in addition to session settings.
CREATE ROLE webhook_reader LOGIN PASSWORD 'fixture-reader';
GRANT CONNECT ON DATABASE source TO webhook_reader;
GRANT USAGE ON SCHEMA public TO webhook_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO webhook_reader;
