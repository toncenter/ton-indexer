#include "InsertManagerClickhouse.h"
#include "GramstatStorage.h"
#include "TokenStatesStorage.h"
#include "ValidatorRoundResultsStorage.h"
#include "ValidatorStorage.h"

#include "td/utils/StringBuilder.h"
#include "clickhouse/client.h"
#include "clickhouse/columns/decimal.h"
#include "clickhouse/columns/nullable.h"
#include "clickhouse/columns/numeric.h"
#include "clickhouse/types/types.h"

#include "convert-utils.h"
#include "SnapshotWriter.h"

#include <algorithm>
#include <stdexcept>


class InsertBatchClickhouse: public td::actor::Actor {
public:
    InsertBatchClickhouse(clickhouse::ClientOptions client_options, std::string dex_snapshots_database,
                          std::vector<InsertTaskStruct> insert_tasks,
                          td::Promise<InsertManagerInterface::InsertResult> promise, bool collect_gramstat, std::string gramstat_db)
      : client_options_(std::move(client_options)), dex_snapshots_database_(std::move(dex_snapshots_database)),
        insert_tasks_(std::move(insert_tasks)), promise_(std::move(promise)),
        collect_gramstat_(collect_gramstat), gramstat_db_(std::move(gramstat_db)) {}

    void start_up() override;
private:
    clickhouse::ClientOptions client_options_;
    std::string dex_snapshots_database_;
    std::vector<InsertTaskStruct> insert_tasks_;
    td::Promise<InsertManagerInterface::InsertResult> promise_;
    bool collect_gramstat_;
    std::string gramstat_db_;

    void insert_jettons(clickhouse::Client& client);
    void insert_nfts(clickhouse::Client& client);
    void insert_transactions(clickhouse::Client& client);
    void insert_messages(clickhouse::Client& client);
    void insert_account_states(clickhouse::Client& client);
    void insert_shard_state(clickhouse::Client& client);
    void insert_blocks(clickhouse::Client& client);
    void insert_deployments(clickhouse::Client& client);
    void insert_account_deltas(clickhouse::Client& client);
    void insert_dex_pool_snapshots(clickhouse::Client& client);
};

void InsertManagerClickhouse::start_up() {
    LOG(INFO) << "Clickhouse start_up";
    try {
        {
            clickhouse::ClientOptions default_options;
            default_options.SetHost(credential_.host);
            default_options.SetPort(credential_.port);
            default_options.SetUser(credential_.user);
            default_options.SetPassword(credential_.password);
            default_options.SetDefaultDatabase("default");

            clickhouse::Client client(default_options);
            td::StringBuilder builder;
            builder << "CREATE DATABASE IF NOT EXISTS " << credential_.dbname << ";";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Database " << credential_.dbname << " created";
        }
        auto options = credential_.get_clickhouse_options();
        clickhouse::Client client(options);
        if (collect_gramstat_) {
            for (const auto& query : gramstat::schema_queries(gramstat_db_)) client.Execute(query);
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS blocks ("
                    << "workchain Int32, "
                    << "shard Int64, "
                    << "seqno Int32, "
                    << "root_hash FixedString(44), "
                    << "file_hash FixedString(44), "
                    << "mc_block_seqno Int32, "
                    << "global_id Int32, "
                    << "version Int32, "
                    << "after_merge Bool, "
                    << "before_split Bool, "
                    << "after_split Bool, "
                    << "want_merge Bool, "
                    << "want_split Bool, "
                    << "key_block Bool, "
                    << "vert_seqno_incr Bool, "
                    << "flags Int32, "
                    << "gen_utime Int32, "
                    << "start_lt UInt64, "
                    << "end_lt UInt64, "
                    << "validator_list_hash_short Int32, "
                    << "gen_catchain_seqno Int32, "
                    << "min_ref_mc_seqno Int32, "
                    << "prev_key_block_seqno Int32, "
                    << "vert_seqno Int32, "
                    << "master_ref_seqno Nullable(Int32), "
                    << "rand_seed FixedString(44), "
                    << "created_by FixedString(44), "
                    << "prev_blocks Array(Tuple(Int32, Int64, Int32)), "
                    << "shards Array(Tuple(Int32, Int64, Int32)), "
                    << "transaction_count Int32, "
                    << "transaction_fees Nullable(Decimal(38, 0)), "
                    << "import_fees Nullable(Decimal(38, 0)), "
                    << "created Nullable(Decimal(38, 0)), "
                    << "burned Nullable(Decimal(38, 0)), "
                    << "global_balance Nullable(Decimal(38, 0)), "
                    << "out_msg_queue_size Nullable(UInt64)"
                    << ") ENGINE ReplacingMergeTree PRIMARY KEY(workchain, shard, seqno) ORDER BY (workchain, shard, seqno);\n";
            client.Execute(builder.as_cslice().str());
            // Existing rows remain NULL until explicitly replayed with --force.
            client.Execute("ALTER TABLE blocks "
                           "ADD COLUMN IF NOT EXISTS transaction_fees Nullable(Decimal(38, 0)), "
                           "ADD COLUMN IF NOT EXISTS import_fees Nullable(Decimal(38, 0)), "
                           "ADD COLUMN IF NOT EXISTS created Nullable(Decimal(38, 0)), "
                           "ADD COLUMN IF NOT EXISTS burned Nullable(Decimal(38, 0)), "
                           "ADD COLUMN IF NOT EXISTS global_balance Nullable(Decimal(38, 0)), "
                           "ADD COLUMN IF NOT EXISTS out_msg_queue_size Nullable(UInt64)");
            LOG(INFO) << "Table blocks created";
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS shard_state ("
                    << "mc_seqno Int32, "
                    << "mc_block_start_lt UInt64,"
                    << "mc_block_gen_utime Int32,"
                    << "workchain Int32, "
                    << "shard Int64, "
                    << "seqno Int32"
                    << ") ENGINE ReplacingMergeTree PRIMARY KEY(mc_seqno, workchain, shard, seqno) ORDER BY (mc_seqno, workchain, shard, seqno);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table blocks created";
        }
        {
            td::StringBuilder builder;    
            builder << "CREATE TABLE IF NOT EXISTS transactions ("
                    << "hash FixedString(44), "
                    << "lt UInt64, "
                    << "trace_id FixedString(44), "
                    << "account String, "
                    << "prev_hash FixedString(44), "
                    << "prev_lt UInt64, "
                    << "now UInt32, "
                    << "orig_status Enum('uninit' = 0, 'frozen' = 1, 'active' = 2, 'nonexist' = 3), "
                    << "end_status Enum('uninit' = 0, 'frozen' = 1, 'active' = 2, 'nonexist' = 3), "
                    << "total_fees UInt64, "
                    << "account_state_hash_before FixedString(44), "
                    << "account_state_hash_after FixedString(44), "
                    << "account_state_timestamp Nullable(UInt32), "
                    << "account_state_balance Nullable(UInt64), "
                    << "account_state_frozen_hash Nullable(FixedString(44)), "
                    << "account_state_code_hash Nullable(FixedString(44)), "
                    << "account_state_data_hash Nullable(FixedString(44)), "
                    << "account_state_last_trans_lt Nullable(UInt64), "
                    << "block_workchain Int32, "
                    << "block_shard Int64, "
                    << "block_seqno Int32, "
                    << "mc_block_seqno Int32, "
                    // flattened description
                    << "descr Enum('ord' = 0, 'storage' = 1, 'tick_tock' = 2, 'split_prepare' = 4, 'split_install' = 5, 'merge_prepare' = 6, 'merge_install' = 7), "

                    << "aborted Nullable(Bool), "
                    << "destroyed Nullable(Bool), "
                    << "ord__credit_first Nullable(Bool), "
                    << "tick_tock__is_tock Nullable(Bool), "
                    << "split_install__installed Nullable(Bool), "

                    << "storage_ph__storage_fees_collected Nullable(UInt64), "
                    << "storage_ph__storage_fees_due Nullable(UInt64), "
                    << "storage_ph__status_change Nullable( Enum('acst_unchanged' = 0, 'acst_frozen' = 2, 'acst_deleted' = 3) ), "

                    << "credit_ph__due_fees_collected Nullable(UInt64), "
                    << "credit_ph__credit Nullable(UInt64), "

                    << "compute_ph Nullable(Enum('skipped' = 0, 'vm' = 1)), "
                    << "compute_ph__skipped__reason Nullable(Enum('cskip_no_state' = 0, 'cskip_bad_state' = 1, 'cskip_no_gas' = 2, 'cskip_suspended' = 5)), "
                    << "compute_ph__vm__success Nullable(Bool), "
                    << "compute_ph__vm__msg_state_used Nullable(Bool), "
                    << "compute_ph__vm__account_activated Nullable(Bool), "
                    << "compute_ph__vm__gas_fees Nullable(UInt64), "
                    << "compute_ph__vm__gas_used Nullable(UInt64), "
                    << "compute_ph__vm__gas_limit Nullable(UInt64), "
                    << "compute_ph__vm__gas_credit Nullable(UInt64), "
                    << "compute_ph__vm__mode Nullable(Int8), "
                    << "compute_ph__vm__exit_code Nullable(Int32), "
                    << "compute_ph__vm__exit_arg Nullable(Int32), "
                    << "compute_ph__vm__vm_steps Nullable(UInt32), "
                    << "compute_ph__vm__vm_init_state_hash Nullable(FixedString(44)), "
                    << "compute_ph__vm__vm_final_state_hash Nullable(FixedString(44)), "

                    << "action__success Nullable(Bool), "
                    << "action__valid Nullable(Bool), "
                    << "action__no_funds Nullable(Bool), "
                    << "action__status_change Nullable(Enum('acst_unchanged' = 0, 'acst_frozen' = 2, 'acst_deleted' = 3)), "
                    << "action__total_fwd_fees Nullable(UInt64), "
                    << "action__total_action_fees Nullable(UInt64), "
                    << "action__result_code Nullable(Int32), "
                    << "action__result_arg Nullable(Int32), "
                    << "action__tot_actions Nullable(UInt16), "
                    << "action__spec_actions Nullable(UInt16), "
                    << "action__skipped_actions Nullable(UInt16), "
                    << "action__msgs_created Nullable(UInt16), "
                    << "action__action_list_hash Nullable(FixedString(44)), "
                    << "action__tot_msg_size__cells Nullable(UInt64), "
                    << "action__tot_msg_size__bits Nullable(UInt64), "

                    << "bounce Nullable(Enum('negfunds' = 0, 'nofunds' = 1, 'ok' = 2)), "
                    << "bounce__msg_size__cells Nullable(UInt64), "
                    << "bounce__msg_size__bits Nullable(UInt64), "
                    << "bounce__no_funds__req_fwd_fees Nullable(UInt64), "
                    << "bounce__ok__msg_fees Nullable(UInt64), "
                    << "bounce__ok__fwd_fees Nullable(UInt64), "

                    << "split_info__cur_shard_pfx_len Nullable(UInt8), "
                    << "split_info__acc_split_depth Nullable(UInt8), "
                    << "split_info__this_addr Nullable(String), "
                    << "split_info__sibling_addr Nullable(String)"
                    << ") ENGINE ReplacingMergeTree PRIMARY KEY (lt, account, hash) ORDER BY (lt, account, hash);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table transactions created";
        }
        {
            td::StringBuilder builder;    
            builder << "CREATE TABLE IF NOT EXISTS messages ("
                    << "tx_hash FixedString(44), "
                    << "tx_lt UInt64, "
                    << "tx_trace_id FixedString(44), "
                    << "tx_account String, "
                    << "tx_now UInt32, "
                    << "block_workchain Int32, "
                    << "block_shard Int64, "
                    << "block_seqno Int32, "
                    << "mc_block_seqno Int32, "
                    << "direction Enum('in' = 0, 'out' = 1), "
                    << "hash FixedString(44), "
                    << "hash_norm Nullable(FixedString(44)), "
                    << "source Nullable(String), "
                    << "destination Nullable(String), "
                    << "value Nullable(UInt64), "
                    << "fwd_fee Nullable(UInt64), "
                    << "ihr_fee Nullable(UInt64), "
                    << "created_lt Nullable(UInt64), "
                    << "created_at Nullable(UInt32), "
                    << "opcode Nullable(Int32), "
                    << "ihr_disabled Nullable(Bool), "
                    << "bounce Nullable(Bool), "
                    << "bounced Nullable(Bool), "
                    << "import_fee Nullable(UInt64), "
                    << "body_hash FixedString(44), "
                    << "init_state_hash Nullable(FixedString(44))"
                    << ") ENGINE ReplacingMergeTree PRIMARY KEY (tx_lt, tx_account, tx_hash, direction, hash) ORDER BY (tx_lt, tx_account, tx_hash, direction, hash);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table messages created";
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS account_states ("
                    << "hash FixedString(44), "
                    << "account String, "
                    << "timestamp UInt32, "
                    << "balance UInt64, "
                    << "account_status Enum('uninit' = 0, 'frozen' = 1, 'active' = 2, 'nonexist' = 3),"
                    << "frozen_hash Nullable(FixedString(44)), "
                    << "code_hash Nullable(FixedString(44)), "
                    << "data_hash Nullable(FixedString(44)), "
                    << "last_trans_lt UInt64"
                    << ") ENGINE ReplacingMergeTree PRIMARY KEY(timestamp, account, hash) ORDER BY (timestamp, account, hash);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table account_states created";
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS latest_account_states ("
                    << "account String, "
                    << "hash FixedString(44), "
                    << "timestamp UInt32, "
                    << "balance UInt64, "
                    << "account_status Enum('uninit' = 0, 'frozen' = 1, 'active' = 2, 'nonexist' = 3),"
                    << "frozen_hash Nullable(FixedString(44)), "
                    << "code_hash Nullable(FixedString(44)), "
                    << "code_boc Nullable(String), "
                    << "data_hash Nullable(FixedString(44)), "
                    << "data_boc Nullable(String), "
                    << "last_trans_lt UInt64"
                    << ") ENGINE ReplacingMergeTree(timestamp) PRIMARY KEY(account) ORDER BY (account);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table latest_account_states created";
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS nft_collections ("
                    << "address String,"
                    << "next_item_index Nullable(String),"
                    << "owner_address Nullable(String),"
                    << "collection_content Map(String, String),"
                    << "code_hash FixedString(44),"
                    << "data_hash FixedString(44),"
                    << "last_transaction_lt UInt64,"
                    << "last_transaction_now UInt32"
                    << ") ENGINE ReplacingMergeTree(last_transaction_lt) PRIMARY KEY(address) ORDER BY (address);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table nft_collections created";
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS nft_items ("
                    << "address String,"
                    << "init UInt8,"
                    << "nft_index String,"
                    << "collection_address String,"
                    << "owner_address String,"
                    << "content Map(String, String),"
                    << "last_transaction_lt UInt64,"
                    << "last_transaction_now UInt32,"
                    << "code_hash FixedString(44),"
                    << "data_hash FixedString(44)"
                    << ") ENGINE ReplacingMergeTree(last_transaction_lt) PRIMARY KEY(collection_address, nft_index) ORDER BY (collection_address, nft_index);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table nft_items created";
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS nft_transfers ("
                    << "transaction_hash FixedString(44),"
                    << "transaction_lt UInt64,"
                    << "transaction_now UInt32,"
                    << "transaction_aborted UInt8,"
                    << "query_id UInt64,"
                    << "nft_item String,"
                    << "nft_item_index String,"
                    << "nft_collection Nullable(String),"
                    << "old_owner Nullable(String),"
                    << "new_owner Nullable(String),"
                    << "response_destination String,"
                    << "custom_payload Nullable(String),"
                    << "forward_amount Nullable(String),"
                    << "forward_payload Nullable(String),"
                    << "trace_id FixedString(44),"
                    << "mc_seqno Int32"
                    << ") ENGINE ReplacingMergeTree(transaction_lt) PRIMARY KEY(mc_seqno, transaction_lt, nft_item_index) ORDER BY (mc_seqno, transaction_lt, nft_item_index);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table nft_transfers created";
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS jetton_masters ("
                    << "address String,"
                    << "total_supply String,"
                    << "mintable UInt8,"
                    << "admin_address Nullable(String),"
                    << "jetton_content Map(String, String),"
                    << "jetton_wallet_code_hash FixedString(44),"
                    << "code_hash FixedString(44),"
                    << "data_hash FixedString(44),"
                    << "last_transaction_lt UInt64,"
                    << "last_transaction_now UInt32"
                    << ") ENGINE ReplacingMergeTree(last_transaction_lt) PRIMARY KEY(address) ORDER BY (address);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table jetton_masters created";
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS jetton_wallets ("
                    << "address String,"
                    << "balance String,"
                    << "owner String,"
                    << "jetton String,"
                    << "last_transaction_lt UInt64,"
                    << "last_transaction_now UInt32,"
                    << "code_hash FixedString(44),"
                    << "data_hash FixedString(44)"
                    << ") ENGINE ReplacingMergeTree(last_transaction_lt) PRIMARY KEY(jetton, address) ORDER BY (jetton, address);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table jetton_wallets created";
            client.Execute(jetton_history::CREATE_STATES);
            client.Execute(nft_history::CREATE_STATES);
            client.Execute(elector::clickhouse_storage::SCHEMA_SQL);
            for (const auto& query : validator_storage::schema_queries()) client.Execute(query);
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS jetton_transfers ("
                    << "transaction_hash FixedString(44),"
                    << "transaction_lt UInt64,"
                    << "transaction_now UInt32,"
                    << "transaction_aborted UInt8,"
                    << "query_id UInt64,"
                    << "amount String,"
                    << "source String,"
                    << "destination String,"
                    << "jetton_wallet String,"
                    << "jetton_master String,"
                    << "response_destination String,"
                    << "custom_payload Nullable(String),"
                    << "forward_ton_amount Nullable(String),"
                    << "forward_payload Nullable(String),"
                    << "trace_id FixedString(44),"
                    << "mc_seqno Int32"
                    << ") ENGINE ReplacingMergeTree(transaction_lt) PRIMARY KEY(jetton_wallet, transaction_lt, transaction_hash) ORDER BY (jetton_wallet, transaction_lt, transaction_hash);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table jetton_transfers created";
        }
        {
            td::StringBuilder builder;
            builder << "CREATE TABLE IF NOT EXISTS jetton_burns ("
                    << "transaction_hash FixedString(44),"
                    << "transaction_lt UInt64,"
                    << "transaction_now UInt32,"
                    << "transaction_aborted UInt8,"
                    << "query_id UInt64,"
                    << "owner String,"
                    << "jetton_wallet String,"
                    << "jetton_master String,"
                    << "amount String,"
                    << "response_destination String,"
                    << "custom_payload Nullable(String),"
                    << "trace_id FixedString(44),"
                    << "mc_seqno Int32"
                    << ") ENGINE ReplacingMergeTree(transaction_lt) PRIMARY KEY(jetton_wallet, transaction_lt, transaction_hash) ORDER BY (jetton_wallet, transaction_lt, transaction_hash);\n";
            client.Execute(builder.as_cslice().str());
            LOG(INFO) << "Table jetton_burns created";
        }
        
        LOG(INFO) << "Clickhouse start_up finished";
    } catch (const std::exception& e) {
        LOG(FATAL) << "Clickhouse start_up error: " << e.what();
        std::_Exit(2);
    }

    alarm_timestamp() = td::Timestamp::in(1.0);
}

void InsertManagerClickhouse::create_insert_actor(std::vector<InsertTaskStruct> insert_tasks,
                                                  td::Promise<InsertManagerInterface::InsertResult> promise) {
    td::actor::create_actor<InsertBatchClickhouse>("insert_batch_clickhouse", credential_.get_clickhouse_options(), dex_snapshots_database_,
                                                std::move(insert_tasks), std::move(promise), collect_gramstat_, gramstat_db_).release();
}

void InsertManagerClickhouse::get_existing_seqnos(td::Promise<std::vector<std::uint32_t>> promise, std::int32_t from_seqno, std::int32_t to_seqno)
{
    LOG(INFO) << "Clickhouse get_existing_seqnos";
    try {
        auto options = credential_.get_clickhouse_options();
        clickhouse::Client client(options);
        
        std::vector<std::uint32_t> result;
        client.Select(gramstat::completed_seqnos_query(collect_gramstat_, from_seqno, to_seqno, gramstat_db_),
                      [&result](const clickhouse::Block& block) {
            for (size_t i = 0; i < block.GetRowCount(); ++i) {
                result.push_back(block[0]->As<clickhouse::ColumnInt32>()->At(i));
            }
        });
        promise.set_result(std::move(result));
    } catch (std::exception& e) {
       promise.set_error(td::Status::Error(DB_ERROR, PSLICE() << "Failed to fetch existing seqnos: " << e.what()));
    }
    return;
}

void InsertManagerClickhouse::ensure_resume_state_initialized(td::Promise<bool> promise, std::int32_t from_seqno) {
    (void)from_seqno;
    promise.set_result(false);
}

void InsertManagerClickhouse::get_resume_seqno(td::Promise<InsertManagerInterface::ResumeState> promise,
                                               std::int32_t from_seqno, std::int32_t to_seqno) {
    LOG(INFO) << "Clickhouse get_resume_seqno";
    try {
        auto options = credential_.get_clickhouse_options();
        clickhouse::Client client(options);

        std::vector<std::uint32_t> existing_seqnos;
        client.Select(gramstat::completed_seqnos_query(collect_gramstat_, from_seqno, to_seqno, gramstat_db_),
                      [&existing_seqnos](const clickhouse::Block& block) {
            for (size_t i = 0; i < block.GetRowCount(); ++i) {
                existing_seqnos.push_back(block[0]->As<clickhouse::ColumnInt32>()->At(i));
            }
        });

        std::sort(existing_seqnos.begin(), existing_seqnos.end());
        constexpr std::uint32_t first_indexable_mc_seqno = 1;
        std::uint32_t next_seqno = from_seqno >= static_cast<std::int32_t>(first_indexable_mc_seqno)
            ? static_cast<std::uint32_t>(from_seqno)
            : first_indexable_mc_seqno;
        for (auto seqno : existing_seqnos) {
            if (seqno == next_seqno) {
                ++next_seqno;
            } else if (seqno > next_seqno) {
                break;
            }
        }
        promise.set_result(InsertManagerInterface::ResumeState{next_seqno, false, next_seqno, std::nullopt});
    } catch (std::exception& e) {
       promise.set_error(td::Status::Error(DB_ERROR, PSLICE() << "Failed to fetch resume seqno: " << e.what()));
    }
}

void InsertManagerClickhouse::Credential::set_conn_str(const std::string& conn_str) {
  auto pos = conn_str.find("://");
  if (pos == std::string::npos) {
    LOG(FATAL) << "Invalid ClickHouse connection string: missing protocol";
    std::_Exit(2);
  }
  auto protocol = conn_str.substr(0, pos);
  if (protocol != "clickhouse") {
    LOG(FATAL) << "Expected protocol 'clickhouse', got: " << protocol;
    std::_Exit(2);
  }
  auto host_port = conn_str.substr(pos + 3);

  auto pos2 = host_port.find('@');
  if (pos2 != std::string::npos) {
    auto user_pass = host_port.substr(0, pos2);
    auto pos3 = user_pass.find(':');
    if (pos3 != std::string::npos) {
      user = user_pass.substr(0, pos3);
      password = user_pass.substr(pos3 + 1);
    } else {
      user = user_pass;
    }
    host_port = host_port.substr(pos2 + 1);
  }
  auto pos4 = host_port.find('/');
  if (pos4 != std::string::npos) {
    auto db = host_port.substr(pos4 + 1);
    if (!db.empty()) {
        dbname = std::move(db);
    } else {
        dbname = "default";
    }
    host_port = host_port.substr(0, pos4);
  }
  auto pos5 = host_port.find(':');
  if (pos5 != std::string::npos) {
    host = host_port.substr(0, pos5);
    port = std::stoi(host_port.substr(pos5 + 1));
  } else {
      host = std::move(host_port);
  }
  LOG(INFO) << "Clickhouse connection: host=" << host
             << ", port=" << port << ", user=" << user
             << ", dbname=" << dbname;
}

clickhouse::ClientOptions InsertManagerClickhouse::Credential::get_clickhouse_options()
{
    clickhouse::ClientOptions options;
    options.SetHost(host);
    options.SetPort(port);
    options.SetUser(user);
    options.SetPassword(password);
    options.SetDefaultDatabase(dbname);
    return std::move(options);
}

void InsertBatchClickhouse::start_up() {
    try{
        // TODO: Insert more info
        clickhouse::Client client(client_options_);
        insert_transactions(client);
        insert_messages(client);
        insert_account_states(client);
        insert_shard_state(client);
        insert_nfts(client);
        insert_jettons(client);
        account_history::insert_states(client, insert_tasks_);
        elector::clickhouse_storage::insert_round_results(client, insert_tasks_);
        validator_storage::insert(client, insert_tasks_);
        insert_dex_pool_snapshots(client);
        insert_blocks(client);
        if (collect_gramstat_) {
            // Deltas are the completion marker even for MCs with zero deployments.
            insert_deployments(client);
            insert_account_deltas(client);
        }
        
        // all done
        InsertManagerInterface::InsertResult result;
        for(auto& task_ : insert_tasks_) {
            task_.promise_.set_result(result);
        }
        promise_.set_result(result);
    } catch (const std::exception &e) {
        // something failed
        for(auto& task_ : insert_tasks_) {
            task_.promise_.set_error(td::Status::Error(ErrorCode::DB_ERROR, PSLICE() << "Error inserting task to Clickhouse: " << e.what()));
        }
        promise_.set_error(td::Status::Error(ErrorCode::DB_ERROR, PSLICE() << "Error inserting batch to Clickhouse: " << e.what()));
    }
    stop();
}

void InsertBatchClickhouse::insert_deployments(clickhouse::Client& client) {
    std::vector<schema::Deployment> deployments;
    for (const auto& task : insert_tasks_) {
        const auto& events = task.parsed_block_->deployments_;
        if (!events) {
            throw std::runtime_error("Missing deployments in ClickHouse batch");
        }
        for (const auto& event : *events) {
            if (event.mc_seqno != task.mc_seqno_) {
                throw std::runtime_error("Mismatched deployment in ClickHouse batch");
            }
            deployments.push_back(event);
        }
    }
    if (!deployments.empty()) {
        client.Insert(gramstat::table_name(gramstat_db_, "deployments"), gramstat::deployments_block(deployments));
    }
}

void InsertBatchClickhouse::insert_account_deltas(clickhouse::Client& client) {
    std::vector<schema::AccountDeltas> deltas;
    deltas.reserve(insert_tasks_.size());
    for (const auto& task : insert_tasks_) {
        const auto& delta = task.parsed_block_->account_deltas_;
        if (!delta || delta->mc_seqno != task.mc_seqno_) {
            throw std::runtime_error("Missing or mismatched account deltas in ClickHouse batch");
        }
        deltas.push_back(*delta);
    }
    if (!deltas.empty()) {
        client.Insert(gramstat::table_name(gramstat_db_, "account_deltas"), gramstat::account_deltas_block(deltas));
    }
}

// A failed insert drops the batch's snapshots with an ERROR line (refill with ton-dex-snapshots-backfill); indexing goes on.
void InsertBatchClickhouse::insert_dex_pool_snapshots(clickhouse::Client &client) {
    if (dex_snapshots_database_.empty()) {
        return;
    }
    std::vector<dex_snapshots::BlockSnapshots> blocks;
    for (const auto& task : insert_tasks_) {
        if (!task.parsed_block_->dex_pool_snapshots_.empty()) {
            blocks.push_back(dex_snapshots::parsed_block_snapshots(task.mc_seqno_, *task.parsed_block_));
        }
    }
    if (blocks.empty()) {
        return;
    }
    try {
        dex_snapshots::insert_snapshots(client, dex_snapshots_database_, blocks, "live");
    } catch (const std::exception& e) {
        dex_snapshots::log_dropped_blocks(blocks, e.what());
        client.ResetConnection();
    }
}

void InsertBatchClickhouse::insert_shard_state(clickhouse::Client &client) {
    using namespace clickhouse;
    
    clickhouse::Block block;
    auto mc_seqno_col = std::make_shared<ColumnInt32>();
    auto mc_block_start_lt_col = std::make_shared<ColumnUInt64>();
    auto mc_block_gen_utime_col = std::make_shared<ColumnInt32>();
    auto workchain_col = std::make_shared<ColumnInt32>();
    auto shard_col = std::make_shared<ColumnInt64>();
    auto seqno_col = std::make_shared<ColumnInt32>();
    
    for (const auto& task : insert_tasks_) {
      for (const auto& shard : task.parsed_block_->shard_state_) {
        mc_seqno_col->Append(shard.mc_seqno);
        mc_block_start_lt_col->Append(shard.mc_block_start_lt);
        mc_block_gen_utime_col->Append(shard.mc_block_gen_utime);
        workchain_col->Append(shard.workchain);
        shard_col->Append(shard.shard);
        seqno_col->Append(shard.seqno);
      }
    }

    block.AppendColumn("mc_seqno", mc_seqno_col);
    block.AppendColumn("mc_block_start_lt", mc_block_start_lt_col);
    block.AppendColumn("mc_block_gen_utime", mc_block_gen_utime_col);
    block.AppendColumn("workchain", workchain_col);
    block.AppendColumn("shard", shard_col);
    block.AppendColumn("seqno", seqno_col);

    client.Insert("shard_state", block);
}


void InsertBatchClickhouse::insert_blocks(clickhouse::Client &client){
    using namespace clickhouse;
    
    clickhouse::Block block;

    auto workchain_col = std::make_shared<ColumnInt32>();
    auto shard_col = std::make_shared<ColumnInt64>();
    auto seqno_col = std::make_shared<ColumnInt32>();
    auto root_hash_col = std::make_shared<ColumnFixedString>(44);
    auto file_hash_col = std::make_shared<ColumnFixedString>(44);
    auto mc_block_seqno_col = std::make_shared<ColumnInt32>();
    auto global_id_col = std::make_shared<ColumnInt32>();
    auto version_col = std::make_shared<ColumnInt32>();
    auto after_merge_col = std::make_shared<ColumnUInt8>();
    auto before_split_col = std::make_shared<ColumnUInt8>();
    auto after_split_col = std::make_shared<ColumnUInt8>();
    auto want_merge_col = std::make_shared<ColumnUInt8>();
    auto want_split_col = std::make_shared<ColumnUInt8>();
    auto key_block_col = std::make_shared<ColumnUInt8>();
    auto vert_seqno_incr_col = std::make_shared<ColumnUInt8>();
    auto flags_col = std::make_shared<ColumnInt32>();
    auto gen_utime_col = std::make_shared<ColumnInt32>();
    auto start_lt_col = std::make_shared<ColumnUInt64>();
    auto end_lt_col = std::make_shared<ColumnUInt64>();
    auto validator_list_hash_short_col = std::make_shared<ColumnInt32>();
    auto gen_catchain_seqno_col = std::make_shared<ColumnInt32>();
    auto min_ref_mc_seqno_col = std::make_shared<ColumnInt32>();
    auto prev_key_block_seqno_col = std::make_shared<ColumnInt32>();
    auto vert_seqno_col = std::make_shared<ColumnInt32>();
    auto master_ref_seqno_col = std::make_shared<ColumnNullableT<ColumnInt32>>();
    auto rand_seed_col = std::make_shared<ColumnFixedString>(44);
    auto created_by_col = std::make_shared<ColumnFixedString>(44);
    auto prev_blocks_col = std::make_shared<ColumnArray>(std::make_shared<ColumnTuple>(std::vector<ColumnRef>{
        std::make_shared<ColumnInt32>(),
        std::make_shared<ColumnInt64>(),
        std::make_shared<ColumnInt32>(),
    }));
    auto shards_col = std::make_shared<ColumnArray>(std::make_shared<ColumnTuple>(std::vector<ColumnRef>{
        std::make_shared<ColumnInt32>(),
        std::make_shared<ColumnInt64>(),
        std::make_shared<ColumnInt32>(),
    }));
    auto transaction_count_col = std::make_shared<ColumnInt32>();
    auto transaction_fees_col = std::make_shared<ColumnDecimal>(38, 0);
    auto import_fees_col = std::make_shared<ColumnDecimal>(38, 0);
    auto created_col = std::make_shared<ColumnDecimal>(38, 0);
    auto burned_col = std::make_shared<ColumnDecimal>(38, 0);
    auto aggregate_nulls = std::make_shared<ColumnUInt8>();
    auto global_balance_col = std::make_shared<ColumnDecimal>(38, 0);
    auto global_balance_nulls = std::make_shared<ColumnUInt8>();
    auto out_msg_queue_size_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();

    for(const auto& task_ : insert_tasks_) {
        for(const auto& blk_ :task_.parsed_block_->blocks_) {
            workchain_col->Append(blk_.workchain);
            shard_col->Append(blk_.shard);
            seqno_col->Append(blk_.seqno);
            root_hash_col->Append(blk_.root_hash);
            file_hash_col->Append(blk_.file_hash);
            mc_block_seqno_col->Append(blk_.mc_block_seqno.value());
            global_id_col->Append(blk_.global_id);
            version_col->Append(blk_.version);
            after_merge_col->Append(blk_.after_merge);
            before_split_col->Append(blk_.before_split);
            after_split_col->Append(blk_.after_split);
            want_merge_col->Append(blk_.want_merge);
            want_split_col->Append(blk_.after_split);
            key_block_col->Append(blk_.key_block);
            vert_seqno_incr_col->Append(blk_.vert_seqno_incr);
            flags_col->Append(blk_.flags);
            gen_utime_col->Append(blk_.gen_utime);
            start_lt_col->Append(blk_.start_lt);
            end_lt_col->Append(blk_.end_lt);
            validator_list_hash_short_col->Append(blk_.validator_list_hash_short);
            gen_catchain_seqno_col->Append(blk_.gen_catchain_seqno);
            min_ref_mc_seqno_col->Append(blk_.min_ref_mc_seqno);
            prev_key_block_seqno_col->Append(blk_.prev_key_block_seqno);
            vert_seqno_col->Append(blk_.vert_seqno);

            if (blk_.master_ref_seqno)
                master_ref_seqno_col->Append(blk_.master_ref_seqno.value());
            else
                master_ref_seqno_col->Append(std::nullopt);

            rand_seed_col->Append(blk_.rand_seed);
            created_by_col->Append(blk_.created_by);
            {
                auto loc_workchain = std::make_shared<ColumnInt32>();
                auto loc_shard = std::make_shared<ColumnInt64>();
                auto loc_seqno = std::make_shared<ColumnInt32>();
                
                for(auto & prev_blk_ : blk_.prev_blocks) {
                    loc_workchain->Append(prev_blk_.workchain);
                    loc_shard->Append(prev_blk_.shard);
                    loc_seqno->Append(prev_blk_.seqno);
                }
                prev_blocks_col->AppendAsColumn(std::make_shared<ColumnTuple>(std::vector<ColumnRef>{loc_workchain, loc_shard, loc_seqno}));
            }
            {
                auto loc_workchain = std::make_shared<ColumnInt32>();
                auto loc_shard = std::make_shared<ColumnInt64>();
                auto loc_seqno = std::make_shared<ColumnInt32>();
                
                if(blk_.workchain == -1) {
                    for(auto & shard_ : task_.parsed_block_->shard_state_) {
                        loc_workchain->Append(shard_.workchain);
                        loc_shard->Append(shard_.shard);
                        loc_seqno->Append(shard_.seqno);
                    }
                }
                shards_col->AppendAsColumn(std::make_shared<ColumnTuple>(std::vector<ColumnRef>{loc_workchain, loc_shard, loc_seqno}));
            }
            transaction_count_col->Append(blk_.transactions.size());
            transaction_fees_col->Append(blk_.transaction_fees->to_dec_string());
            import_fees_col->Append(blk_.import_fees->to_dec_string());
            created_col->Append(blk_.created->to_dec_string());
            burned_col->Append(blk_.burned->to_dec_string());
            aggregate_nulls->Append(0);
            global_balance_col->Append(blk_.global_balance.is_null() ? "0" : blk_.global_balance->to_dec_string());
            global_balance_nulls->Append(blk_.global_balance.is_null());
            out_msg_queue_size_col->Append(blk_.out_msg_queue_size);
        }
    }
    block.AppendColumn("workchain", workchain_col);
    block.AppendColumn("shard", shard_col);
    block.AppendColumn("seqno", seqno_col);
    block.AppendColumn("root_hash", root_hash_col);
    block.AppendColumn("file_hash", file_hash_col);
    block.AppendColumn("mc_block_seqno", mc_block_seqno_col);
    block.AppendColumn("global_id", global_id_col);
    block.AppendColumn("version", version_col);
    block.AppendColumn("after_merge", after_merge_col);
    block.AppendColumn("before_split", before_split_col);
    block.AppendColumn("after_split", after_split_col);
    block.AppendColumn("want_merge", want_merge_col);
    block.AppendColumn("want_split", want_split_col);
    block.AppendColumn("key_block", key_block_col);
    block.AppendColumn("vert_seqno_incr", vert_seqno_incr_col);
    block.AppendColumn("flags", flags_col);
    block.AppendColumn("gen_utime", gen_utime_col);
    block.AppendColumn("start_lt", start_lt_col);
    block.AppendColumn("end_lt", end_lt_col);
    block.AppendColumn("validator_list_hash_short", validator_list_hash_short_col);
    block.AppendColumn("gen_catchain_seqno", gen_catchain_seqno_col);
    block.AppendColumn("min_ref_mc_seqno", min_ref_mc_seqno_col);
    block.AppendColumn("prev_key_block_seqno", prev_key_block_seqno_col);
    block.AppendColumn("vert_seqno", vert_seqno_col);
    block.AppendColumn("master_ref_seqno", master_ref_seqno_col);
    block.AppendColumn("rand_seed", rand_seed_col);
    block.AppendColumn("created_by", created_by_col);
    block.AppendColumn("prev_blocks", prev_blocks_col);
    block.AppendColumn("shards", shards_col);
    block.AppendColumn("transaction_count", transaction_count_col);
    block.AppendColumn("transaction_fees", std::make_shared<ColumnNullable>(transaction_fees_col, aggregate_nulls));
    block.AppendColumn("import_fees", std::make_shared<ColumnNullable>(import_fees_col, aggregate_nulls));
    block.AppendColumn("created", std::make_shared<ColumnNullable>(created_col, aggregate_nulls));
    block.AppendColumn("burned", std::make_shared<ColumnNullable>(burned_col, aggregate_nulls));
    block.AppendColumn("global_balance", std::make_shared<ColumnNullable>(global_balance_col, global_balance_nulls));
    block.AppendColumn("out_msg_queue_size", out_msg_queue_size_col);

    client.Insert("blocks", block);
}


void InsertBatchClickhouse::insert_transactions(clickhouse::Client& client) {
    using namespace clickhouse;
    
    clickhouse::Block block;
    
    auto hash_col = std::make_shared<ColumnFixedString>(44);
    auto lt_col = std::make_shared<ColumnUInt64>();
    auto trace_id_col = std::make_shared<ColumnFixedString>(44);
    auto account_col = std::make_shared<ColumnString>();
    auto prev_hash_col = std::make_shared<ColumnFixedString>(44);
    auto prev_lt_col = std::make_shared<ColumnUInt64>();
    auto now_col = std::make_shared<ColumnUInt32>();
    auto orig_status_col = std::make_shared<ColumnEnum8>(Type::CreateEnum8({{"uninit", 0}, {"frozen", 1}, {"active", 2}, {"nonexist", 3}}));
    auto end_status_col = std::make_shared<ColumnEnum8>(Type::CreateEnum8({{"uninit", 0}, {"frozen", 1}, {"active", 2}, {"nonexist", 3}}));
    auto total_fees_col = std::make_shared<ColumnUInt64>();
    auto account_state_hash_before_col = std::make_shared<ColumnFixedString>(44);
    auto account_state_hash_after_col = std::make_shared<ColumnFixedString>(44);
    auto account_state_timestamp_col = std::make_shared<ColumnNullableT<ColumnUInt32>>();
    auto account_state_balance_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto account_state_frozen_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto account_state_code_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto account_state_data_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto account_state_last_trans_lt_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto block_workchain_col = std::make_shared<ColumnInt32>();
    auto block_shard_col = std::make_shared<ColumnInt64>();
    auto block_seqno_col = std::make_shared<ColumnInt32>();
    auto mc_block_seqno_col = std::make_shared<ColumnInt32>();
    auto descr_col = std::make_shared<ColumnEnum8>(Type::CreateEnum8({{"ord", 0}, {"storage", 1}, {"tick_tock", 2}, {"split_prepare", 4}, {"split_install", 5}, {"merge_prepare", 6}, {"merge_install", 7}}));
    auto aborted_col = std::make_shared<ColumnNullableT<ColumnUInt8>>(); // Bool is typically represented as UInt8
    auto destroyed_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto ord__credit_first_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto tick_tock__is_tock_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto split_install__installed_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto storage_ph__storage_fees_collected_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto storage_ph__storage_fees_due_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto storage_ph__status_change_col = std::make_shared<ColumnNullableT<ColumnEnum8>>(Type::CreateEnum8({{"acst_unchanged", 0}, {"acst_frozen", 2}, {"acst_deleted", 3}}));
    auto credit_ph__due_fees_collected_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto credit_ph__credit_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto compute_ph_col = std::make_shared<ColumnNullableT<ColumnEnum8>>(Type::CreateEnum8({{"skipped", 0}, {"vm", 1}}));
    auto compute_ph__skipped__reason_col = std::make_shared<ColumnNullableT<ColumnEnum8>>(Type::CreateEnum8({{"cskip_no_state", 0}, {"cskip_bad_state", 1}, {"cskip_no_gas", 2}, {"cskip_suspended", 5}}));
    auto compute_ph__vm__success_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto compute_ph__vm__msg_state_used_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto compute_ph__vm__account_activated_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto compute_ph__vm__gas_fees_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto compute_ph__vm__gas_used_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto compute_ph__vm__gas_limit_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto compute_ph__vm__gas_credit_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto compute_ph__vm__mode_col = std::make_shared<ColumnNullableT<ColumnInt8>>();
    auto compute_ph__vm__exit_code_col = std::make_shared<ColumnNullableT<ColumnInt32>>();
    auto compute_ph__vm__exit_arg_col = std::make_shared<ColumnNullableT<ColumnInt32>>();
    auto compute_ph__vm__vm_steps_col = std::make_shared<ColumnNullableT<ColumnUInt32>>();
    auto compute_ph__vm__vm_init_state_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto compute_ph__vm__vm_final_state_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto action__success_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto action__valid_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto action__no_funds_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto action__status_change_col = std::make_shared<ColumnNullableT<ColumnEnum8>>(Type::CreateEnum8({{"acst_unchanged", 0}, {"acst_frozen", 2}, {"acst_deleted", 3}}));
    auto action__total_fwd_fees_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto action__total_action_fees_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto action__result_code_col = std::make_shared<ColumnNullableT<ColumnInt32>>();
    auto action__result_arg_col = std::make_shared<ColumnNullableT<ColumnInt32>>();
    auto action__tot_actions_col = std::make_shared<ColumnNullableT<ColumnUInt16>>();
    auto action__spec_actions_col = std::make_shared<ColumnNullableT<ColumnUInt16>>();
    auto action__skipped_actions_col = std::make_shared<ColumnNullableT<ColumnUInt16>>();
    auto action__msgs_created_col = std::make_shared<ColumnNullableT<ColumnUInt16>>();
    auto action__action_list_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto action__tot_msg_size__cells_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto action__tot_msg_size__bits_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto bounce_col = std::make_shared<ColumnNullableT<ColumnEnum8>>(Type::CreateEnum8({{"negfunds", 0}, {"nofunds", 1}, {"ok", 2}}));
    auto bounce__msg_size__cells_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto bounce__msg_size__bits_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto bounce__no_funds__req_fwd_fees_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto bounce__ok__msg_fees_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto bounce__ok__fwd_fees_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto split_info__cur_shard_pfx_len_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto split_info__acc_split_depth_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto split_info__this_addr_col = std::make_shared<ColumnNullableT<ColumnString>>();
    auto split_info__sibling_addr_col = std::make_shared<ColumnNullableT<ColumnString>>();

    auto store_storage_ph = [&](const schema::TrStoragePhase& storage_ph) {
        storage_ph__storage_fees_collected_col->Append(storage_ph.storage_fees_collected->to_long());
        storage_ph__storage_fees_due_col->Append(storage_ph.storage_fees_due ? std::optional(storage_ph.storage_fees_due.value()->to_long()) : std::nullopt);
        storage_ph__status_change_col->Append(storage_ph.status_change);
    };
    auto store_empty_storage_ph = [&]() {
        storage_ph__storage_fees_collected_col->Append(std::nullopt);
        storage_ph__storage_fees_due_col->Append(std::nullopt);
        storage_ph__status_change_col->Append(std::nullopt);
    };
    auto store_credit_ph = [&](const schema::TrCreditPhase& credit_ph) {
        credit_ph__due_fees_collected_col->Append(credit_ph.due_fees_collected ? std::optional(credit_ph.due_fees_collected.value()->to_long()) : std::nullopt);
        credit_ph__credit_col->Append(credit_ph.credit.grams->to_long());
    };
    auto store_empty_credit_ph = [&]() {
        credit_ph__due_fees_collected_col->Append(std::nullopt);
        credit_ph__credit_col->Append(std::nullopt);
    };
    auto store_compute_ph = [&](const schema::TrComputePhase& compute_ph) {
        if (auto* v = std::get_if<schema::TrComputePhase_skipped>(&compute_ph)) {
            compute_ph_col->Append(std::optional<std::int8_t>(0));
            compute_ph__skipped__reason_col->Append(v->reason);
            compute_ph__vm__success_col->Append(std::nullopt);
            compute_ph__vm__msg_state_used_col->Append(std::nullopt);
            compute_ph__vm__account_activated_col->Append(std::nullopt);
            compute_ph__vm__gas_fees_col->Append(std::nullopt);
            compute_ph__vm__gas_used_col->Append(std::nullopt);
            compute_ph__vm__gas_limit_col->Append(std::nullopt);
            compute_ph__vm__gas_credit_col->Append(std::nullopt);
            compute_ph__vm__mode_col->Append(std::nullopt);
            compute_ph__vm__exit_code_col->Append(std::nullopt);
            compute_ph__vm__exit_arg_col->Append(std::nullopt);
            compute_ph__vm__vm_steps_col->Append(std::nullopt);
            compute_ph__vm__vm_init_state_hash_col->Append(std::nullopt);
            compute_ph__vm__vm_final_state_hash_col->Append(std::nullopt);
        }
        else if (auto* v = std::get_if<schema::TrComputePhase_vm>(&compute_ph)) {
            compute_ph_col->Append(std::optional<std::int8_t>(1));
            compute_ph__skipped__reason_col->Append(std::nullopt);
            compute_ph__vm__success_col->Append(v->success);
            compute_ph__vm__msg_state_used_col->Append(v->msg_state_used);
            compute_ph__vm__account_activated_col->Append(v->account_activated);
            compute_ph__vm__gas_fees_col->Append(v->gas_fees->to_long());
            compute_ph__vm__gas_used_col->Append(v->gas_used);
            compute_ph__vm__gas_limit_col->Append(v->gas_limit);
            compute_ph__vm__gas_credit_col->Append(v->gas_credit);
            compute_ph__vm__mode_col->Append(v->mode);
            compute_ph__vm__exit_code_col->Append(v->exit_code);
            compute_ph__vm__exit_arg_col->Append(v->exit_arg);
            compute_ph__vm__vm_steps_col->Append(v->vm_steps);
            compute_ph__vm__vm_init_state_hash_col->Append(td::base64_encode(v->vm_init_state_hash.as_slice()));
            compute_ph__vm__vm_final_state_hash_col->Append(td::base64_encode(v->vm_final_state_hash.as_slice()));
        }
    };
    auto store_empty_compute_ph = [&]() {
        compute_ph_col->Append(std::nullopt);
        compute_ph__skipped__reason_col->Append(std::nullopt);
        compute_ph__vm__success_col->Append(std::nullopt);
        compute_ph__vm__msg_state_used_col->Append(std::nullopt);
        compute_ph__vm__account_activated_col->Append(std::nullopt);
        compute_ph__vm__gas_fees_col->Append(std::nullopt);
        compute_ph__vm__gas_used_col->Append(std::nullopt);
        compute_ph__vm__gas_limit_col->Append(std::nullopt);
        compute_ph__vm__gas_credit_col->Append(std::nullopt);
        compute_ph__vm__mode_col->Append(std::nullopt);
        compute_ph__vm__exit_code_col->Append(std::nullopt);
        compute_ph__vm__exit_arg_col->Append(std::nullopt);
        compute_ph__vm__vm_steps_col->Append(std::nullopt);
        compute_ph__vm__vm_init_state_hash_col->Append(std::nullopt);
        compute_ph__vm__vm_final_state_hash_col->Append(std::nullopt);
    };
    auto store_action_ph = [&](const schema::TrActionPhase& action) {
        action__success_col->Append(action.success);
        action__valid_col->Append(action.valid);
        action__no_funds_col->Append(action.no_funds);
        action__status_change_col->Append(action.status_change);
        action__total_fwd_fees_col->Append(action.total_fwd_fees ? std::optional(action.total_fwd_fees.value()->to_long()) : std::nullopt);
        action__total_action_fees_col->Append(action.total_action_fees ? std::optional(action.total_action_fees.value()->to_long()) : std::nullopt);
        action__result_code_col->Append(action.result_code);
        action__result_arg_col->Append(action.result_arg);
        action__tot_actions_col->Append(action.tot_actions);
        action__spec_actions_col->Append(action.spec_actions);
        action__skipped_actions_col->Append(action.skipped_actions);
        action__msgs_created_col->Append(action.msgs_created);
        action__action_list_hash_col->Append(td::base64_encode(action.action_list_hash.as_slice()));
        action__tot_msg_size__cells_col->Append(action.tot_msg_size.cells);
        action__tot_msg_size__bits_col->Append(action.tot_msg_size.bits);
    };
    auto store_empty_action_ph = [&]() {
        action__success_col->Append(std::nullopt);
        action__valid_col->Append(std::nullopt);
        action__no_funds_col->Append(std::nullopt);
        action__status_change_col->Append(std::nullopt);
        action__total_fwd_fees_col->Append(std::nullopt);
        action__total_action_fees_col->Append(std::nullopt);
        action__result_code_col->Append(std::nullopt);
        action__result_arg_col->Append(std::nullopt);
        action__tot_actions_col->Append(std::nullopt);
        action__spec_actions_col->Append(std::nullopt);
        action__skipped_actions_col->Append(std::nullopt);
        action__msgs_created_col->Append(std::nullopt);
        action__action_list_hash_col->Append(std::nullopt);
        action__tot_msg_size__cells_col->Append(std::nullopt);
        action__tot_msg_size__bits_col->Append(std::nullopt);
    };
    auto store_bounce_ph = [&](const schema::TrBouncePhase& bounce) {
        if(auto* v = std::get_if<schema::TrBouncePhase_negfunds>(&bounce)) {
            bounce_col->Append(std::optional<std::int8_t>(0));
            bounce__msg_size__cells_col->Append(std::nullopt);
            bounce__msg_size__bits_col->Append(std::nullopt);
            bounce__no_funds__req_fwd_fees_col->Append(std::nullopt);
            bounce__ok__msg_fees_col->Append(std::nullopt);
            bounce__ok__fwd_fees_col->Append(std::nullopt);
        } else if (auto* v = std::get_if<schema::TrBouncePhase_nofunds>(&bounce)) {
            bounce_col->Append(std::optional<std::int8_t>(1));
            bounce__msg_size__cells_col->Append(v->msg_size.cells);
            bounce__msg_size__bits_col->Append(v->msg_size.bits);
            bounce__no_funds__req_fwd_fees_col->Append(v->req_fwd_fees->to_long());
            bounce__ok__msg_fees_col->Append(std::nullopt);
            bounce__ok__fwd_fees_col->Append(std::nullopt);
        } else if (auto* v = std::get_if<schema::TrBouncePhase_ok>(&bounce)) {
            bounce_col->Append(std::optional<std::int8_t>(2));
            bounce__msg_size__cells_col->Append(v->msg_size.cells);
            bounce__msg_size__bits_col->Append(v->msg_size.bits);
            bounce__no_funds__req_fwd_fees_col->Append(std::nullopt);
            bounce__ok__msg_fees_col->Append(v->msg_fees->to_long());
            bounce__ok__fwd_fees_col->Append(v->fwd_fees->to_long());
        }
    };
    auto store_empty_bounce_ph = [&]() {
        bounce_col->Append(std::nullopt);
        bounce__msg_size__cells_col->Append(std::nullopt);
        bounce__msg_size__bits_col->Append(std::nullopt);
        bounce__no_funds__req_fwd_fees_col->Append(std::nullopt);
        bounce__ok__msg_fees_col->Append(std::nullopt);
        bounce__ok__fwd_fees_col->Append(std::nullopt);
    };
    auto store_split_info = [&](const schema::SplitMergeInfo& split_info) {
        split_info__cur_shard_pfx_len_col->Append(split_info.cur_shard_pfx_len);
        split_info__acc_split_depth_col->Append(split_info.acc_split_depth);
        split_info__this_addr_col->Append(td::base64_encode(split_info.this_addr.as_slice()));
        split_info__sibling_addr_col->Append(td::base64_encode(split_info.sibling_addr.as_slice()));
    };
    auto store_empty_split_info = [&]() {
        split_info__cur_shard_pfx_len_col->Append(std::nullopt);
        split_info__acc_split_depth_col->Append(std::nullopt);
        split_info__this_addr_col->Append(std::nullopt);
        split_info__sibling_addr_col->Append(std::nullopt);
    };

    std::unordered_map<td::Bits256, const schema::AccountState*> account_states_;
    for (const auto& task_ : insert_tasks_) {
        for (const auto& account_state_it : task_.parsed_block_->account_states_) {
            account_states_.insert_or_assign(account_state_it.hash, &account_state_it);
        }
    }

    for(const auto& task_ : insert_tasks_) {
        for(const auto& blk_ : task_.parsed_block_->blocks_) {
            for(const auto& tx_ : blk_.transactions) {
                hash_col->Append(td::base64_encode(tx_.hash.as_slice()));
                lt_col->Append(tx_.lt);
                trace_id_col->Append(td::base64_encode(tx_.trace_id.as_slice()));
                account_col->Append(convert::to_raw_address(tx_.account));
                prev_hash_col->Append(td::base64_encode(tx_.prev_trans_hash.as_slice()));
                prev_lt_col->Append(tx_.prev_trans_lt);
                now_col->Append(tx_.now);
                orig_status_col->Append(tx_.orig_status);
                end_status_col->Append(tx_.end_status);
                total_fees_col->Append(tx_.total_fees.grams->to_long());
                account_state_hash_before_col->Append(td::base64_encode(tx_.account_state_hash_after.as_slice()));
                account_state_hash_after_col->Append(td::base64_encode(tx_.account_state_hash_after.as_slice()));

                if (auto state = account_states_.find(tx_.account_state_hash_after); state != account_states_.end()) {
                    auto& account_state = state->second;

                    std::optional<std::string> frozen_hash;
                    if (account_state->frozen_hash) {
                        frozen_hash = td::base64_encode(account_state->frozen_hash.value().as_slice());
                    }
                    std::optional<std::string> code_hash;
                    if (account_state->code_hash) {
                        code_hash = td::base64_encode(account_state->code_hash.value().as_slice());
                    }
                    std::optional<std::string> data_hash;
                    if (account_state->data_hash) {
                        data_hash = td::base64_encode(account_state->data_hash.value().as_slice());
                    }
                    account_state_timestamp_col->Append(account_state->timestamp);
                    account_state_balance_col->Append(account_state->balance.grams->to_long());
                    account_state_frozen_hash_col->Append(frozen_hash);
                    account_state_code_hash_col->Append(code_hash);
                    account_state_data_hash_col->Append(data_hash);
                    account_state_last_trans_lt_col->Append(account_state->last_trans_lt);
                } else {
                    account_state_timestamp_col->Append(std::nullopt);
                    account_state_balance_col->Append(std::nullopt);
                    account_state_frozen_hash_col->Append(std::nullopt);
                    account_state_code_hash_col->Append(std::nullopt);
                    account_state_data_hash_col->Append(std::nullopt);
                    account_state_last_trans_lt_col->Append(std::nullopt);
                }
                block_workchain_col->Append(blk_.workchain);
                block_shard_col->Append(blk_.shard);
                block_seqno_col->Append(blk_.seqno);
                mc_block_seqno_col->Append(blk_.mc_block_seqno.value());
                
                if (auto* v = std::get_if<schema::TransactionDescr_ord>(&tx_.description)) {
                    descr_col->Append(0);
                    aborted_col->Append(v->aborted);
                    destroyed_col->Append(v->destroyed);
                    ord__credit_first_col->Append(v->credit_first);
                    tick_tock__is_tock_col->Append(std::nullopt);
                    split_install__installed_col->Append(std::nullopt);
                    if (v->storage_ph) {
                        store_storage_ph(v->storage_ph.value());
                    } else {
                        store_empty_storage_ph();
                    }
                    if (v->credit_ph) {
                        store_credit_ph(v->credit_ph.value());
                    } else {
                        store_empty_credit_ph();
                    }
                    store_compute_ph(v->compute_ph);
                    if (v->action) {
                        store_action_ph(v->action.value());
                    } else {
                        store_empty_action_ph();
                    }
                    if (v->bounce) {
                        store_bounce_ph(v->bounce.value());
                    } else {
                        store_empty_bounce_ph();
                    }
                    store_empty_split_info();
                } 
                else if (auto* v = std::get_if<schema::TransactionDescr_storage>(&tx_.description)) {
                    descr_col->Append(1);
                    aborted_col->Append(std::nullopt);
                    destroyed_col->Append(std::nullopt);
                    ord__credit_first_col->Append(std::nullopt);
                    tick_tock__is_tock_col->Append(std::nullopt);
                    split_install__installed_col->Append(std::nullopt);

                    store_storage_ph(v->storage_ph);
                    store_empty_credit_ph();
                    store_empty_compute_ph();
                    store_empty_action_ph();
                    store_empty_bounce_ph();
                    store_empty_split_info();
                } 
                else if (auto* v = std::get_if<schema::TransactionDescr_tick_tock>(&tx_.description)) {
                    descr_col->Append(2);
                    aborted_col->Append(v->aborted);
                    destroyed_col->Append(v->destroyed);
                    ord__credit_first_col->Append(std::nullopt);
                    tick_tock__is_tock_col->Append(v->is_tock);
                    split_install__installed_col->Append(std::nullopt);

                    store_storage_ph(v->storage_ph);
                    store_empty_credit_ph();
                    store_compute_ph(v->compute_ph);
                    if (v->action) {
                        store_action_ph(v->action.value());
                    } else {
                        store_empty_action_ph();
                    }
                    store_empty_bounce_ph();
                    store_empty_split_info();
                } 
                else if (auto* v = std::get_if<schema::TransactionDescr_split_prepare>(&tx_.description)) {
                    descr_col->Append(4);
                    aborted_col->Append(v->aborted);
                    destroyed_col->Append(v->destroyed);
                    ord__credit_first_col->Append(std::nullopt);
                    tick_tock__is_tock_col->Append(std::nullopt);
                    split_install__installed_col->Append(std::nullopt);

                    if (v->storage_ph) {
                        store_storage_ph(v->storage_ph.value());
                    } else {
                        store_empty_storage_ph();
                    }
                    store_empty_credit_ph();
                    store_compute_ph(v->compute_ph);
                    if (v->action) {
                        store_action_ph(v->action.value());
                    } else {
                        store_empty_action_ph();
                    }
                    store_empty_bounce_ph();
                    store_split_info(v->split_info);
                } 
                else if (auto* v = std::get_if<schema::TransactionDescr_split_install>(&tx_.description)) {
                    descr_col->Append(5);
                    aborted_col->Append(std::nullopt);
                    destroyed_col->Append(std::nullopt);
                    ord__credit_first_col->Append(std::nullopt);
                    tick_tock__is_tock_col->Append(std::nullopt);
                    split_install__installed_col->Append(v->installed);

                    store_empty_storage_ph();
                    store_empty_credit_ph();
                    store_empty_compute_ph();
                    store_empty_action_ph();
                    store_empty_bounce_ph();
                    store_split_info(v->split_info);
                } 
                else if (auto* v = std::get_if<schema::TransactionDescr_merge_prepare>(&tx_.description)) {
                    descr_col->Append(6);
                    aborted_col->Append(v->aborted);
                    destroyed_col->Append(std::nullopt);
                    ord__credit_first_col->Append(std::nullopt);
                    tick_tock__is_tock_col->Append(std::nullopt);
                    split_install__installed_col->Append(std::nullopt);

                    store_storage_ph(v->storage_ph);
                    store_empty_credit_ph();
                    store_empty_compute_ph();
                    store_empty_action_ph();
                    store_empty_bounce_ph();
                    store_split_info(v->split_info);
                } 
                else if (auto* v = std::get_if<schema::TransactionDescr_merge_install>(&tx_.description)) {
                    descr_col->Append(7);
                    aborted_col->Append(v->aborted);
                    destroyed_col->Append(v->destroyed);
                    ord__credit_first_col->Append(std::nullopt);
                    tick_tock__is_tock_col->Append(std::nullopt);
                    split_install__installed_col->Append(std::nullopt);

                    if (v->storage_ph) {
                        store_storage_ph(v->storage_ph.value());
                    } else {
                        store_empty_storage_ph();
                    }
                    if (v->credit_ph) {
                        store_credit_ph(v->credit_ph.value());
                    } else {
                        store_empty_credit_ph();
                    }
                    store_compute_ph(v->compute_ph);
                    if (v->action) {
                        store_action_ph(v->action.value());
                    } else {
                        store_empty_action_ph();
                    }
                    store_empty_bounce_ph();
                    store_split_info(v->split_info);
                }
            }
        }
    }

    // Appending columns to a block
    block.AppendColumn("hash", hash_col);
    block.AppendColumn("lt", lt_col);
    block.AppendColumn("trace_id", trace_id_col);
    block.AppendColumn("account", account_col);
    block.AppendColumn("prev_hash", prev_hash_col);
    block.AppendColumn("prev_lt", prev_lt_col);
    block.AppendColumn("now", now_col);
    block.AppendColumn("orig_status", orig_status_col);
    block.AppendColumn("end_status", end_status_col);
    block.AppendColumn("total_fees", total_fees_col);
    block.AppendColumn("account_state_hash_before", account_state_hash_before_col);
    block.AppendColumn("account_state_hash_after", account_state_hash_after_col);
    block.AppendColumn("account_state_timestamp", account_state_timestamp_col);
    block.AppendColumn("account_state_balance", account_state_balance_col);
    block.AppendColumn("account_state_frozen_hash", account_state_frozen_hash_col);
    block.AppendColumn("account_state_code_hash", account_state_code_hash_col);
    block.AppendColumn("account_state_data_hash", account_state_data_hash_col);
    block.AppendColumn("account_state_last_trans_lt", account_state_last_trans_lt_col);
    block.AppendColumn("block_workchain", block_workchain_col);
    block.AppendColumn("block_shard", block_shard_col);
    block.AppendColumn("block_seqno", block_seqno_col);
    block.AppendColumn("mc_block_seqno", mc_block_seqno_col);
    block.AppendColumn("descr", descr_col);
    block.AppendColumn("aborted", aborted_col);
    block.AppendColumn("destroyed", destroyed_col);
    block.AppendColumn("ord__credit_first", ord__credit_first_col);
    block.AppendColumn("tick_tock__is_tock", tick_tock__is_tock_col);
    block.AppendColumn("split_install__installed", split_install__installed_col);
    block.AppendColumn("storage_ph__storage_fees_collected", storage_ph__storage_fees_collected_col);
    block.AppendColumn("storage_ph__storage_fees_due", storage_ph__storage_fees_due_col);
    block.AppendColumn("storage_ph__status_change", storage_ph__status_change_col);
    block.AppendColumn("credit_ph__due_fees_collected", credit_ph__due_fees_collected_col);
    block.AppendColumn("credit_ph__credit", credit_ph__credit_col);
    block.AppendColumn("compute_ph", compute_ph_col);
    block.AppendColumn("compute_ph__skipped__reason", compute_ph__skipped__reason_col);
    block.AppendColumn("compute_ph__vm__success", compute_ph__vm__success_col);
    block.AppendColumn("compute_ph__vm__msg_state_used", compute_ph__vm__msg_state_used_col);
    block.AppendColumn("compute_ph__vm__account_activated", compute_ph__vm__account_activated_col);
    block.AppendColumn("compute_ph__vm__gas_fees", compute_ph__vm__gas_fees_col);
    block.AppendColumn("compute_ph__vm__gas_used", compute_ph__vm__gas_used_col);
    block.AppendColumn("compute_ph__vm__gas_limit", compute_ph__vm__gas_limit_col);
    block.AppendColumn("compute_ph__vm__gas_credit", compute_ph__vm__gas_credit_col);
    block.AppendColumn("compute_ph__vm__mode", compute_ph__vm__mode_col);
    block.AppendColumn("compute_ph__vm__exit_code", compute_ph__vm__exit_code_col);
    block.AppendColumn("compute_ph__vm__exit_arg", compute_ph__vm__exit_arg_col);
    block.AppendColumn("compute_ph__vm__vm_steps", compute_ph__vm__vm_steps_col);
    block.AppendColumn("compute_ph__vm__vm_init_state_hash", compute_ph__vm__vm_init_state_hash_col);
    block.AppendColumn("compute_ph__vm__vm_final_state_hash", compute_ph__vm__vm_final_state_hash_col);
    block.AppendColumn("action__success", action__success_col);
    block.AppendColumn("action__valid", action__valid_col);
    block.AppendColumn("action__no_funds", action__no_funds_col);
    block.AppendColumn("action__status_change", action__status_change_col);
    block.AppendColumn("action__total_fwd_fees", action__total_fwd_fees_col);
    block.AppendColumn("action__total_action_fees", action__total_action_fees_col);
    block.AppendColumn("action__result_code", action__result_code_col);
    block.AppendColumn("action__result_arg", action__result_arg_col);
    block.AppendColumn("action__tot_actions", action__tot_actions_col);
    block.AppendColumn("action__spec_actions", action__spec_actions_col);
    block.AppendColumn("action__skipped_actions", action__skipped_actions_col);
    block.AppendColumn("action__msgs_created", action__msgs_created_col);
    block.AppendColumn("action__action_list_hash", action__action_list_hash_col);
    block.AppendColumn("action__tot_msg_size__cells", action__tot_msg_size__cells_col);
    block.AppendColumn("action__tot_msg_size__bits", action__tot_msg_size__bits_col);
    block.AppendColumn("bounce", bounce_col);
    block.AppendColumn("bounce__msg_size__cells", bounce__msg_size__cells_col);
    block.AppendColumn("bounce__msg_size__bits", bounce__msg_size__bits_col);
    block.AppendColumn("bounce__no_funds__req_fwd_fees", bounce__no_funds__req_fwd_fees_col);
    block.AppendColumn("bounce__ok__msg_fees", bounce__ok__msg_fees_col);
    block.AppendColumn("bounce__ok__fwd_fees", bounce__ok__fwd_fees_col);
    block.AppendColumn("split_info__cur_shard_pfx_len", split_info__cur_shard_pfx_len_col);
    block.AppendColumn("split_info__acc_split_depth", split_info__acc_split_depth_col);
    block.AppendColumn("split_info__this_addr", split_info__this_addr_col);
    block.AppendColumn("split_info__sibling_addr", split_info__sibling_addr_col);

    client.Insert("transactions", block);
}

void InsertBatchClickhouse::insert_messages(clickhouse::Client &client) {
    using namespace clickhouse;
    
    clickhouse::Block block;

    auto tx_hash_col = std::make_shared<ColumnFixedString>(44);
    auto tx_lt_col = std::make_shared<ColumnUInt64>();
    auto tx_trace_id_col = std::make_shared<ColumnFixedString>(44);
    auto tx_account_col = std::make_shared<ColumnString>();
    auto tx_now_col = std::make_shared<ColumnUInt32>();
    auto block_workchain_col = std::make_shared<ColumnInt32>();
    auto block_shard_col = std::make_shared<ColumnInt64>();
    auto block_seqno_col = std::make_shared<ColumnInt32>();
    auto mc_block_seqno_col = std::make_shared<ColumnInt32>();
    auto direction_col = std::make_shared<ColumnEnum8>(Type::CreateEnum8({{"in", 0}, {"out", 1}}));
    auto hash_col = std::make_shared<ColumnFixedString>(44);
    auto hash_norm_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto source_col = std::make_shared<ColumnNullableT<ColumnString>>();
    auto destination_col = std::make_shared<ColumnNullableT<ColumnString>>();
    auto value_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto fwd_fee_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto ihr_fee_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto created_lt_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto created_at_col = std::make_shared<ColumnNullableT<ColumnUInt32>>();
    auto opcode_col = std::make_shared<ColumnNullableT<ColumnInt32>>();
    auto ihr_disabled_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto bounce_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto bounced_col = std::make_shared<ColumnNullableT<ColumnUInt8>>();
    auto import_fee_col = std::make_shared<ColumnNullableT<ColumnUInt64>>();
    auto body_hash_col = std::make_shared<ColumnFixedString>(44);
    auto init_state_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);

    auto store_message = [&](const schema::Block& blk, const schema::Transaction& tx, const schema::Message& msg, std::int8_t direction = 1) {
        tx_hash_col->Append(td::base64_encode(tx.hash.as_slice()));
        tx_lt_col->Append(tx.lt);
        tx_trace_id_col->Append(td::base64_encode(tx.trace_id.as_slice()));
        tx_account_col->Append(convert::to_raw_address(tx.account));
        tx_now_col->Append(tx.now);
        block_workchain_col->Append(blk.workchain);
        block_shard_col->Append(blk.shard);
        block_seqno_col->Append(blk.seqno);
        mc_block_seqno_col->Append(blk.mc_block_seqno.value());
        direction_col->Append(direction);
        hash_col->Append(td::base64_encode(msg.hash.as_slice()));
        if (msg.hash_norm.has_value()) {
            hash_norm_col->Append(td::base64_encode(msg.hash_norm.value().as_slice()));
        } else {
            hash_norm_col->Append(std::nullopt);
        }
        source_col->Append(msg.source);
        destination_col->Append(msg.destination);
        value_col->Append(msg.value ? std::optional(msg.value->grams->to_long()) : std::nullopt);
        fwd_fee_col->Append(msg.fwd_fee ? std::optional(msg.fwd_fee.value()->to_long()) : std::nullopt);
        ihr_fee_col->Append(msg.ihr_fee ? std::optional(msg.ihr_fee.value()->to_long()) : std::nullopt);
        created_lt_col->Append(msg.created_lt);
        created_at_col->Append(msg.created_at);
        opcode_col->Append(msg.opcode);
        ihr_disabled_col->Append(msg.ihr_disabled);
        bounce_col->Append(msg.bounce);
        bounced_col->Append(msg.bounced);
        // msg.import_fee is defined by user and can be too large for uint64, so we need to check it
        // and if it is too large, we will insert NULL.
        // TODO: change uint64 to uint256
        std::optional<int64_t> import_fee_val;
        if (msg.import_fee) {
            import_fee_val = msg.import_fee.value()->to_long();
            if (import_fee_val.value() == (~0ULL << 63)) {
                LOG(WARNING) << "Import fee of msg " << msg.hash.to_hex() << " is too large for bigint: " << msg.import_fee.value();
                import_fee_val = std::nullopt;
            }
        }
        import_fee_col->Append(import_fee_val);

        td::Bits256 body_hash = msg.body->get_hash().bits();
        body_hash_col->Append(td::base64_encode(body_hash.as_slice()));

        if (msg.init_state_boc) {
            td::Bits256 init_state_hash = msg.init_state->get_hash().bits();
            init_state_hash_col->Append(td::base64_encode(init_state_hash.as_slice()));
        } else {
            init_state_hash_col->Append(std::nullopt);
        }
    };

    for(const auto& task_ : insert_tasks_) {
        for(const auto& blk_ : task_.parsed_block_->blocks_) {
            for(const auto& tx_ : blk_.transactions) {
                if(tx_.in_msg) {
                    store_message(blk_, tx_, tx_.in_msg.value(), 0);
                }
                for(const auto& msg_ : tx_.out_msgs) {
                    store_message(blk_, tx_, msg_, 1);
                }
            }
        }
    }

    block.AppendColumn("tx_hash", tx_hash_col);
    block.AppendColumn("tx_lt", tx_lt_col);
    block.AppendColumn("tx_trace_id", tx_trace_id_col);
    block.AppendColumn("tx_account", tx_account_col);
    block.AppendColumn("tx_now", tx_now_col);
    block.AppendColumn("block_workchain", block_workchain_col);
    block.AppendColumn("block_shard", block_shard_col);
    block.AppendColumn("block_seqno", block_seqno_col);
    block.AppendColumn("mc_block_seqno", mc_block_seqno_col);
    block.AppendColumn("direction", direction_col);
    block.AppendColumn("hash", hash_col);
    block.AppendColumn("hash_norm", hash_norm_col);
    block.AppendColumn("source", source_col);
    block.AppendColumn("destination", destination_col);
    block.AppendColumn("value", value_col);
    block.AppendColumn("fwd_fee", fwd_fee_col);
    block.AppendColumn("ihr_fee", ihr_fee_col);
    block.AppendColumn("created_lt", created_lt_col);
    block.AppendColumn("created_at", created_at_col);
    block.AppendColumn("opcode", opcode_col);
    block.AppendColumn("ihr_disabled", ihr_disabled_col);
    block.AppendColumn("bounce", bounce_col);
    block.AppendColumn("bounced", bounced_col);
    block.AppendColumn("import_fee", import_fee_col);
    block.AppendColumn("body_hash", body_hash_col);
    block.AppendColumn("init_state_hash", init_state_hash_col);

    client.Insert("messages", block);
}

void InsertBatchClickhouse::insert_account_states(clickhouse::Client &client) {
    using namespace clickhouse;
    clickhouse::Block block;
    auto hash_col = std::make_shared<ColumnFixedString>(44);
    auto account_col = std::make_shared<ColumnString>();
    auto timestamp_col = std::make_shared<ColumnUInt32>();
    auto balance_col = std::make_shared<ColumnUInt64>();
    auto account_status_col = std::make_shared<ColumnEnum8>(Type::CreateEnum8({{"uninit", 0}, {"frozen", 1}, {"active", 2}, {"nonexist", 3}}));
    auto frozen_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto code_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto data_hash_col = std::make_shared<ColumnNullableT<ColumnFixedString>>(44);
    auto last_trans_lt_col = std::make_shared<ColumnUInt64>();

    std::unordered_map<block::StdAddress, const schema::AccountState*> account_states;

    for(const auto& task_ : insert_tasks_) {
        for (const auto& state_: task_.parsed_block_->account_states_) {
            if (auto it = account_states.find(state_.account); it == account_states.end()) {
                account_states.insert({state_.account, &state_});
            } else if (it->second->last_trans_lt < state_.last_trans_lt) {
                account_states.insert_or_assign(it->first, &state_);
            }
        }
    }
    for (const auto& it : account_states) {
        auto& state_ = *it.second;
        std::optional<std::string> frozen_hash;
        if (state_.frozen_hash) {
            frozen_hash = td::base64_encode(state_.frozen_hash.value().as_slice());
        }
        std::optional<std::string> code_hash;
        if (state_.code_hash) {
            code_hash = td::base64_encode(state_.code_hash.value().as_slice());
        }
        std::optional<std::string> data_hash;
        if (state_.data_hash) {
            data_hash = td::base64_encode(state_.data_hash.value().as_slice());
        }

        hash_col->Append(td::base64_encode(state_.hash.as_slice()));
        account_col->Append(convert::to_raw_address(state_.account));
        timestamp_col->Append(state_.timestamp);
        balance_col->Append(state_.balance.grams->to_long());
        account_status_col->Append(state_.account_status);
        frozen_hash_col->Append(frozen_hash);
        code_hash_col->Append(code_hash);
        data_hash_col->Append(data_hash);
        last_trans_lt_col->Append(state_.last_trans_lt);
    }
    block.AppendColumn("hash", hash_col);
    block.AppendColumn("account", account_col);
    block.AppendColumn("timestamp", timestamp_col);
    block.AppendColumn("balance", balance_col);
    block.AppendColumn("account_status", account_status_col);
    block.AppendColumn("frozen_hash", frozen_hash_col);
    block.AppendColumn("code_hash", code_hash_col);
    block.AppendColumn("data_hash", data_hash_col);
    block.AppendColumn("last_trans_lt", last_trans_lt_col);

    client.Insert("latest_account_states", block);
}


void InsertBatchClickhouse::insert_nfts(clickhouse::Client &client) {
    std::unordered_map<block::StdAddress, schema::NFTCollectionDataV2> collections;
    std::unordered_map<block::StdAddress, schema::NFTItemDataV2> items;

    for (const auto& task : insert_tasks_) {
        for(const auto& item : task.parsed_block_->get_accounts_v2<schema::NFTCollectionDataV2>()) {
            auto existing = collections.find(item.address);
            if (existing == collections.end()) {
                collections[item.address] = item;
            } else {
                if (existing->second.last_transaction_lt < item.last_transaction_lt) {
                    collections[item.address] = item;
                }
            }
        }
        for(const auto& item : task.parsed_block_->get_accounts_v2<schema::NFTItemDataV2>()) {
            auto existing = items.find(item.address);
            if (existing == items.end()) {
                items[item.address] = item;
            } else {
                if (existing->second.last_transaction_lt < item.last_transaction_lt) {
                    items[item.address] = item;
                }
            }
        }
    }


    using namespace clickhouse;

    {
        clickhouse::Block block;
        auto address = std::make_shared<ColumnString>();
        auto next_item_index = std::make_shared<ColumnNullableT<ColumnString>>();
        auto owner_address = std::make_shared<ColumnNullableT<ColumnString>>();
        auto collection_content = std::make_shared<ColumnMapT<ColumnString, ColumnString>>(
            std::make_shared<ColumnString>(),
            std::make_shared<ColumnString>()
        );
        auto data_hash = std::make_shared<ColumnFixedString>(44);
        auto code_hash = std::make_shared<ColumnFixedString>(44);
        auto last_transaction_lt = std::make_shared<ColumnUInt64>();
        auto last_transaction_now = std::make_shared<ColumnUInt32>();

        for (const auto& [addr, collection] : collections) {
            address->Append(convert::to_raw_address(collection.address));
            if (collection.next_item_index.not_null()) {
                next_item_index->Append(collection.next_item_index->to_dec_string());
            } else {
                LOG(ERROR) << "Collection " << collection.address << " has null in next_item_index!";
                next_item_index->Append(std::nullopt);
            }
            owner_address->Append(convert::to_raw_address(collection.owner_address));
            if (collection.collection_content) {
                collection_content->Append(collection.collection_content.value());
            } else {
                collection_content->Append(std::map<std::string, std::string>());
            }
            data_hash->Append(td::base64_encode(collection.data_hash.as_slice()));
            code_hash->Append(td::base64_encode(collection.code_hash.as_slice()));
            last_transaction_lt->Append(collection.last_transaction_lt);
            last_transaction_now->Append(collection.last_transaction_now);
        }

        block.AppendColumn("address", address);
        block.AppendColumn("next_item_index", next_item_index);
        block.AppendColumn("owner_address", owner_address);
        block.AppendColumn("collection_content", collection_content);
        block.AppendColumn("data_hash", data_hash);
        block.AppendColumn("code_hash", code_hash);
        block.AppendColumn("last_transaction_lt", last_transaction_lt);
        block.AppendColumn("last_transaction_now", last_transaction_now);

        client.Insert("nft_collections", block);
    }
    {
        clickhouse::Block block;
        auto address = std::make_shared<ColumnString>();
        auto init = std::make_shared<ColumnUInt8>();
        auto nft_index = std::make_shared<ColumnString>();
        auto collection_address = std::make_shared<ColumnNullableT<ColumnString>>();
        auto owner_address = std::make_shared<ColumnNullableT<ColumnString>>();
        auto content = std::make_shared<ColumnMapT<ColumnString, ColumnString>>(
            std::make_shared<ColumnString>(),
            std::make_shared<ColumnString>()
        );
        auto last_transaction_lt = std::make_shared<ColumnUInt64>();
        auto last_transaction_now = std::make_shared<ColumnUInt32>();
        auto code_hash = std::make_shared<ColumnFixedString>(44);
        auto data_hash = std::make_shared<ColumnFixedString>(44);

        for (const auto& [addr, item] : items) {
            address->Append(convert::to_raw_address(item.address));
            init->Append(item.init);
            if (item.index.not_null()) {
                nft_index->Append(item.index->to_dec_string());
            } else {
                nft_index->Append("");
            }
            collection_address->Append(convert::to_raw_address(item.collection_address));
            owner_address->Append(convert::to_raw_address(item.owner_address));
            if (item.content) {
                content->Append(item.content.value());
            } else {
                content->Append(std::map<std::string, std::string>());
            }
            last_transaction_lt->Append(item.last_transaction_lt);
            last_transaction_now->Append(item.last_transaction_now);
            code_hash->Append(td::base64_encode(item.code_hash.as_slice()));
            data_hash->Append(td::base64_encode(item.data_hash.as_slice()));
        }

        block.AppendColumn("address", address);
        block.AppendColumn("init", init);
        block.AppendColumn("nft_index", nft_index);
        block.AppendColumn("collection_address", collection_address);
        block.AppendColumn("owner_address", owner_address);
        block.AppendColumn("content", content);
        block.AppendColumn("last_transaction_lt", last_transaction_lt);
        block.AppendColumn("last_transaction_now", last_transaction_now);
        block.AppendColumn("code_hash", code_hash);
        block.AppendColumn("data_hash", data_hash);

        client.Insert("nft_items", block);
    }
    {
        clickhouse::Block block;
        auto transaction_hash = std::make_shared<ColumnFixedString>(44);
        auto transaction_lt = std::make_shared<ColumnUInt64>();
        auto transaction_now = std::make_shared<ColumnUInt32>();
        auto transaction_aborted = std::make_shared<ColumnUInt8>();
        auto query_id = std::make_shared<ColumnUInt64>();
        auto nft_item = std::make_shared<ColumnString>();
        auto nft_item_index = std::make_shared<ColumnString>();
        auto nft_collection = std::make_shared<ColumnNullableT<ColumnString>>();
        auto old_owner = std::make_shared<ColumnNullableT<ColumnString>>();
        auto new_owner = std::make_shared<ColumnNullableT<ColumnString>>();
        auto response_destination = std::make_shared<ColumnString>();
        auto custom_payload = std::make_shared<ColumnNullableT<ColumnString>>();
        auto forward_amount = std::make_shared<ColumnNullableT<ColumnString>>();
        auto forward_payload = std::make_shared<ColumnNullableT<ColumnString>>();
        auto trace_id = std::make_shared<ColumnString>();
        auto mc_seqno = std::make_shared<ColumnInt32>();

        for (const auto& task : insert_tasks_) {
            for (const auto& transfer : task.parsed_block_->get_events<schema::NFTTransfer>()) {
                auto custom_payload_boc_r = convert::to_bytes(transfer.custom_payload);
                auto custom_payload_boc = custom_payload_boc_r.is_ok() ? custom_payload_boc_r.move_as_ok() : std::nullopt;

                auto forward_payload_boc_r = convert::to_bytes(transfer.forward_payload);
                auto forward_payload_boc = forward_payload_boc_r.is_ok() ? forward_payload_boc_r.move_as_ok() : std::nullopt;

                std::string nft_item_index_value;
                std::optional<block::StdAddress> nft_collection_value;
                {
                    auto item = items.find(transfer.nft_item);
                    if (item != items.end()) {
                        if (item->second.index.not_null()) {
                            nft_item_index_value = item->second.index->to_dec_string();
                        }
                        nft_collection_value = item->second.collection_address;
                    }
                }

                transaction_hash->Append(td::base64_encode(transfer.transaction_hash.as_slice()));
                transaction_lt->Append(transfer.transaction_lt);
                transaction_now->Append(transfer.transaction_now);
                transaction_aborted->Append(transfer.transaction_aborted);
                query_id->Append(transfer.query_id);
                nft_item->Append(convert::to_raw_address(transfer.nft_item));
                nft_item_index->Append(nft_item_index_value);
                nft_collection->Append(convert::to_raw_address(nft_collection_value));
                old_owner->Append(transfer.old_owner);
                new_owner->Append(transfer.new_owner);
                response_destination->Append(transfer.response_destination);
                custom_payload->Append(custom_payload_boc);
                if (transfer.forward_amount.not_null()) {
                    forward_amount->Append(transfer.forward_amount->to_dec_string());
                } else {
                    forward_amount->Append(std::nullopt);
                }
                forward_payload->Append(forward_payload_boc);
                trace_id->Append(td::base64_encode(transfer.trace_id.as_slice()));
                mc_seqno->Append(transfer.mc_seqno);
            }
        }
        block.AppendColumn("transaction_hash", transaction_hash);
        block.AppendColumn("transaction_lt", transaction_lt);
        block.AppendColumn("transaction_now", transaction_now);
        block.AppendColumn("transaction_aborted", transaction_aborted);
        block.AppendColumn("query_id", query_id);
        block.AppendColumn("nft_item", nft_item);
        block.AppendColumn("nft_item_index", nft_item_index);
        block.AppendColumn("nft_collection", nft_collection);
        block.AppendColumn("old_owner", old_owner);
        block.AppendColumn("new_owner", new_owner);
        block.AppendColumn("response_destination", response_destination);
        block.AppendColumn("custom_payload", custom_payload);
        block.AppendColumn("forward_amount", forward_amount);
        block.AppendColumn("forward_payload", forward_payload);
        block.AppendColumn("trace_id", trace_id);
        block.AppendColumn("mc_seqno", mc_seqno);
        client.Insert("nft_transfers", block);
    }
}

void InsertBatchClickhouse::insert_jettons(clickhouse::Client &client) {
    std::unordered_map<block::StdAddress, schema::JettonMasterDataV2> masters;
    std::unordered_map<block::StdAddress, schema::JettonWalletDataV2> wallets;

    for (const auto& task : insert_tasks_) {
        for(const auto& item : task.parsed_block_->get_accounts_v2<schema::JettonMasterDataV2>()) {
            auto existing = masters.find(item.address);
            if (existing == masters.end()) {
                masters[item.address] = item;
            } else {
                if (existing->second.last_transaction_lt < item.last_transaction_lt) {
                    masters[item.address] = item;
                }
            }
        }
        for(const auto& item : task.parsed_block_->get_accounts_v2<schema::JettonWalletDataV2>()) {
            auto existing = wallets.find(item.address);
            if (existing == wallets.end()) {
                wallets[item.address] = item;
            } else {
                if (existing->second.last_transaction_lt < item.last_transaction_lt) {
                    wallets[item.address] = item;
                }
            }
        }
    }

    using namespace clickhouse;
    {
        clickhouse::Block block;
        auto address = std::make_shared<ColumnString>();
        auto total_supply = std::make_shared<ColumnString>();
        auto mintable = std::make_shared<ColumnUInt8>();
        auto admin_address = std::make_shared<ColumnNullableT<ColumnString>>();
        auto jetton_content = std::make_shared<ColumnMapT<ColumnString, ColumnString>>(
            std::make_shared<ColumnString>(),
            std::make_shared<ColumnString>()
        );
        auto jetton_wallet_code_hash = std::make_shared<ColumnFixedString>(44);
        auto data_hash = std::make_shared<ColumnFixedString>(44);
        auto code_hash = std::make_shared<ColumnFixedString>(44);
        auto last_transaction_lt = std::make_shared<ColumnUInt64>();
        auto last_transaction_now = std::make_shared<ColumnUInt32>();

        for (const auto& [addr, master] : masters) {
            address->Append(convert::to_raw_address(master.address));
            if (master.total_supply.not_null()) {
                total_supply->Append(master.total_supply->to_dec_string());
            } else {
                LOG(ERROR) << "Jetton master " << master.address << " has null in total_supply!";
                total_supply->Append("-1");
            }
            mintable->Append(master.mintable);
            admin_address->Append(convert::to_raw_address(master.admin_address));
            if (master.jetton_content) {
                jetton_content->Append(master.jetton_content.value());
            } else {
                jetton_content->Append(std::map<std::string, std::string>());
            }
            jetton_wallet_code_hash->Append(td::base64_encode(master.jetton_wallet_code_hash.as_slice()));
            data_hash->Append(td::base64_encode(master.data_hash.as_slice()));
            code_hash->Append(td::base64_encode(master.code_hash.as_slice()));
            last_transaction_lt->Append(master.last_transaction_lt);
            last_transaction_now->Append(master.last_transaction_now);
        }

        block.AppendColumn("address", address);
        block.AppendColumn("total_supply", total_supply);
        block.AppendColumn("mintable", mintable);
        block.AppendColumn("admin_address", admin_address);
        block.AppendColumn("jetton_content", jetton_content);
        block.AppendColumn("data_hash", data_hash);
        block.AppendColumn("code_hash", code_hash);
        block.AppendColumn("last_transaction_lt", last_transaction_lt);
        block.AppendColumn("last_transaction_now", last_transaction_now);

        client.Insert("jetton_masters", block);
    }
    {
        clickhouse::Block block;
        auto address = std::make_shared<ColumnString>();
        auto balance = std::make_shared<ColumnString>();
        auto owner = std::make_shared<ColumnString>();
        auto jetton = std::make_shared<ColumnString>();
        auto last_transaction_lt = std::make_shared<ColumnUInt64>();
        auto last_transaction_now = std::make_shared<ColumnUInt32>();
        auto code_hash = std::make_shared<ColumnFixedString>(44);
        auto data_hash = std::make_shared<ColumnFixedString>(44);

        for (const auto& [addr, wallet] : wallets) {
            address->Append(convert::to_raw_address(wallet.address));
            if (wallet.balance.not_null()) {
                balance->Append(wallet.balance->to_dec_string());
            } else {
                balance->Append("0");
            }
            owner->Append(convert::to_raw_address(wallet.owner));
            jetton->Append(convert::to_raw_address(wallet.jetton));
            last_transaction_lt->Append(wallet.last_transaction_lt);
            last_transaction_now->Append(wallet.last_transaction_now);
            code_hash->Append(td::base64_encode(wallet.code_hash.as_slice()));
            data_hash->Append(td::base64_encode(wallet.data_hash.as_slice()));
        }

        block.AppendColumn("address", address);
        block.AppendColumn("balance", balance);
        block.AppendColumn("owner", owner);
        block.AppendColumn("jetton", jetton);
        block.AppendColumn("last_transaction_lt", last_transaction_lt);
        block.AppendColumn("last_transaction_now", last_transaction_now);
        block.AppendColumn("code_hash", code_hash);
        block.AppendColumn("data_hash", data_hash);

        client.Insert("jetton_wallets", block);
    }
    {
        clickhouse::Block block;
        auto transaction_hash = std::make_shared<ColumnFixedString>(44);
        auto transaction_lt = std::make_shared<ColumnUInt64>();
        auto transaction_now = std::make_shared<ColumnUInt32>();
        auto transaction_aborted = std::make_shared<ColumnUInt8>();
        auto query_id = std::make_shared<ColumnUInt64>();
        auto amount = std::make_shared<ColumnString>();
        auto source = std::make_shared<ColumnString>();
        auto destination = std::make_shared<ColumnString>();
        auto jetton_wallet = std::make_shared<ColumnString>();
        auto jetton_master = std::make_shared<ColumnNullableT<ColumnString>>();
        auto response_destination = std::make_shared<ColumnString>();
        auto custom_payload = std::make_shared<ColumnNullableT<ColumnString>>();
        auto forward_ton_amount = std::make_shared<ColumnNullableT<ColumnString>>();
        auto forward_payload = std::make_shared<ColumnNullableT<ColumnString>>();
        auto trace_id = std::make_shared<ColumnString>();
        auto mc_seqno = std::make_shared<ColumnInt32>();

        for (const auto& task : insert_tasks_) {
            for (const auto& transfer : task.parsed_block_->get_events<schema::JettonTransfer>()) {
                auto custom_payload_boc_r = convert::to_bytes(transfer.custom_payload);
                auto custom_payload_boc = custom_payload_boc_r.is_ok() ? custom_payload_boc_r.move_as_ok() : std::nullopt;

                auto forward_payload_boc_r = convert::to_bytes(transfer.forward_payload);
                auto forward_payload_boc = forward_payload_boc_r.is_ok() ? forward_payload_boc_r.move_as_ok() : std::nullopt;

                std::optional<block::StdAddress> jetton_master_address;
                {
                    auto r_addr = block::StdAddress::parse(transfer.jetton_wallet);
                    if (r_addr.is_ok()) {
                        auto addr = r_addr.move_as_ok();
                        auto item = wallets.find(addr);
                        if (item != wallets.end()) {
                            jetton_master_address = item->second.jetton;
                        }
                    }
                }

                transaction_hash->Append(td::base64_encode(transfer.transaction_hash.as_slice()));
                transaction_lt->Append(transfer.transaction_lt);
                transaction_now->Append(transfer.transaction_now);
                transaction_aborted->Append(transfer.transaction_aborted);
                query_id->Append(transfer.query_id);
                if (transfer.amount.not_null()) {
                    amount->Append(transfer.amount->to_dec_string());
                } else {
                    amount->Append("");
                }
                source->Append(transfer.source);
                destination->Append(transfer.destination);
                jetton_wallet->Append(transfer.jetton_wallet);
                jetton_master->Append(convert::to_raw_address(jetton_master_address));
                response_destination->Append(transfer.response_destination);
                custom_payload->Append(custom_payload_boc);
                if (transfer.forward_ton_amount.not_null()) {
                    forward_ton_amount->Append(transfer.forward_ton_amount->to_dec_string());
                } else {
                    forward_ton_amount->Append(std::nullopt);
                }
                forward_payload->Append(forward_payload_boc);
                trace_id->Append(td::base64_encode(transfer.trace_id.as_slice()));
                mc_seqno->Append(transfer.mc_seqno);
            }
        }
        block.AppendColumn("transaction_hash", transaction_hash);
        block.AppendColumn("transaction_lt", transaction_lt);
        block.AppendColumn("transaction_now", transaction_now);
        block.AppendColumn("transaction_aborted", transaction_aborted);
        block.AppendColumn("query_id", query_id);
        block.AppendColumn("amount", amount);
        block.AppendColumn("source", source);
        block.AppendColumn("destination", destination);
        block.AppendColumn("jetton_wallet", jetton_wallet);
        block.AppendColumn("jetton_master", jetton_master);
        block.AppendColumn("response_destination", response_destination);
        block.AppendColumn("custom_payload", custom_payload);
        block.AppendColumn("forward_ton_amount", forward_ton_amount);
        block.AppendColumn("forward_payload", forward_payload);
        block.AppendColumn("trace_id", trace_id);
        block.AppendColumn("mc_seqno", mc_seqno);

        client.Insert("jetton_transfers", block);
    }
    {
        clickhouse::Block block;
        auto transaction_hash = std::make_shared<ColumnFixedString>(44);
        auto transaction_lt = std::make_shared<ColumnUInt64>();
        auto transaction_now = std::make_shared<ColumnUInt32>();
        auto transaction_aborted = std::make_shared<ColumnUInt8>();
        auto query_id = std::make_shared<ColumnUInt64>();
        auto owner = std::make_shared<ColumnString>();
        auto jetton_wallet = std::make_shared<ColumnString>();
        auto jetton_master = std::make_shared<ColumnNullableT<ColumnString>>();
        auto amount = std::make_shared<ColumnString>();
        auto response_destination = std::make_shared<ColumnString>();
        auto custom_payload = std::make_shared<ColumnNullableT<ColumnString>>();
        auto trace_id = std::make_shared<ColumnString>();
        auto mc_seqno = std::make_shared<ColumnInt32>();
        
        for (const auto& task : insert_tasks_) {
            for (const auto& burn : task.parsed_block_->get_events<schema::JettonBurn>()) {
                auto custom_payload_boc_r = convert::to_bytes(burn.custom_payload);
                auto custom_payload_boc = custom_payload_boc_r.is_ok() ? custom_payload_boc_r.move_as_ok() : std::nullopt;

                std::optional<block::StdAddress> jetton_master_address;
                {
                    auto r_addr = block::StdAddress::parse(burn.jetton_wallet);
                    if (r_addr.is_ok()) {
                        auto addr = r_addr.move_as_ok();
                        auto item = wallets.find(addr);
                        if (item != wallets.end()) {
                            jetton_master_address = item->second.jetton;
                        }
                    }
                }

                transaction_hash->Append(td::base64_encode(burn.transaction_hash.as_slice()));
                transaction_lt->Append(burn.transaction_lt);
                transaction_now->Append(burn.transaction_now);
                transaction_aborted->Append(burn.transaction_aborted);
                query_id->Append(burn.query_id);
                owner->Append(burn.owner);
                jetton_wallet->Append(burn.jetton_wallet);
                jetton_master->Append(convert::to_raw_address(jetton_master_address));
                if (burn.amount.not_null()) {
                    amount->Append(burn.amount->to_dec_string());
                } else {
                    amount->Append("0");
                }
                response_destination->Append(burn.response_destination);
                custom_payload->Append(custom_payload_boc);
                trace_id->Append(td::base64_encode(burn.trace_id.as_slice()));
                mc_seqno->Append(burn.mc_seqno);
            }
        }
        block.AppendColumn("transaction_hash", transaction_hash);
        block.AppendColumn("transaction_lt", transaction_lt);
        block.AppendColumn("transaction_now", transaction_now);
        block.AppendColumn("transaction_aborted", transaction_aborted);
        block.AppendColumn("query_id", query_id);
        block.AppendColumn("owner", owner);
        block.AppendColumn("jetton_wallet", jetton_wallet);
        block.AppendColumn("jetton_master", jetton_master);
        block.AppendColumn("amount", amount);
        block.AppendColumn("response_destination", response_destination);
        block.AppendColumn("custom_payload", custom_payload);
        block.AppendColumn("trace_id", trace_id);
        block.AppendColumn("mc_seqno", mc_seqno);
        
        client.Insert("jetton_burns", block);
    }
}

void InsertManagerClickhouse::get_trace_inventory(std::uint32_t from_seqno, std::uint32_t to_seqno,
                                                 td::Promise<std::vector<TraceInventoryRow>> promise) {
    promise.set_error(td::Status::Error("not supported"));
}

void InsertManagerClickhouse::get_partitioned_seqno_bounds(
    td::Promise<std::pair<std::uint32_t, std::uint32_t>> promise) {
    promise.set_error(td::Status::Error("not supported"));
}
