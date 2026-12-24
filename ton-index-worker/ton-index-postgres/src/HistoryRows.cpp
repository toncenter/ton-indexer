#include "HistoryRows.h"

#include "CopyBinaryRows.h"
#include "CreatePqKeys.h"
#include "DataParser.h"
#include "GramstatPostgres.h"
#include "TokenStatesPostgres.h"
#include "ValidatorRoundResultsPostgres.h"
#include "convert-utils.h"
#include "postgresql_tools.h"
#include "td/utils/JsonBuilder.h"
#include "vm/cells/CellBuilder.h"

#include <algorithm>
#include <map>
#include <stdexcept>
#include <unordered_map>

std::string extra_currencies_to_json_string(const std::map<uint32_t, td::RefInt256> &extra_currencies) {
  td::JsonBuilder extra_currencies_json;
  auto obj = extra_currencies_json.enter_object();
  for (auto &currency : extra_currencies) {
    obj(std::to_string(currency.first), currency.second->to_dec_string());
  }
  obj.leave();

  return extra_currencies_json.string_builder().as_cslice().str();
}

#define PREPARED_ROW_AS_TUPLE(...) \
  auto as_tuple() const { \
    return std::tie(__VA_ARGS__); \
  }
struct PreparedJettonTransferRow {
  td::Bits256 tx_hash;
  uint64_t tx_lt;
  uint32_t tx_now;
  bool tx_aborted;
  uint32_t mc_seqno;
  uint64_t query_id;
  td::RefInt256 amount;
  std::string source;
  std::string destination;
  std::string jetton_wallet_address;
  std::string jetton_master_address;
  std::string response_destination;
  std::optional<std::string> custom_payload;
  td::RefInt256 forward_ton_amount;
  std::optional<std::string> forward_payload;
  td::Bits256 trace_id;

  PREPARED_ROW_AS_TUPLE(tx_hash, tx_lt, tx_now, tx_aborted, mc_seqno, query_id, amount, source, destination,
                        jetton_wallet_address, jetton_master_address, response_destination, custom_payload,
                        forward_ton_amount, forward_payload, trace_id);
};

struct PreparedJettonBurnRow {
  td::Bits256 tx_hash;
  uint64_t tx_lt;
  uint32_t tx_now;
  bool tx_aborted;
  uint32_t mc_seqno;
  uint64_t query_id;
  std::string owner;
  std::string jetton_wallet_address;
  std::string jetton_master_address;
  td::RefInt256 amount;
  std::string response_destination;
  std::optional<std::string> custom_payload;
  td::Bits256 trace_id;

  PREPARED_ROW_AS_TUPLE(tx_hash, tx_lt, tx_now, tx_aborted, mc_seqno, query_id, owner, jetton_wallet_address,
                        jetton_master_address, amount, response_destination, custom_payload, trace_id);
};

struct PreparedNftTransferRow {
  td::Bits256 tx_hash;
  uint64_t tx_lt;
  uint32_t tx_now;
  bool tx_aborted;
  uint32_t mc_seqno;
  uint64_t query_id;
  block::StdAddress nft_item_address;
  td::RefInt256 nft_item_index;
  std::optional<std::string> nft_collection_address;
  std::string old_owner;
  std::string new_owner;
  std::string response_destination;
  std::optional<std::string> custom_payload;
  td::RefInt256 forward_amount;
  std::optional<std::string> forward_payload;
  td::Bits256 trace_id;

  PREPARED_ROW_AS_TUPLE(tx_hash, tx_lt, tx_now, tx_aborted, mc_seqno, query_id, nft_item_address,
                        nft_item_index, nft_collection_address, old_owner, new_owner, response_destination,
                        custom_payload, forward_amount, forward_payload, trace_id);
};

struct PreparedTraceRow {
  td::Bits256 trace_id;
  std::optional<td::Bits256> external_hash;
  std::optional<td::Bits256> external_hash_norm;
  std::int32_t mc_seqno_start;
  std::int32_t mc_seqno_end;
  std::uint64_t start_lt;
  std::uint32_t start_utime;
  std::uint64_t end_lt;
  std::uint32_t end_utime;
  std::int64_t edges;
  std::int64_t nodes;

  PREPARED_ROW_AS_TUPLE(trace_id, external_hash, external_hash_norm, mc_seqno_start, mc_seqno_end, start_lt,
                        start_utime, end_lt, end_utime, edges, nodes);
};

#undef PREPARED_ROW_AS_TUPLE

struct HistoryEvents {
  std::vector<PreparedJettonTransferRow> jetton_transfers;
  std::vector<PreparedJettonBurnRow> jetton_burns;
  std::vector<PreparedNftTransferRow> nft_transfers;

  std::vector<PreparedTraceRow> traces;
};

static std::optional<std::string> payload_boc(const td::Ref<vm::Cell>& cell) {
  auto result = convert::to_bytes(cell);
  if (result.is_error()) {
    throw std::runtime_error("Cannot serialize event payload: " + result.error().message().str());
  }
  return result.move_as_ok();
}

std::shared_ptr<HistoryEvents> prepare_history_events(const std::vector<InsertTaskStruct>& insert_tasks) {
  auto events = std::make_shared<HistoryEvents>();
  auto& prepared_batch = *events;
  for (const auto& task : insert_tasks) {
    for (const auto& transfer : task.parsed_block_->get_events<schema::JettonTransfer>()) {
      auto custom_payload_boc = payload_boc(transfer.custom_payload);

      auto forward_payload_boc = payload_boc(transfer.forward_payload);

      prepared_batch.jetton_transfers.push_back(PreparedJettonTransferRow{
        .tx_hash = transfer.transaction_hash,
        .tx_lt = transfer.transaction_lt,
        .tx_now = transfer.transaction_now,
        .tx_aborted = transfer.transaction_aborted,
        .mc_seqno = transfer.mc_seqno,
        .query_id = transfer.query_id,
        .amount = transfer.amount,
        .source = transfer.source,
        .destination = transfer.destination,
        .jetton_wallet_address = transfer.jetton_wallet,
        .jetton_master_address = transfer.jetton_master,
        .response_destination = transfer.response_destination,
        .custom_payload = std::move(custom_payload_boc),
        .forward_ton_amount = transfer.forward_ton_amount,
        .forward_payload = std::move(forward_payload_boc),
        .trace_id = transfer.trace_id,
      });
    }

    for (const auto& burn : task.parsed_block_->get_events<schema::JettonBurn>()) {
      auto custom_payload_boc = payload_boc(burn.custom_payload);

      prepared_batch.jetton_burns.push_back(PreparedJettonBurnRow{
        .tx_hash = burn.transaction_hash,
        .tx_lt = burn.transaction_lt,
        .tx_now = burn.transaction_now,
        .tx_aborted = burn.transaction_aborted,
        .mc_seqno = burn.mc_seqno,
        .query_id = burn.query_id,
        .owner = burn.owner,
        .jetton_wallet_address = burn.jetton_wallet,
        .jetton_master_address = burn.jetton_master,
        .amount = burn.amount,
        .response_destination = burn.response_destination,
        .custom_payload = std::move(custom_payload_boc),
        .trace_id = burn.trace_id,
      });
    }

    for (const auto& transfer : task.parsed_block_->get_events<schema::NFTTransfer>()) {
      auto custom_payload_boc = payload_boc(transfer.custom_payload);

      auto forward_payload_boc = payload_boc(transfer.forward_payload);

      prepared_batch.nft_transfers.push_back(PreparedNftTransferRow{
        .tx_hash = transfer.transaction_hash,
        .tx_lt = transfer.transaction_lt,
        .tx_now = transfer.transaction_now,
        .tx_aborted = transfer.transaction_aborted,
        .mc_seqno = transfer.mc_seqno,
        .query_id = transfer.query_id,
        .nft_item_address = transfer.nft_item,
        .nft_item_index = transfer.nft_item_index,
        .nft_collection_address = transfer.nft_collection,
        .old_owner = transfer.old_owner,
        .new_owner = transfer.new_owner,
        .response_destination = transfer.response_destination,
        .custom_payload = std::move(custom_payload_boc),
        .forward_amount = transfer.forward_amount,
        .forward_payload = std::move(forward_payload_boc),
        .trace_id = transfer.trace_id,
      });
    }
  }

  std::map<td::Bits256, const schema::Trace*> completed;
  for (const auto& task : insert_tasks) {
    for (const auto& trace : task.parsed_block_->traces_) {
      if (trace.state != schema::Trace::State::complete) continue;
      auto& current = completed[trace.trace_id];
      if (!current || current->end_lt < trace.end_lt) current = &trace;
    }
  }
  for (const auto& [_, trace_ptr] : completed) {
    const auto& trace = *trace_ptr;
    prepared_batch.traces.push_back(PreparedTraceRow{
      .trace_id = trace.trace_id,
      .external_hash = trace.external_hash,
      .external_hash_norm = (trace.external_hash_norm.has_value() && trace.external_hash_norm != trace.external_hash)
        ? trace.external_hash_norm
        : std::nullopt,
      .mc_seqno_start = trace.mc_seqno_start,
      .mc_seqno_end = trace.mc_seqno_end,
      .start_lt = trace.start_lt,
      .start_utime = trace.start_utime,
      .end_lt = trace.end_lt,
      .end_utime = trace.end_utime,
      .edges = trace.edges_,
      .nodes = trace.nodes_,
    });
  }
  return events;
}

namespace {
std::string stringify(schema::ComputeSkipReason compute_skip_reason) {
  switch (compute_skip_reason) {
      case schema::ComputeSkipReason::cskip_no_state: return "no_state";
      case schema::ComputeSkipReason::cskip_bad_state: return "bad_state";
      case schema::ComputeSkipReason::cskip_no_gas: return "no_gas";
      case schema::ComputeSkipReason::cskip_suspended: return "suspended";
  };
  UNREACHABLE();
}

std::string stringify(schema::AccStatusChange acc_status_change) {
  switch (acc_status_change) {
      case schema::AccStatusChange::acst_unchanged: return "unchanged";
      case schema::AccStatusChange::acst_frozen: return "frozen";
      case schema::AccStatusChange::acst_deleted: return "deleted";
  };
  UNREACHABLE();
}

std::string stringify(schema::AccountStatus account_status)
{
  switch (account_status) {
      case schema::AccountStatus::frozen: return "frozen";
      case schema::AccountStatus::uninit: return "uninit";
      case schema::AccountStatus::active: return "active";
      case schema::AccountStatus::nonexist: return "nonexist";
  };
  UNREACHABLE();
}

void insert_blocks(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks, bool with_copy) {
  std::initializer_list<std::string_view> columns = {
    "workchain", "shard", "seqno", "root_hash", "file_hash", "mc_block_seqno",
    "global_id", "version", "after_merge", "before_split", "after_split", "want_merge", "want_split", "key_block",
    "vert_seqno_incr", "flags", "gen_utime", "start_lt", "end_lt", "validator_list_hash_short", "gen_catchain_seqno",
    "min_ref_mc_seqno", "prev_key_block_seqno", "vert_seqno", "master_ref_seqno", "rand_seed", "created_by", "tx_count", "prev_blocks",
    "transaction_fees", "import_fees", "created", "burned", "global_balance", "out_msg_queue_size"
  };
  PopulateTableStream stream(txn, "blocks", columns, 1000, with_copy);
  if (!with_copy) {
    configure_block_aggregates_upsert(stream);
  }

  // Prepare data
  for (const auto& task : tasks) {
    for (const auto& block : task.parsed_block_->blocks_) {
      auto tuple = std::make_tuple(
        block.workchain,
        block.shard,
        block.seqno,
        block.root_hash,
        block.file_hash,
        block.mc_block_seqno,
        block.global_id,
        block.version,
        block.after_merge,
        block.before_split,
        block.after_split,
        block.want_merge,
        block.want_split,
        block.key_block,
        block.vert_seqno_incr,
        block.flags,
        block.gen_utime,
        block.start_lt,
        block.end_lt,
        block.validator_list_hash_short,
        block.gen_catchain_seqno,
        block.min_ref_mc_seqno,
        block.prev_key_block_seqno,
        block.vert_seqno,
        block.master_ref_seqno,
        block.rand_seed,
        block.created_by,
        block.transactions.size(),
        block.prev_blocks,
        block.transaction_fees,
        block.import_fees,
        block.created,
        block.burned,
        block.global_balance,
        block.out_msg_queue_size
      );
      stream.insert_row(std::move(tuple));
    }
  }
  stream.finish();
}


void insert_shard_state(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks, bool with_copy) {
  std::initializer_list<std::string_view> columns = {
    "mc_seqno", "workchain", "shard", "seqno"
  };
  PopulateTableStream stream(txn, "shard_state", columns, 1000);
  if (!with_copy) {
    stream.setConflictDoNothing();
  }

  for (const auto& task : tasks) {
    for (const auto& shard : task.parsed_block_->shard_state_) {
      auto tuple = std::make_tuple(
        shard.mc_seqno,
        shard.workchain,
        shard.shard,
        shard.seqno
      );
      stream.insert_row(std::move(tuple));
    }
  }
  stream.finish();
}

template<typename... Tuples>
using tuple_cat_t = decltype(std::tuple_cat(std::declval<Tuples>()...));

// Post-states already come from the verified state_update / CellDB path in
// DataParser. Reuse them by hash, including for the next transaction, and
// resolve any remaining pre-states from the historical CellDB snapshot.
class HistoryStates {
  using Hash = std::optional<td::Bits256>;
  using Fields = std::tuple<std::optional<td::RefInt256>, std::optional<std::string>,
                            std::optional<std::string>, Hash, Hash, Hash>;

 public:
  explicit HistoryStates(const ParsedBlock& parsed) : parsed_(parsed) {
    for (const auto& state : parsed.account_states_) {
      known_.emplace(state.hash, &state);
    }
  }

  const Fields& get(const schema::Transaction& tx, bool before, bool intermediate) {
    const auto& hash = before ? tx.account_state_hash_before : tx.account_state_hash_after;
    auto [it, inserted] = cache_.try_emplace(hash);
    auto& row = it->second;
    if (inserted) {
      static const td::Bits256 none = vm::CellBuilder{}.store_long(0, 1).finalize()->get_hash().bits();
      if (hash == none) {
        row = Fields{td::make_refint(0), "{}", "nonexist", {}, {}, {}};
      } else if (auto known = known_.find(hash); known != known_.end()) {
        row = fields(*known->second, tx.account);
      } else if (parsed_.cell_db_reader_) {
        auto cell = parsed_.cell_db_reader_->load_cell(hash.as_slice());
        if (cell.is_ok()) {
          if (cell.ok()->get_hash() != vm::CellHash::from_slice(hash.as_slice())) {
            throw std::runtime_error("Account cell hash mismatch: " + hash.to_hex());
          }
          auto account = ParseQuery::parse_account(cell.move_as_ok(), tx.now, tx.prev_trans_hash, tx.prev_trans_lt);
          if (account.is_error()) throw std::runtime_error(account.error().message().str());
          row = fields(account.ok(), tx.account);
        }
      }
    }
    // Only the interior of a shard-block's chain may be absent from CellDB.
    if (!intermediate && !std::get<0>(row)) {
      throw std::runtime_error("Missing boundary account state " + hash.to_hex() + " for tx " + tx.hash.to_hex());
    }
    return row;
  }

 private:
  static Fields fields(const schema::AccountState& state, const block::StdAddress& address) {
    if (state.account != address) throw std::runtime_error("Account address mismatch: " + state.hash.to_hex());
    return {state.balance.grams, extra_currencies_to_json_string(state.balance.extra_currencies),
            state.account_status, state.frozen_hash, state.data_hash, state.code_hash};
  }

  const ParsedBlock& parsed_;
  std::unordered_map<td::Bits256, const schema::AccountState*> known_;
  std::unordered_map<td::Bits256, Fields> cache_;
};

void insert_transactions(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks, bool with_copy) {
  std::initializer_list<std::string_view> columns = {
    "account", "hash", "lt", "block_workchain", "block_shard", "block_seqno", "mc_block_seqno", "trace_id",
    "prev_trans_hash", "prev_trans_lt", "now", "orig_status", "end_status", "total_fees", "total_fees_extra_currencies",
    "account_state_hash_before", "account_state_hash_after",
    "account_state_balance_before", "account_state_balance_extra_currencies_before", "account_state_status_before",
    "account_state_frozen_hash_before", "account_state_data_hash_before", "account_state_code_hash_before",
    "account_state_balance_after", "account_state_balance_extra_currencies_after", "account_state_status_after",
    "account_state_frozen_hash_after", "account_state_data_hash_after", "account_state_code_hash_after",
    "descr", "aborted", "destroyed", "credit_first", "is_tock",
    "installed", "storage_fees_collected", "storage_fees_due", "storage_status_change", "credit_due_fees_collected",
    "credit", "credit_extra_currencies", "compute_skipped", "skipped_reason", "compute_success", "compute_msg_state_used",
    "compute_account_activated", "compute_gas_fees", "compute_gas_used", "compute_gas_limit", "compute_gas_credit",
    "compute_mode", "compute_exit_code", "compute_exit_arg", "compute_vm_steps", "compute_vm_init_state_hash",
    "compute_vm_final_state_hash", "action_success", "action_valid", "action_no_funds", "action_status_change",
    "action_total_fwd_fees", "action_total_action_fees", "action_result_code", "action_result_arg", "action_tot_actions",
    "action_spec_actions", "action_skipped_actions", "action_msgs_created", "action_action_list_hash",
    "action_tot_msg_size_cells", "action_tot_msg_size_bits", "bounce", "bounce_msg_size_cells", "bounce_msg_size_bits",
    "bounce_req_fwd_fees", "bounce_msg_fees", "bounce_fwd_fees", "split_info_cur_shard_pfx_len", "split_info_acc_split_depth",
    "split_info_this_addr", "split_info_sibling_addr"
  };

  PopulateTableStream stream(txn, "transactions", columns, 1000, with_copy);
  if (!with_copy) {
    stream.setConflictDoNothing();
  }

  using storage_ph_tuple = std::tuple<std::optional<td::RefInt256>, std::optional<td::RefInt256>, std::optional<std::string>>;
  auto store_storage_ph = [&](const schema::TrStoragePhase& storage_ph) -> storage_ph_tuple {
    return {storage_ph.storage_fees_collected, storage_ph.storage_fees_due, stringify(storage_ph.status_change)};
  };
  auto store_empty_storage_ph = [&]() -> storage_ph_tuple {
    return {std::nullopt, std::nullopt, std::nullopt};
  };

  using credit_ph_tuple = std::tuple<std::optional<td::RefInt256>, std::optional<td::RefInt256>, std::optional<std::string>>;
  auto store_credit_ph = [](const schema::TrCreditPhase& credit_ph) -> credit_ph_tuple {
    return {credit_ph.due_fees_collected, credit_ph.credit.grams, extra_currencies_to_json_string(credit_ph.credit.extra_currencies)};
  };
  auto store_empty_credit_ph = [&]() -> credit_ph_tuple {
    return {std::nullopt, std::nullopt, std::nullopt};
  };

  using compute_ph_tuple = std::tuple<std::optional<bool>, std::optional<std::string>, std::optional<bool>, std::optional<bool>, std::optional<bool>,
                                      std::optional<td::RefInt256>, std::optional<uint64_t>, std::optional<uint64_t>, std::optional<size_t>,
                                      std::optional<int32_t>, std::optional<int32_t>, std::optional<int32_t>, std::optional<uint32_t>,
                                      std::optional<td::Bits256>, std::optional<td::Bits256>>;
  auto store_compute_ph = [&](const schema::TrComputePhase& compute_ph) -> compute_ph_tuple {
    return std::visit([&](auto&& arg) -> compute_ph_tuple {
      using T = std::decay_t<decltype(arg)>;
      if constexpr (std::is_same_v<T, schema::TrComputePhase_skipped>) {
        return {true, stringify(arg.reason), std::nullopt, std::nullopt, std::nullopt,
                std::nullopt, std::nullopt, std::nullopt, std::nullopt,
                std::nullopt, std::nullopt, std::nullopt, std::nullopt,
                std::nullopt, std::nullopt};
      } else if constexpr (std::is_same_v<T, schema::TrComputePhase_vm>) {
        return {false, std::nullopt, arg.success, arg.msg_state_used, arg.account_activated,
                arg.gas_fees, arg.gas_used, arg.gas_limit, arg.gas_credit,
                arg.mode, arg.exit_code, arg.exit_arg, arg.vm_steps,
                arg.vm_init_state_hash, arg.vm_final_state_hash};
      } else {
        UNREACHABLE();
      }
    }, compute_ph);
  };
  auto store_empty_compute_ph = [&]() -> compute_ph_tuple {
    return {std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt,
            std::nullopt, std::nullopt, std::nullopt, std::nullopt,
            std::nullopt, std::nullopt, std::nullopt, std::nullopt,
            std::nullopt, std::nullopt};
  };

  using action_ph_tuple = std::tuple<std::optional<bool>, std::optional<bool>, std::optional<bool>, std::optional<std::string>,
                                     std::optional<td::RefInt256>, std::optional<td::RefInt256>, std::optional<int32_t>, std::optional<int32_t>,
                                     std::optional<uint16_t>, std::optional<uint16_t>, std::optional<uint16_t>, std::optional<uint16_t>,
                                     std::optional<td::Bits256>, std::optional<uint64_t>, std::optional<uint64_t>>;
  auto store_action_ph = [&](const schema::TrActionPhase& action) -> action_ph_tuple {
    return {action.success, action.valid, action.no_funds, stringify(action.status_change),
            action.total_fwd_fees, action.total_action_fees, action.result_code, action.result_arg,
            action.tot_actions, action.spec_actions, action.skipped_actions, action.msgs_created,
            action.action_list_hash, action.tot_msg_size.cells, action.tot_msg_size.bits};
  };
  auto store_empty_action_ph = [&]() -> action_ph_tuple {
    return {std::nullopt, std::nullopt, std::nullopt, std::nullopt,
            std::nullopt, std::nullopt, std::nullopt, std::nullopt,
            std::nullopt, std::nullopt, std::nullopt, std::nullopt,
            std::nullopt, std::nullopt, std::nullopt};
  };

  using bounce_ph_tuple = std::tuple<std::optional<std::string>, std::optional<uint64_t>, std::optional<uint64_t>,
                                     std::optional<td::RefInt256>, std::optional<td::RefInt256>, std::optional<td::RefInt256>>;
  auto store_bounce_ph = [&](const schema::TrBouncePhase& bounce) -> bounce_ph_tuple {
    return std::visit([&](auto&& arg) -> bounce_ph_tuple {
      using T = std::decay_t<decltype(arg)>;
      if constexpr (std::is_same_v<T, schema::TrBouncePhase_negfunds>) {
        return {"negfunds", std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt};
      } else if constexpr (std::is_same_v<T, schema::TrBouncePhase_nofunds>) {
        return {"nofunds", arg.msg_size.cells, arg.msg_size.bits, arg.req_fwd_fees, std::nullopt, std::nullopt};
      } else if constexpr (std::is_same_v<T, schema::TrBouncePhase_ok>) {
        return {"ok", arg.msg_size.cells, arg.msg_size.bits, std::nullopt, arg.msg_fees, arg.fwd_fees};
      } else {
        UNREACHABLE();
      }
    }, bounce);
  };
  auto store_empty_bounce_ph = [&]() -> bounce_ph_tuple {
    return {std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt};
  };

  using split_info_tuple = std::tuple<std::optional<uint32_t>, std::optional<uint32_t>, std::optional<td::Bits256>, std::optional<td::Bits256>>;
  auto store_split_info = [&](const schema::SplitMergeInfo& split_info) -> split_info_tuple {
    return {split_info.cur_shard_pfx_len, split_info.acc_split_depth, split_info.this_addr, split_info.sibling_addr};
  };
  auto store_empty_split_info = [&]() -> split_info_tuple {
    return {std::nullopt, std::nullopt, std::nullopt, std::nullopt};
  };

  using transaction_descr_begin_tuple = std::tuple<std::string, std::optional<bool>, std::optional<bool>,
                                                   std::optional<bool>, std::optional<bool>, std::optional<bool>>;

  using transaction_descr = tuple_cat_t<transaction_descr_begin_tuple, storage_ph_tuple, credit_ph_tuple,
                                        compute_ph_tuple, action_ph_tuple, bounce_ph_tuple, split_info_tuple>;

  auto store_transaction_descr_ord = [&](const schema::TransactionDescr_ord& descr) -> transaction_descr {
    auto begin_tuple = std::make_tuple("ord", descr.aborted, descr.destroyed, descr.credit_first, std::nullopt, std::nullopt);
    auto storage_ph = descr.storage_ph ? store_storage_ph(descr.storage_ph.value()) : store_empty_storage_ph();
    auto credit_ph = descr.credit_ph ? store_credit_ph(descr.credit_ph.value()) : store_empty_credit_ph();
    auto compute_ph = store_compute_ph(descr.compute_ph);
    auto action_ph = descr.action ? store_action_ph(descr.action.value()) : store_empty_action_ph();
    auto bounce_ph = descr.bounce ? store_bounce_ph(descr.bounce.value()) : store_empty_bounce_ph();
    auto split_info = store_empty_split_info();
    return std::tuple_cat(std::move(begin_tuple), std::move(storage_ph), std::move(credit_ph),
                          std::move(compute_ph), std::move(action_ph), std::move(bounce_ph), std::move(split_info));
  };
  auto store_transaction_descr_storage = [&](const schema::TransactionDescr_storage& descr) -> transaction_descr {
    auto begin_tuple = std::make_tuple("storage", std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt);
    auto storage_ph = store_storage_ph(descr.storage_ph);
    auto credit_ph = store_empty_credit_ph();
    auto compute_ph = store_empty_compute_ph();
    auto action_ph = store_empty_action_ph();
    auto bounce_ph = store_empty_bounce_ph();
    auto split_info = store_empty_split_info();
    return std::tuple_cat(std::move(begin_tuple), std::move(storage_ph), std::move(credit_ph),
                          std::move(compute_ph), std::move(action_ph), std::move(bounce_ph), std::move(split_info));
  };
  auto store_transaction_descr_tick_tock = [&](const schema::TransactionDescr_tick_tock& descr) -> transaction_descr {
    auto begin_tuple = std::make_tuple("tick_tock", descr.aborted, descr.destroyed, std::nullopt, descr.is_tock, std::nullopt);
    auto storage_ph = store_storage_ph(descr.storage_ph);
    auto credit_ph = store_empty_credit_ph();
    auto compute_ph = store_compute_ph(descr.compute_ph);
    auto action_ph = descr.action ? store_action_ph(descr.action.value()) : store_empty_action_ph();
    auto bounce_ph = store_empty_bounce_ph();
    auto split_info = store_empty_split_info();
    return std::tuple_cat(std::move(begin_tuple), std::move(storage_ph), std::move(credit_ph),
                          std::move(compute_ph), std::move(action_ph), std::move(bounce_ph), std::move(split_info));
  };
  auto store_transaction_descr_split_prepare = [&](const schema::TransactionDescr_split_prepare& descr) -> transaction_descr {
    auto begin_tuple = std::make_tuple("split_prepare", descr.aborted, descr.destroyed, std::nullopt, std::nullopt, std::nullopt);
    auto storage_ph = descr.storage_ph ? store_storage_ph(descr.storage_ph.value()) : store_empty_storage_ph();
    auto credit_ph = store_empty_credit_ph();
    auto compute_ph = store_compute_ph(descr.compute_ph);
    auto action_ph = descr.action ? store_action_ph(descr.action.value()) : store_empty_action_ph();
    auto bounce_ph = store_empty_bounce_ph();
    auto split_info = store_split_info(descr.split_info);
    return std::tuple_cat(std::move(begin_tuple), std::move(storage_ph), std::move(credit_ph),
                          std::move(compute_ph), std::move(action_ph), std::move(bounce_ph), std::move(split_info));
  };
  auto store_transaction_descr_split_install = [&](const schema::TransactionDescr_split_install& descr) -> transaction_descr {
    auto begin_tuple = std::make_tuple("split_install", std::nullopt, std::nullopt, std::nullopt, std::nullopt, descr.installed);
    auto storage_pt = store_empty_storage_ph();
    auto credit_ph = store_empty_credit_ph();
    auto compute_ph = store_empty_compute_ph();
    auto action_ph = store_empty_action_ph();
    auto bounce_ph = store_empty_bounce_ph();
    auto split_info = store_split_info(descr.split_info);
    return std::tuple_cat(std::move(begin_tuple), std::move(storage_pt), std::move(credit_ph),
                          std::move(compute_ph), std::move(action_ph), std::move(bounce_ph), std::move(split_info));
  };
  auto store_transaction_descr_merge_prepare = [&](const schema::TransactionDescr_merge_prepare& descr) -> transaction_descr {
    auto begin_tuple = std::make_tuple("merge_prepare", descr.aborted, std::nullopt, std::nullopt, std::nullopt, std::nullopt);
    auto storage_ph = store_storage_ph(descr.storage_ph);
    auto credit_ph = store_empty_credit_ph();
    auto compute_ph = store_empty_compute_ph();
    auto action_ph = store_empty_action_ph();
    auto bounce_ph = store_empty_bounce_ph();
    auto split_info = store_split_info(descr.split_info);
    return std::tuple_cat(std::move(begin_tuple), std::move(storage_ph), std::move(credit_ph),
                          std::move(compute_ph), std::move(action_ph), std::move(bounce_ph), std::move(split_info));
  };
  auto store_transaction_descr_merge_install = [&](const schema::TransactionDescr_merge_install& descr) -> transaction_descr {
    auto begin_tuple = std::make_tuple("merge_install", descr.aborted, descr.destroyed, std::nullopt, std::nullopt, std::nullopt);
    auto storage_ph = descr.storage_ph ? store_storage_ph(descr.storage_ph.value()) : store_empty_storage_ph();
    auto credit_ph = descr.credit_ph ? store_credit_ph(descr.credit_ph.value()) : store_empty_credit_ph();
    auto compute_ph = store_compute_ph(descr.compute_ph);
    auto action_ph = descr.action ? store_action_ph(descr.action.value()) : store_empty_action_ph();
    auto bounce_ph = store_empty_bounce_ph();
    auto split_info = store_split_info(descr.split_info);
    return std::tuple_cat(std::move(begin_tuple), std::move(storage_ph), std::move(credit_ph),
                          std::move(compute_ph), std::move(action_ph), std::move(bounce_ph), std::move(split_info));
  };

  for (const auto& task : tasks) {
    HistoryStates states(*task.parsed_block_);
    for (const auto &blk : task.parsed_block_->blocks_) {
      for (size_t i = 0; i < blk.transactions.size(); ++i) {
        const auto& transaction = blk.transactions[i];
        const bool has_prev = i && blk.transactions[i-1].account == transaction.account;
        const bool has_next = i + 1 < blk.transactions.size() && blk.transactions[i+1].account == transaction.account;
        if (has_prev && blk.transactions[i-1].account_state_hash_after != transaction.account_state_hash_before) {
          throw std::runtime_error("Account state chain mismatch for tx " + transaction.hash.to_hex());
        }
        auto tx_common_tuple = std::make_tuple(
          transaction.account,
          transaction.hash,
          transaction.lt,
          blk.workchain,
          blk.shard,
          blk.seqno,
          blk.mc_block_seqno,
          transaction.trace_id,
          transaction.prev_trans_hash,
          transaction.prev_trans_lt,
          transaction.now,
          stringify(transaction.orig_status),
          stringify(transaction.end_status),
          transaction.total_fees.grams,
          extra_currencies_to_json_string(transaction.total_fees.extra_currencies),
          transaction.account_state_hash_before,
          transaction.account_state_hash_after
        );
        auto descr_tuple = std::visit([&](auto&& arg) {
          using T = std::decay_t<decltype(arg)>;
          if constexpr (std::is_same_v<T, schema::TransactionDescr_ord>) {
            return store_transaction_descr_ord(arg);
          } else if constexpr (std::is_same_v<T, schema::TransactionDescr_storage>) {
            return store_transaction_descr_storage(arg);
          } else if constexpr (std::is_same_v<T, schema::TransactionDescr_tick_tock>) {
            return store_transaction_descr_tick_tock(arg);
          } else if constexpr (std::is_same_v<T, schema::TransactionDescr_split_prepare>) {
            return store_transaction_descr_split_prepare(arg);
          } else if constexpr (std::is_same_v<T, schema::TransactionDescr_split_install>) {
            return store_transaction_descr_split_install(arg);
          } else if constexpr (std::is_same_v<T, schema::TransactionDescr_merge_prepare>) {
            return store_transaction_descr_merge_prepare(arg);
          } else if constexpr (std::is_same_v<T, schema::TransactionDescr_merge_install>) {
            return store_transaction_descr_merge_install(arg);
          } else {
            UNREACHABLE();
          }
        }, transaction.description);
        auto row_tuple = std::tuple_cat(std::move(tx_common_tuple), states.get(transaction, true, has_prev),
                                        states.get(transaction, false, has_next), std::move(descr_tuple));
        stream.insert_row(std::move(row_tuple));
      }
    }
  }
  stream.finish();
}

void insert_messages(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks, bool with_copy,
                     storage::Bodies layout) {
  // Only a committed outgoing message publishes keys. Buffer this sparse
  // projection until the messages COPY stream has closed on the same txn.
  struct Publication {
    const schema::Message& msg;
    std::uint32_t mc_seqno;
    create_pq_keys::Commitments keys;
  };
  std::vector<Publication> publications;
  // Views point into the parsed messages. Deduplicate by the target primary key.
  const bool by_block = layout == storage::Bodies::ByBlock;
  std::map<std::pair<std::uint32_t, td::Bits256>, std::string_view> contents;
  std::initializer_list<std::string_view> columns = {"tx_hash", "tx_lt", "mc_seqno", "msg_hash", "direction", "trace_id", "source", "destination",
                                                "value", "value_extra_currencies", "fwd_fee", "ihr_fee", "extra_flags", "created_lt", "created_at",
                                                "opcode", "ihr_disabled", "bounce", "bounced", "import_fee", "body_hash", "init_state_hash", "msg_hash_norm"};
  PopulateTableStream stream(txn, "messages", columns, 1000, with_copy);
  if (!with_copy) {
    stream.setConflictDoNothing();
  }

  auto store_message = [&](const schema::Transaction& tx, const schema::Message& msg, const std::string_view& direction) {
    if (txn.batch()) {
      static const auto empty = vm::CellBuilder{}.finalize()->get_hash();
      auto remember = [&](const td::Ref<vm::Cell>& cell, std::string_view boc) {
        if (cell->get_hash() == empty) return;
        if (boc.empty()) throw std::runtime_error("Missing BOC for message " + msg.hash.to_hex());
        contents.try_emplace(std::make_pair(by_block ? tx.mc_seqno : 0u, cell->get_hash().bits()), boc);
      };
      remember(msg.body, msg.body_boc);
      if (msg.init_state.not_null()) {
        if (!msg.init_state_boc) throw std::runtime_error("Missing init_state BOC for " + msg.hash.to_hex());
        remember(msg.init_state, *msg.init_state_boc);
      }
    }
    auto tuple = std::make_tuple(
      tx.hash,
      tx.lt,
      tx.mc_seqno,
      msg.hash,
      direction,
      msg.trace_id,
      msg.source,
      msg.destination,
      msg.value ? std::make_optional(msg.value->grams) : std::nullopt,
      msg.value ? std::make_optional(extra_currencies_to_json_string(msg.value->extra_currencies)) : std::nullopt,
      msg.fwd_fee,
      msg.ihr_fee,
      msg.extra_flags,
      msg.created_lt,
      msg.created_at,
      msg.opcode,
      msg.ihr_disabled,
      msg.bounce,
      msg.bounced,
      msg.import_fee,
      msg.body->get_hash(),
      msg.init_state.not_null() ? std::make_optional(msg.init_state->get_hash()) : std::nullopt,
      (msg.hash_norm.has_value() && msg.hash_norm.value() != msg.hash) ?
            std::make_optional(msg.hash_norm.value()) : std::nullopt
    );
    stream.insert_row(std::move(tuple));
  };

  for (const auto& task : tasks) {
    for (const auto &blk : task.parsed_block_->blocks_) {
      for (const auto& transaction : blk.transactions) {
        if(transaction.in_msg.has_value()) {
          store_message(transaction, transaction.in_msg.value(), "in");
        }
        for (const auto& msg : transaction.out_msgs) {
          store_message(transaction, msg, "out");
          if (msg.opcode == create_pq_keys::opcode && msg.bounced == false &&
              msg.source && msg.source == msg.destination && msg.created_at && msg.created_lt) {
            auto keys = create_pq_keys::parse(msg.body);
            if (keys.is_ok() && keys.ok().wallet == *msg.source && keys.ok().network_global_id == blk.global_id) {
              publications.push_back({msg, transaction.mc_seqno, keys.move_as_ok()});
            }
          }
        }
      }
    }
  }
  stream.finish();
  if (auto* batch = txn.batch(); batch && !contents.empty()) {
    CopyBinaryRows bodies;
    for (const auto& [key, boc] : contents) {
      if (by_block) bodies.write(key.first, key.second, boc);
      else bodies.write(key.second, boc);
    }
    if (by_block) {
      batch->append("message_contents_hot", "mc_seqno, hash, body", with_copy ? "" : " ON CONFLICT DO NOTHING",
                    bodies.take());
    } else {
      // A scan of the reused staging table can reorder shared hashes after COPY.
      batch->append("message_contents", "hash, body", " ON CONFLICT DO NOTHING", bodies.take(), "hash");
    }
  }
  if (!publications.empty()) {
    std::initializer_list<std::string_view> fields = {
        "msg_hash", "wallet", "network_global_id", "created_at", "created_lt", "mc_seqno",
        "ml_dsa_44_hash", "slh_dsa_sha2_192s_hash"};
    PopulateTableStream keys_stream(txn, "pq_key_publications", fields, 1000, false);
    keys_stream.setConflictDoNothing();
    for (const auto& [msg, mc_seqno, keys] : publications) {
      keys_stream.insert_row(std::make_tuple(msg.hash, keys.wallet, keys.network_global_id, *msg.created_at,
                                            *msg.created_lt, mc_seqno, "\\x" + keys.ml_dsa_44_hash,
                                            "\\x" + keys.slh_dsa_sha2_192s_hash));
    }
    keys_stream.finish();
  }
}

void insert_jetton_transfers(PostgresTableTarget txn, const HistoryEvents& events, bool with_copy) {
  std::initializer_list<std::string_view> columns = {
    "tx_hash", "tx_lt", "tx_now", "tx_aborted", "mc_seqno", "query_id", "amount", "source", "destination", "jetton_wallet_address",
    "jetton_master_address", "response_destination", "custom_payload", "forward_ton_amount", "forward_payload", "trace_id"
  };
  PopulateTableStream stream(txn, "jetton_transfers", columns, 1000, with_copy);
  if (!with_copy) {
    stream.setConflictDoNothing();
  }

  for (const auto& row : events.jetton_transfers) {
    stream.insert_row(row);
  }
  stream.finish();
}

void insert_dns_auction_events(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks) {
  PopulateTableStream stream(txn, "dns_auction_events", {
      "tx_hash", "tx_lt", "tx_now", "mc_seqno", "nft_item_address", "claimed", "released",
      "bidder", "bid_amount", "opens", "auction_end_time", "outbid_address", "refund_amount"}, 1000, false);
  stream.setConflictDoNothing();
  for (const auto& task : tasks) {
    for (const auto& event : task.parsed_block_->get_events<schema::DnsAuctionEvent>()) {
      const auto& bid = event.bid;
      const auto* outbid = bid && bid->outbid ? &*bid->outbid : nullptr;
      stream.insert_row(std::make_tuple(
          event.transaction_hash, event.transaction_lt, event.transaction_now, task.mc_seqno_,
          event.nft_item_address, event.claim, event.release,
          bid ? std::optional{bid->bidder} : std::nullopt,
          bid ? std::optional{bid->amount->to_dec_string()} : std::nullopt,
          bid ? bid->opens : std::nullopt, bid ? bid->auction_end_time : std::nullopt,
          outbid ? std::optional{outbid->address} : std::nullopt,
          outbid ? std::optional{outbid->amount->to_dec_string()} : std::nullopt));
    }
  }
  stream.finish();
}

void insert_nominator_pool_events(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks, bool with_copy) {
  std::initializer_list<std::string_view> columns = {
    "tx_hash", "tx_lt", "tx_now", "mc_seqno", "trace_id", "pool_address", "nominator_address",
    "event_index", "event_type", "amount", "balance_delta", "pending_balance_delta",
    "balance_before", "balance_after", "pending_balance_before", "pending_balance_after",
    "withdraw_request_before", "withdraw_request_after"
  };
  PopulateTableStream stream(txn, "nominator_pool_events", columns, 1000, with_copy);
  if (!with_copy) {
    stream.setConflictDoNothing();
  }

  for (const auto& task : tasks) {
    for (const auto& event : task.parsed_block_->get_events<schema::NominatorPoolEvent>()) {
      auto tuple = std::make_tuple(
        event.transaction_hash,
        event.transaction_lt,
        event.transaction_now,
        event.mc_seqno,
        event.trace_id,
        event.pool_address,
        event.nominator_address,
        event.event_index,
        event.event_type,
        event.amount,
        event.balance_delta,
        event.pending_balance_delta,
        event.balance_before,
        event.balance_after,
        event.pending_balance_before,
        event.pending_balance_after,
        event.withdraw_request_before,
        event.withdraw_request_after
      );
      stream.insert_row(std::move(tuple));
    }
  }
  stream.finish();
}

void insert_nominator_pool_validator_events(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks, bool with_copy) {
  std::initializer_list<std::string_view> columns = {
    "tx_hash", "tx_lt", "tx_now", "mc_seqno", "pool_address", "validator_address",
    "event_type", "amount", "balance_delta", "balance_before", "balance_after",
    "query_id", "cycle_start", "validator_reward_share"
  };
  PopulateTableStream stream(txn, "nominator_pool_validator_events", columns, 1000, with_copy);
  if (!with_copy) {
    stream.setConflictDoNothing();
  }

  for (const auto& task : tasks) {
    for (const auto& event : task.parsed_block_->get_events<schema::NominatorPoolValidatorEvent>()) {
      auto tuple = std::make_tuple(
        event.transaction_hash,
        event.transaction_lt,
        event.transaction_now,
        event.mc_seqno,
        event.pool_address,
        event.validator_address,
        event.event_type,
        event.amount,
        event.balance_delta,
        event.balance_before,
        event.balance_after,
        event.query_id,
        event.cycle_start,
        event.validator_reward_share
      );
      stream.insert_row(std::move(tuple));
    }
  }
  stream.finish();
}

void insert_validator_events(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks, bool with_copy) {
  std::initializer_list<std::string_view> columns = {
    "tx_hash", "tx_lt", "tx_now", "mc_seqno", "event_type",
    "stake_holder_address", "validator_pubkey",
    "adnl_addr", "election_id", "query_id", "amount", "reason"
  };
  PopulateTableStream stream(txn, "validator_events", columns, 1000, with_copy);
  if (!with_copy) {
    stream.setConflictDoNothing();
  }

  for (const auto& task : tasks) {
    for (const auto& event : task.parsed_block_->get_events<schema::ValidatorEvent>()) {
      auto tuple = std::make_tuple(
        event.transaction_hash,
        event.transaction_lt,
        event.transaction_now,
        event.mc_seqno,
        event.event_type,
        event.stake_holder_address,
        event.validator_pubkey,
        event.adnl_addr,
        event.election_id,
        event.query_id,
        event.amount,
        event.reason
      );
      stream.insert_row(std::move(tuple));
    }
  }
  stream.finish();
}

void insert_validator_snapshots(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks) {
  auto should_replace_snapshot = [](uint32_t existing_seqno, uint32_t incoming_seqno) {
    return existing_seqno <= incoming_seqno;
  };
  // Merge two nullable RefInt256 snapshots by keeping the larger value (nullopt = "no value").
  // Used for columns that only ever decrease on-chain (member stake, cycle total_stake via elector
  // punish()/fines), so the maximum ever observed is the original pre-fine value.
  auto refint_max = [](const std::optional<td::RefInt256>& a,
                       const std::optional<td::RefInt256>& b) -> std::optional<td::RefInt256> {
    if (!a.has_value()) return b;
    if (!b.has_value()) return a;
    return td::cmp(a.value(), b.value()) >= 0 ? a : b;
  };

  {
    std::initializer_list<std::string_view> columns = {
      "election_id", "elect_close", "min_stake", "total_stake", "failed", "finished", "source_mc_seqno"
    };
    PopulateTableStream stream(txn, "validator_elections", columns, 1000, false);
    // Equal-seqno snapshots are retries of the same deterministic block and must not
    // create another row version.
    stream.setConflictDoUpdate(
        {"election_id"},
        {"elect_close", "min_stake", "total_stake", "failed", "finished", "source_mc_seqno"},
        "validator_elections.source_mc_seqno < EXCLUDED.source_mc_seqno");

    std::map<uint32_t, schema::ValidatorElection> latest_elections;
    for (const auto& task : tasks) {
      for (const auto& election : task.parsed_block_->validator_elections_) {
        auto it = latest_elections.find(election.election_id);
        if (it == latest_elections.end() ||
            should_replace_snapshot(it->second.source_mc_seqno, election.source_mc_seqno)) {
          latest_elections[election.election_id] = election;
        }
      }
    }

    for (const auto& [_, election] : latest_elections) {
      stream.insert_row(std::make_tuple(
        election.election_id,
        election.elect_close,
        election.min_stake,
        election.total_stake,
        election.failed,
        election.finished,
        election.source_mc_seqno
      ));
    }
    stream.finish();
  }

  {
    std::initializer_list<std::string_view> columns = {
      "election_id", "validator_pubkey", "stake", "max_factor", "stake_holder_address", "adnl_addr", "source_mc_seqno"
    };
    PopulateTableStream stream(txn, "validator_election_participants", columns, 1000, false);
    // Advance the observed seqno even if the payload is unchanged. In
    // parallel archive loads a delayed intermediate value may arrive last.
    stream.setConflictDoUpdate(
        {"election_id", "validator_pubkey", "stake_holder_address"},
        {"stake", "max_factor", "adnl_addr", "source_mc_seqno"},
        "EXCLUDED.source_mc_seqno > validator_election_participants.source_mc_seqno");

    std::map<std::tuple<uint32_t, std::string, std::string>, schema::ValidatorElectionParticipant> latest_participants;
    for (const auto& task : tasks) {
      for (const auto& election : task.parsed_block_->validator_elections_) {
        for (const auto& participant : election.participants) {
          auto key = std::make_tuple(
              participant.election_id,
              participant.validator_pubkey,
              participant.stake_holder_address);
          auto it = latest_participants.find(key);
          if (it == latest_participants.end() ||
              should_replace_snapshot(it->second.source_mc_seqno, participant.source_mc_seqno)) {
            latest_participants[std::move(key)] = participant;
          }
        }
      }
    }

    for (const auto& [_, participant] : latest_participants) {
      stream.insert_row(std::make_tuple(
        participant.election_id,
        participant.validator_pubkey,
        participant.stake,
        participant.max_factor,
        participant.stake_holder_address,
        participant.adnl_addr,
        participant.source_mc_seqno
      ));
    }
    stream.finish();
  }

  {
    std::initializer_list<std::string_view> columns = {
      "election_id", "utime_since", "utime_until", "total", "main", "total_weight",
      "total_stake", "source_mc_seqno", "validators_elected_for", "elections_start_before",
      "elections_end_before", "stake_held_for", "max_validators", "max_main_validators",
      "min_validators", "min_stake", "max_stake", "min_total_stake", "max_stake_factor"
    };
    PopulateTableStream stream(txn, "validator_cycles", columns, 1000, false);
    // election_id and total_stake are enriched from the elector's past_elections(), which only holds
    // elections still frozen (until stake_held_for after cycle end). A cycle is re-emitted on every key
    // block of its life; once its election unfreezes, later emissions carry NULL for these two fields, so a
    // plain `= EXCLUDED` overwrites the previously-enriched values back to NULL -- which is why only the
    // last couple of cycles ever kept election_id. Keep both sticky:
    //   - election_id is immutable -> COALESCE (keep the first non-NULL);
    //   - total_stake is the elector's best_stake and only decreases via fines -> GREATEST (original,
    //     NULL-safe), consistent with the members' original true_stake.
    // source_mc_seqno keeps the latest; other columns come from config (present in every block). The WHERE
    // fires only when something would actually change, which stays order-independent and skips no-op writes.
    stream.setConflictDoUpdate(
        {"utime_since"},
        "EXCLUDED.source_mc_seqno > validator_cycles.source_mc_seqno"
        " OR GREATEST(validator_cycles.total_stake, EXCLUDED.total_stake) IS DISTINCT FROM validator_cycles.total_stake"
        " OR COALESCE(validator_cycles.election_id, EXCLUDED.election_id) IS DISTINCT FROM validator_cycles.election_id",
        {
          {"election_id", "COALESCE(validator_cycles.election_id, EXCLUDED.election_id)"},
          {"total_stake", "GREATEST(validator_cycles.total_stake, EXCLUDED.total_stake)"},
          {"source_mc_seqno", "GREATEST(validator_cycles.source_mc_seqno, EXCLUDED.source_mc_seqno)"},
        });

    std::map<uint32_t, schema::ValidatorCycle> latest_cycles;
    for (const auto& task : tasks) {
      for (const auto& cycle : task.parsed_block_->validator_cycles_) {
        auto it = latest_cycles.find(cycle.utime_since);
        if (it == latest_cycles.end()) {
          latest_cycles.emplace(cycle.utime_since, cycle);
        } else {
          auto original_total_stake = refint_max(it->second.total_stake, cycle.total_stake);
          auto original_election_id = it->second.election_id.has_value() ? it->second.election_id : cycle.election_id;
          if (should_replace_snapshot(it->second.source_mc_seqno, cycle.source_mc_seqno)) {
            it->second = cycle;  // latest snapshot wins for immutable fields + seqno
          }
          it->second.total_stake = std::move(original_total_stake);  // total_stake keeps the max
          it->second.election_id = original_election_id;             // election_id keeps the first non-null
        }
      }
    }

    for (const auto& [_, cycle] : latest_cycles) {
      stream.insert_row(std::make_tuple(
        cycle.election_id,
        cycle.utime_since,
        cycle.utime_until,
        cycle.total,
        cycle.main,
        cycle.total_weight,
        cycle.total_stake,
        cycle.source_mc_seqno,
        cycle.validators_elected_for,
        cycle.elections_start_before,
        cycle.elections_end_before,
        cycle.stake_held_for,
        cycle.max_validators,
        cycle.max_main_validators,
        cycle.min_validators,
        cycle.min_stake,
        cycle.max_stake,
        cycle.min_total_stake,
        cycle.max_stake_factor
      ));
    }
    stream.finish();
  }

  {
    std::initializer_list<std::string_view> columns = {
      "utime_since", "validator_index", "validator_pubkey", "adnl_addr", "weight", "stake", "source_mc_seqno"
    };
    PopulateTableStream stream(txn, "validator_cycle_members", columns, 1000, false);
    // validator_cycle_members columns are either immutable within a cycle (pubkey/adnl/weight) or
    // monotonic, so each column is merged independently, which makes the upsert order-independent for
    // any snapshot arrival order (including reorgs/catch-up):
    //   - stake only ever decreases over a cycle's life (elector punish() does `stake -= fine`), so the
    //     original true_stake is the maximum ever observed -> GREATEST (also NULL-safe: a snapshot that
    //     fails to read the frozen dict cannot wipe an already-recorded stake);
    //   - source_mc_seqno tracks freshness -> GREATEST (keep the latest).
    // The WHERE fires the update only when it would actually change something (seqno advances, or stake
    // rises / gets filled), skipping no-op rewrites on re-indexing the same block. This does not affect
    // the converged state: a skipped update is exactly one where both GREATEST()s are already no-ops.
    stream.setConflictDoUpdate(
        {"utime_since", "validator_index"},
        "EXCLUDED.source_mc_seqno > validator_cycle_members.source_mc_seqno"
        " OR GREATEST(validator_cycle_members.stake, EXCLUDED.stake) IS DISTINCT FROM validator_cycle_members.stake",
        {
          {"stake", "GREATEST(validator_cycle_members.stake, EXCLUDED.stake)"},
          {"source_mc_seqno", "GREATEST(validator_cycle_members.source_mc_seqno, EXCLUDED.source_mc_seqno)"},
        });

    // Same rule for the in-batch dedup: keep the max stake, latest snapshot for everything else.
    std::map<std::tuple<uint32_t, uint32_t>, schema::ValidatorCycleMember> latest_members;
    for (const auto& task : tasks) {
      for (const auto& cycle : task.parsed_block_->validator_cycles_) {
        for (const auto& member : cycle.members) {
          auto key = std::make_tuple(member.utime_since, member.validator_index);
          auto it = latest_members.find(key);
          if (it == latest_members.end()) {
            latest_members.emplace(std::move(key), member);
          } else {
            auto original_stake = refint_max(it->second.stake, member.stake);
            if (should_replace_snapshot(it->second.source_mc_seqno, member.source_mc_seqno)) {
              it->second = member;  // latest snapshot wins for immutable fields + seqno
            }
            it->second.stake = std::move(original_stake);  // stake keeps the max (= original true_stake)
          }
        }
      }
    }

    for (const auto& [_, member] : latest_members) {
      stream.insert_row(std::make_tuple(
        member.utime_since,
        member.validator_index,
        member.validator_pubkey,
        member.adnl_addr,
        member.weight,
        member.stake,
        member.source_mc_seqno
      ));
    }
    stream.finish();
  }

  {
    std::initializer_list<std::string_view> columns = {
      "election_id", "complaint_hash", "validator_pubkey", "adnl_addr", "description_boc",
      "created_at", "severity", "reward_address", "paid", "suggested_fine", "suggested_fine_part",
      "voted_validators", "vset_id", "weight_remaining", "approved_percent", "is_passed", "source_mc_seqno"
    };
    PopulateTableStream stream(txn, "validator_complaints", columns, 1000, false);
    stream.setConflictDoUpdate(
        {"election_id", "complaint_hash"},
        "validator_complaints.source_mc_seqno <= EXCLUDED.source_mc_seqno");

    std::map<std::tuple<uint32_t, std::string>, schema::ValidatorComplaint> latest_complaints;
    for (const auto& task : tasks) {
      for (const auto& complaint : task.parsed_block_->validator_complaints_) {
        auto key = std::make_tuple(complaint.election_id, complaint.complaint_hash);
        auto it = latest_complaints.find(key);
        if (it == latest_complaints.end() ||
            should_replace_snapshot(it->second.source_mc_seqno, complaint.source_mc_seqno)) {
          latest_complaints[std::move(key)] = complaint;
        }
      }
    }

    for (const auto& [_, complaint] : latest_complaints) {
      stream.insert_row(std::make_tuple(
        complaint.election_id,
        complaint.complaint_hash,
        complaint.validator_pubkey,
        complaint.adnl_addr,
        complaint.description_boc,
        complaint.created_at,
        complaint.severity,
        complaint.reward_address,
        complaint.paid,
        complaint.suggested_fine,
        complaint.suggested_fine_part,
        complaint.voted_validators,
        complaint.vset_id,
        complaint.weight_remaining,
        complaint.approved_percent,
        complaint.is_passed,
        complaint.source_mc_seqno
      ));
    }
    stream.finish();
  }
}


void insert_jetton_burns(PostgresTableTarget txn, const HistoryEvents& events, bool with_copy) {
  std::initializer_list<std::string_view> columns = {
    "tx_hash", "tx_lt", "tx_now", "tx_aborted", "mc_seqno", "query_id", "owner", "jetton_wallet_address", "jetton_master_address",
    "amount", "response_destination", "custom_payload", "trace_id"
  };
  PopulateTableStream stream(txn, "jetton_burns", columns, 1000, with_copy);
  if (!with_copy) {
    stream.setConflictDoNothing();
  }

  for (const auto& row : events.jetton_burns) {
    stream.insert_row(row);
  }
  stream.finish();
}

void insert_nft_transfers(PostgresTableTarget txn, const HistoryEvents& events, bool with_copy) {
  std::initializer_list<std::string_view> columns = {
    "tx_hash", "tx_lt", "tx_now", "tx_aborted", "mc_seqno", "query_id", "nft_item_address", "nft_item_index", "nft_collection_address",
    "old_owner", "new_owner", "response_destination", "custom_payload", "forward_amount", "forward_payload", "trace_id"
  };
  PopulateTableStream stream(txn, "nft_transfers", columns, 1000, with_copy);
  if (!with_copy) {
    stream.setConflictDoNothing();
  }

  for (const auto& row : events.nft_transfers) {
    stream.insert_row(row);
  }
  stream.finish();
}

void insert_traces(PostgresTableTarget txn, const HistoryEvents& events, bool with_copy) {
  std::initializer_list<std::string_view> columns = { "trace_id", "external_hash", "external_hash_norm", "mc_seqno_start", "mc_seqno_end",
    "start_lt", "start_utime", "end_lt", "end_utime", "msg_count", "tx_count" };

  PopulateTableStream stream(txn, "traces", columns, 1000, with_copy);
  if (!with_copy) {
    stream.setConflictDoUpdate({"trace_id", "mc_seqno_end"}, "traces.end_lt < EXCLUDED.end_lt");
  }

  for (const auto& row : events.traces) {
    stream.insert_row(row);
  }
  stream.finish();
}


}  // namespace

void populate_history(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks,
                      const HistoryEvents& events, bool direct_copy, bool gramstat, storage::Bodies bodies) {
  insert_blocks(txn, tasks, direct_copy);
  jetton_history::postgres::insert_states(txn, tasks);
  nft_history::postgres::insert_states(txn, tasks);
  elector::postgres::insert_round_results(txn, tasks);
  if (gramstat) {
    gramstat::postgres::insert_deployments(txn, tasks);
    gramstat::postgres::insert_account_deltas(txn, tasks);
  }
  insert_shard_state(txn, tasks, direct_copy);
  insert_transactions(txn, tasks, direct_copy);
  insert_messages(txn, tasks, direct_copy, bodies);
  insert_jetton_transfers(txn, events, direct_copy);
  insert_jetton_burns(txn, events, direct_copy);
  insert_nft_transfers(txn, events, direct_copy);
  insert_dns_auction_events(txn, tasks);
  insert_nominator_pool_events(txn, tasks, direct_copy);
  insert_nominator_pool_validator_events(txn, tasks, direct_copy);
  insert_validator_events(txn, tasks, direct_copy);
  insert_traces(txn, events, direct_copy);
  insert_validator_snapshots(txn, tasks);
}

PreparedCopyBatch prepare_history(const std::vector<InsertTaskStruct>& tasks, bool force,
                                  storage::Bodies bodies) {
  PreparedCopyBatch batch;
  auto events = prepare_history_events(tasks);
  populate_history(batch, tasks, *events, !force, false, bodies);
  return batch;
}
