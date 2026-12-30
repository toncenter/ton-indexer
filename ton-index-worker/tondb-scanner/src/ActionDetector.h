#pragma once
#include "Statistics.h"
#include "DataParser.h"
#include "StakingEventProcessor.h"
#include "convert-utils.h"
#include "tokens-tlb.h"
#include "smc-interfaces/Tokens.h"

#include "common/checksum.h"
#include "crypto/block/block-auto.h"
#include "td/actor/actor.h"
#include "td/utils/logging.h"
#include "vm/cells/CellBuilder.h"
#include "vm/cells/CellSlice.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>


// Detects special cases of Actions like - Jetton transfers and burns, NFT transfers
class ActionDetector: public td::actor::Actor {
private:
  std::uint32_t mc_seqno_;
  ParsedBlockPtr block_;
  td::Promise<ParsedBlockPtr> promise_;
  td::Timer timer_{true};
public:
  ActionDetector(std::uint32_t mc_seqno, ParsedBlockPtr block, td::Promise<ParsedBlockPtr> promise)
      : mc_seqno_(mc_seqno), block_(std::move(block)), promise_(std::move(promise)) {
  }

  void start_up() override {
    timer_.resume();
    // These are the outputs of this detector, including StakingEventProcessor.
    // A retry starts from the same assembled block, even after a partial attempt.
    block_->events_.clear();
    block_->validator_elections_.clear();
    block_->validator_cycles_.clear();
    block_->validator_complaints_.clear();
    block_->validator_round_results_.clear();
    auto round_results = elector::collect_round_results(*block_);
    if (round_results.is_error()) {
      LOG(ERROR) << "Failed to collect Elector round results for MC " << mc_seqno_ << ": " << round_results.move_as_error();
    } else {
      block_->validator_round_results_ = round_results.move_as_ok();
    }
    StakingEventProcessor staking_processor(block_);
    std::unordered_map<block::StdAddress, block::StdAddress> dot_ton_collections;
    for (const auto& [addr, interfaces] : block_->account_interfaces_) {
      for (const auto& iface : interfaces) {
        if (auto* nft_item = std::get_if<schema::NFTItemDataV2>(&iface)) {
          if (nft_item->collection_address &&
              NftItemDetectorR::is_dot_ton_dns_root_addr(*nft_item->collection_address)) {
            dot_ton_collections.emplace(addr, *nft_item->collection_address);
            break;
          }
        }
      }
    }
    for (const auto& block : block_->blocks_) {
      for (const auto& transaction : block.transactions) {
        staking_processor.process_transaction(transaction);
        process_tx(transaction);
      }
      if (!dot_ton_collections.empty()) {
        process_dns_auction_block(block, dot_ton_collections);
      }
      auto staking_block_status = staking_processor.process_block(block);
      if (staking_block_status.is_error()) {
        LOG(DEBUG) << "Failed to replay nominator pool events: " << staking_block_status.move_as_error();
      }
    }
    auto validator_data_status = staking_processor.process_snapshots();
    if (validator_data_status.is_error()) {
      promise_.set_error(validator_data_status.move_as_error_prefix("Failed to process validator snapshots: "));
      stop();
      return;
    }
    g_statistics.record_time(DETECT_ACTIONS_SEQNO, timer_.elapsed() * 1e6);
    promise_.set_value(std::move(block_));
    stop();
  }

  void process_tx(const schema::Transaction& transaction) {
    if (!transaction.in_msg) {
      return;
    }

    auto interfaces_it = block_->account_interfaces_.find(transaction.account);

    if (interfaces_it == block_->account_interfaces_.end()) {
      return;
    }
    auto interfaces = interfaces_it->second;

    auto in_msg_body_cs = vm::load_cell_slice_ref(transaction.in_msg.value().body);

    for (auto& v : interfaces) {
      if (auto jetton_wallet_ptr = std::get_if<schema::JettonWalletDataV2>(&v)) {
        if (tokens::gen::t_InternalMsgBody.check_tag(*in_msg_body_cs) == tokens::gen::InternalMsgBody::transfer_jetton) {
          auto transfer = parse_jetton_transfer(*jetton_wallet_ptr, transaction, in_msg_body_cs);
          if (transfer.is_error()) {
            LOG(DEBUG) << "Failed to parse jetton transfer: " << transfer.move_as_error();
          } else {
            block_->events_.push_back(transfer.move_as_ok());
          }
        } else if (tokens::gen::t_InternalMsgBody.check_tag(*in_msg_body_cs) == tokens::gen::InternalMsgBody::burn) {
          auto burn = parse_jetton_burn(*jetton_wallet_ptr, transaction, in_msg_body_cs);
          if (burn.is_error()) {
            LOG(DEBUG) << "Failed to parse jetton burn: " << burn.move_as_error();
          } else {
            block_->events_.push_back(burn.move_as_ok());
          }
        }
      }

      if (auto nft_item_ptr = std::get_if<schema::NFTItemDataV2>(&v)) {
        if (tokens::gen::t_InternalMsgBody.check_tag(*in_msg_body_cs) == tokens::gen::InternalMsgBody::transfer_nft) {
          auto transfer = parse_nft_transfer(*nft_item_ptr, transaction, in_msg_body_cs);
          if (transfer.is_error()) {
            LOG(DEBUG) << "Failed to parse nft transfer: " << transfer.move_as_error();
          } else {
            block_->events_.push_back(transfer.move_as_ok());
          }
        }
        if (auto write = parse_dns_wallet_write(*nft_item_ptr, transaction, in_msg_body_cs)) {
          block_->events_.push_back(std::move(write.value()));
        }
      }
    }
  }

  // Both transfer types end in (Either Cell ^Cell). Preserve NULL for an
  // empty inline tail. A tail with references alone still carries data.
  static bool fetch_forward_payload(vm::CellSlice& tail, td::Ref<vm::Cell>& payload) {
    bool by_ref;
    if (!tail.fetch_bool_to(by_ref)) {
      return false;
    }
    if (by_ref) {
      return tail.fetch_ref_to(payload);
    }
    if (tail.empty_ext()) {
      payload.clear();
      return true;
    }
    vm::CellBuilder builder;
    return builder.append_cellslice_bool(tail) && builder.finalize_to(payload);
  }

  td::Result<schema::JettonTransfer> parse_jetton_transfer(const schema::JettonWalletDataV2& jetton_wallet, const schema::Transaction& transaction, td::Ref<vm::CellSlice> in_msg_body_cs) {
    tokens::gen::InternalMsgBody::Record_transfer_jetton transfer_record;
    if (!tlb::csr_unpack_inexact(in_msg_body_cs, transfer_record)) {
      return td::Status::Error("Failed to unpack transfer");
    }

    schema::JettonTransfer transfer;
    transfer.trace_id = transaction.trace_id;
    transfer.transaction_hash = transaction.hash;
    transfer.transaction_lt = transaction.lt;
    transfer.transaction_now = transaction.now;
    if (auto* v = std::get_if<schema::TransactionDescr_ord>(&transaction.description)) {
      transfer.transaction_aborted = v->aborted;
    } else {
      return td::Status::Error("Unexpected transaction description");
    }
    transfer.mc_seqno = transaction.mc_seqno;

    transfer.query_id = transfer_record.query_id;
    transfer.amount = block::tlb::t_VarUInteger_16.as_integer(transfer_record.amount);
    if (transfer.amount.is_null()) {
      return td::Status::Error("Failed to unpack transfer amount");
    }
    if (!transaction.in_msg || !transaction.in_msg->source) {
      return td::Status::Error("Failed to unpack transfer source");
    }
    transfer.source = transaction.in_msg->source.value();
    transfer.jetton_wallet = convert::to_raw_address(transaction.account);
    transfer.jetton_master = convert::to_raw_address(jetton_wallet.jetton);
    auto destination = convert::to_raw_address(transfer_record.destination);
    if (destination.is_error()) {
      return destination.move_as_error_prefix("Failed to unpack transfer destination: ");
    }
    transfer.destination = destination.move_as_ok();
    auto response_destination = convert::to_raw_address(transfer_record.response_destination);
    if (response_destination.is_error()) {
      return response_destination.move_as_error_prefix("Failed to unpack transfer response destination: ");
    }
    transfer.response_destination = response_destination.move_as_ok();
    if (!transfer_record.custom_payload.write().fetch_maybe_ref(transfer.custom_payload)) {
      return td::Status::Error("Failed to fetch custom payload");
    }
    transfer.forward_ton_amount = block::tlb::t_VarUInteger_16.as_integer(transfer_record.forward_ton_amount);
    if (!fetch_forward_payload(transfer_record.forward_payload.write(), transfer.forward_payload)) {
      return td::Status::Error("Failed to fetch forward payload");
    }

    return transfer;
  }

  td::Result<schema::JettonBurn> parse_jetton_burn(const schema::JettonWalletDataV2& jetton_wallet, const schema::Transaction& transaction, td::Ref<vm::CellSlice> in_msg_body_cs) {
    tokens::gen::InternalMsgBody::Record_burn burn_record;
    if (!tlb::csr_unpack_inexact(in_msg_body_cs, burn_record)) {
      return td::Status::Error("Failed to unpack burn");
    }

    schema::JettonBurn burn;
    burn.trace_id = transaction.trace_id;
    burn.transaction_hash = transaction.hash;
    burn.transaction_lt = transaction.lt;
    burn.transaction_now = transaction.now;
    if (auto* v = std::get_if<schema::TransactionDescr_ord>(&transaction.description)) {
      burn.transaction_aborted = v->aborted;
    } else {
      return td::Status::Error("Unexpected transaction description");
    }
    burn.mc_seqno = transaction.mc_seqno;

    burn.query_id = burn_record.query_id;
    if (!transaction.in_msg || !transaction.in_msg->source) {
      return td::Status::Error("Failed to unpack burn source");
    }
    burn.owner = transaction.in_msg->source.value();
    burn.jetton_wallet = convert::to_raw_address(transaction.account);
    burn.jetton_master = convert::to_raw_address(jetton_wallet.jetton);
    burn.amount = block::tlb::t_VarUInteger_16.as_integer(burn_record.amount);
    if (burn.amount.is_null()) {
      return td::Status::Error("Failed to unpack burn amount");
    }
    auto response_destination = convert::to_raw_address(burn_record.response_destination);
    if (response_destination.is_error()) {
      return response_destination.move_as_error_prefix("Failed to unpack burn response destination: ");
    }
    burn.response_destination = response_destination.move_as_ok();
    if (!burn_record.custom_payload.write().fetch_maybe_ref(burn.custom_payload)) {
      return td::Status::Error("Failed to fetch custom payload");
    }

    return burn;
  }

  td::Result<schema::NFTTransfer> parse_nft_transfer(const schema::NFTItemDataV2& nft_item, const schema::Transaction& transaction, td::Ref<vm::CellSlice> in_msg_body_cs) {
    tokens::gen::InternalMsgBody::Record_transfer_nft transfer_record;
    if (!tlb::csr_unpack_inexact(in_msg_body_cs, transfer_record)) {
      return td::Status::Error("Failed to unpack transfer");
    }

    schema::NFTTransfer transfer;
    transfer.trace_id = transaction.trace_id;
    transfer.transaction_hash = transaction.hash;
    transfer.transaction_lt = transaction.lt;
    transfer.transaction_now = transaction.now;
    if (auto* v = std::get_if<schema::TransactionDescr_ord>(&transaction.description)) {
      transfer.transaction_aborted = v->aborted;
    } else {
      transfer.transaction_aborted = 0;
    }
    transfer.mc_seqno = transaction.mc_seqno;

    transfer.query_id = transfer_record.query_id;
    transfer.nft_item = transaction.account;
    transfer.nft_item_index = nft_item.index;
    transfer.nft_collection = convert::to_raw_address(nft_item.collection_address);
    if (!transaction.in_msg.has_value() || !transaction.in_msg.value().source) {
      return td::Status::Error("Failed to fetch NFT old owner address");
    }
    transfer.old_owner = transaction.in_msg.value().source.value();
    auto new_owner = convert::to_raw_address(transfer_record.new_owner);
    if (new_owner.is_error()) {
      return new_owner.move_as_error_prefix("Failed to unpack new owner address: ");
    }
    transfer.new_owner = new_owner.move_as_ok();
    auto response_destination = convert::to_raw_address(transfer_record.response_destination);
    if (response_destination.is_error()) {
      return response_destination.move_as_error_prefix("Failed to unpack response destination: ");
    }
    transfer.response_destination = response_destination.move_as_ok();
    if (!transfer_record.custom_payload.write().fetch_maybe_ref(transfer.custom_payload)) {
      return td::Status::Error("Failed to fetch custom payload");
    }
    transfer.forward_amount = block::tlb::t_VarUInteger_16.as_integer(transfer_record.forward_amount);
    if (!fetch_forward_payload(transfer_record.forward_payload.write(), transfer.forward_payload)) {
      return td::Status::Error("Failed to fetch forward payload");
    }

    return transfer;
  }

  // edit_content replaces all records, telemint has no handler for it.
  // ton-blockchain/dns-contract@d081310 func/nft-item.fc:199-224
  // TelegramMessenger/telemint@1e47b28 func/nft-item.fc:130-142,257-267
  std::optional<schema::DnsWalletWrite> parse_dns_wallet_write(const schema::NFTItemDataV2& nft_item,
                                                               const schema::Transaction& transaction,
                                                               td::Ref<vm::CellSlice> in_msg_body_cs) {
    constexpr unsigned long long op_change_dns_record = 0x4eb1f0f9;
    constexpr unsigned long long op_edit_content = 0x1a0b9d51;
    static const td::Bits256 wallet_key = td::sha256_bits256("wallet");

    if (!NftItemDetectorR::is_dns_collection(nft_item.collection_address)) {
      return std::nullopt;
    }

    auto* descr = std::get_if<schema::TransactionDescr_ord>(&transaction.description);
    if (!descr || descr->aborted) {
      return std::nullopt;
    }
    auto* compute = std::get_if<schema::TrComputePhase_vm>(&descr->compute_ph);
    if (!compute || !compute->success) {
      return std::nullopt;
    }
    if (!transaction.in_msg || !transaction.in_msg->source || transaction.in_msg->bounced.value_or(false)) {
      return std::nullopt;
    }

    vm::CellSlice body = *in_msg_body_cs;
    unsigned long long op;
    if (!body.fetch_ulong_bool(32, op)) {
      return std::nullopt;
    }
    if (op == op_change_dns_record) {
      td::Bits256 key;
      if (!body.advance(64) || !body.fetch_bits_to(key) || key != wallet_key) {
        return std::nullopt;
      }
    } else if (op != op_edit_content) {
      return std::nullopt;
    }

    schema::DnsWalletWrite write;
    write.transaction_hash = transaction.hash;
    write.transaction_lt = transaction.lt;
    write.nft_item_address = transaction.account;
    write.writer = transaction.in_msg->source.value();
    write.op = static_cast<uint32_t>(op);
    return write;
  }

  struct DnsItemAuction {
    block::StdAddress max_bid_address;
    td::RefInt256 max_bid_amount;
    uint64_t auction_end_time{0};
  };

  struct DnsItemState {
    bool initialized{false};
    std::optional<block::StdAddress> owner_address;
    std::optional<DnsItemAuction> auction;
  };

  // Parses ton-blockchain/dns-contract@d081310 func/nft-item.fc:37-48 storage layout.
  static td::Result<DnsItemState> parse_dns_item_state(const td::Ref<vm::Cell>& data) {
    if (data.is_null()) {
      return DnsItemState{};
    }
    vm::CellSlice ds = vm::load_cell_slice(data);
    if (!ds.advance(256)) {
      return td::Status::Error("Failed to skip DNS item index");
    }
    block::StdAddress collection;
    if (!block::tlb::t_MsgAddressInt.extract_std_address(ds, collection)) {
      return td::Status::Error("Failed to parse DNS item collection address");
    }
    if (ds.size() == 0) {
      return DnsItemState{};
    }

    DnsItemState state;
    state.initialized = true;
    if (ds.size() >= 2 && ds.prefetch_ulong(2) == 0) {
      ds.advance(2);
    } else {
      block::StdAddress owner;
      if (!block::tlb::t_MsgAddressInt.extract_std_address(ds, owner)) {
        return td::Status::Error("Failed to parse DNS item owner address");
      }
      state.owner_address = std::move(owner);
    }
    if (!ds.advance_refs(2)) {
      return td::Status::Error("Failed to skip DNS item content and domain refs");
    }
    td::Ref<vm::Cell> auction_cell;
    if (!ds.fetch_maybe_ref(auction_cell)) {
      return td::Status::Error("Failed to fetch DNS item auction cell");
    }
    unsigned long long last_fill_up_time = 0;
    if (!ds.fetch_ulong_bool(64, last_fill_up_time)) {
      return td::Status::Error("Failed to fetch DNS item last_fill_up_time");
    }
    if (auction_cell.not_null()) {
      vm::CellSlice as = vm::load_cell_slice(auction_cell);
      block::StdAddress max_bid_address;
      if (!block::tlb::t_MsgAddressInt.extract_std_address(as, max_bid_address)) {
        return td::Status::Error("Failed to parse DNS auction max_bid_address");
      }
      auto max_bid_amount = block::tlb::t_Grams.as_integer_skip(as);
      if (max_bid_amount.is_null()) {
        return td::Status::Error("Failed to parse DNS auction max_bid_amount");
      }
      unsigned long long auction_end_time = 0;
      if (!as.fetch_ulong_bool(64, auction_end_time)) {
        return td::Status::Error("Failed to parse DNS auction_end_time");
      }
      state.auction = DnsItemAuction{std::move(max_bid_address), std::move(max_bid_amount),
                                     static_cast<uint64_t>(auction_end_time)};
    }
    return state;
  }

  static bool is_effective_dns_tx(const schema::Transaction& tx) {
    auto* descr = std::get_if<schema::TransactionDescr_ord>(&tx.description);
    if (!descr || descr->aborted) {
      return false;
    }
    auto* compute = std::get_if<schema::TrComputePhase_vm>(&descr->compute_ph);
    if (!compute || !compute->success) {
      return false;
    }
    return tx.in_msg && tx.in_msg->source && !tx.in_msg->bounced.value_or(false);
  }

  // Replays .ton item transactions in a single block against nft-item.fc:122-258.
  // All transactions in one block share now(), so an auction opened or bid on stays
  // active for the rest of the block; only the last bid takes auction_end_time from final_state.
  static std::vector<schema::DnsAuctionEvent> replay_dns_auction_block(
      const block::StdAddress& collection_address,
      DnsItemState state,
      const std::optional<DnsItemState>& final_state,
      std::vector<const schema::Transaction*> txs) {
    constexpr uint32_t op_outbid_notification = 0x557cea20u;
    constexpr uint32_t op_dns_balance_release = 0x4ed14b65u;

    auto message_opcode = [](const schema::Message& msg) -> std::optional<uint32_t> {
      if (msg.body.not_null()) {
        vm::CellSlice cs = vm::load_cell_slice(msg.body);
        if (cs.empty_ext()) {
          return 0u;
        }
        unsigned long long op = 0;
        if (cs.fetch_ulong_bool(32, op)) {
          return static_cast<uint32_t>(op);
        }
        return std::nullopt;
      }
      if (msg.opcode.has_value()) {
        return static_cast<uint32_t>(*msg.opcode);
      }
      return 0u;
    };

    auto find_out_msg = [&](const schema::Transaction& tx, uint32_t target_op) -> const schema::Message* {
      for (const auto& out_msg : tx.out_msgs) {
        if (message_opcode(out_msg) == target_op) {
          return &out_msg;
        }
      }
      return nullptr;
    };

    const std::string collection_raw = convert::to_raw_address(collection_address);
    std::vector<schema::DnsAuctionEvent> events;
    std::optional<std::size_t> last_bid_idx;

    for (const schema::Transaction* tx_ptr : txs) {
      if (!tx_ptr || !is_effective_dns_tx(*tx_ptr)) {
        continue;
      }
      const auto& tx = *tx_ptr;
      const auto& in_msg = *tx.in_msg;
      const auto& sender_raw = *in_msg.source;
      td::RefInt256 msg_value = in_msg.value ? in_msg.value->grams : td::make_refint(td::BigInt256(0));

      if (!state.initialized) {
        if (sender_raw != collection_raw || in_msg.body.is_null()) {
          continue;
        }
        vm::CellSlice body = vm::load_cell_slice(in_msg.body);
        block::StdAddress bidder;
        if (!block::tlb::t_MsgAddressInt.extract_std_address(body, bidder)) {
          continue;
        }
        state.initialized = true;
        state.auction = DnsItemAuction{bidder, msg_value, std::numeric_limits<uint64_t>::max()};

        schema::DnsAuctionEvent event;
        event.transaction_hash = tx.hash;
        event.transaction_lt = tx.lt;
        event.transaction_now = tx.now;
        event.mc_seqno = tx.mc_seqno;
        event.nft_item_address = tx.account;
        event.bid = schema::DnsAuctionBid{std::move(bidder), msg_value, "deploy", std::nullopt, std::nullopt};
        last_bid_idx = events.size();
        events.push_back(std::move(event));
        continue;
      }

      if (sender_raw == collection_raw) {
        // Collection message to an initialized item refunds the sender and leaves state unchanged.
        continue;
      }

      auto op = message_opcode(in_msg);
      if (!op) {
        continue;
      }

      const bool auction_complete = !state.auction || static_cast<uint64_t>(tx.now) > state.auction->auction_end_time;

      if (*op == 0) {
        if (auction_complete) {
          continue;
        }
        auto bidder_r = block::StdAddress::parse(sender_raw);
        if (bidder_r.is_error()) {
          continue;
        }
        auto bidder = bidder_r.move_as_ok();
        std::optional<schema::DnsAuctionOutbid> outbid;
        if (const auto* outbid_msg = find_out_msg(tx, op_outbid_notification);
            outbid_msg && outbid_msg->destination && outbid_msg->value) {
          auto out_addr_r = block::StdAddress::parse(*outbid_msg->destination);
          if (out_addr_r.is_ok()) {
            outbid = schema::DnsAuctionOutbid{out_addr_r.move_as_ok(), outbid_msg->value->grams};
          }
        }
        state.auction->max_bid_address = bidder;
        state.auction->max_bid_amount = msg_value;
        state.auction->auction_end_time = std::numeric_limits<uint64_t>::max();

        schema::DnsAuctionEvent event;
        event.transaction_hash = tx.hash;
        event.transaction_lt = tx.lt;
        event.transaction_now = tx.now;
        event.mc_seqno = tx.mc_seqno;
        event.nft_item_address = tx.account;
        event.bid = schema::DnsAuctionBid{std::move(bidder), msg_value, std::nullopt, std::nullopt, std::move(outbid)};
        last_bid_idx = events.size();
        events.push_back(std::move(event));
        continue;
      }

      const bool claim = auction_complete && state.auction;
      if (claim) {
        state.auction = std::nullopt;
      }

      const bool release = *op == op_dns_balance_release;
      std::optional<schema::DnsAuctionBid> bid;
      if (release) {
        auto bidder_r = block::StdAddress::parse(sender_raw);
        if (bidder_r.is_ok()) {
          auto bidder = bidder_r.move_as_ok();
          state.auction = DnsItemAuction{bidder, msg_value, std::numeric_limits<uint64_t>::max()};
          bid = schema::DnsAuctionBid{std::move(bidder), msg_value, "release", std::nullopt, std::nullopt};
        }
      }

      if (claim || release || bid) {
        schema::DnsAuctionEvent event;
        event.transaction_hash = tx.hash;
        event.transaction_lt = tx.lt;
        event.transaction_now = tx.now;
        event.mc_seqno = tx.mc_seqno;
        event.nft_item_address = tx.account;
        event.claim = claim;
        event.release = release;
        event.bid = std::move(bid);
        if (event.bid) {
          last_bid_idx = events.size();
        }
        events.push_back(std::move(event));
      }
    }

    if (last_bid_idx && final_state && final_state->auction) {
      events[*last_bid_idx].bid->auction_end_time = final_state->auction->auction_end_time;
    }
    return events;
  }

private:
  void process_dns_auction_block(const schema::Block& block,
                                 const std::unordered_map<block::StdAddress, block::StdAddress>& dot_ton_collections) {
    std::unordered_map<block::StdAddress, std::vector<const schema::Transaction*>> item_txs;
    for (const auto& tx : block.transactions) {
      if (dot_ton_collections.find(tx.account) != dot_ton_collections.end()) {
        item_txs[tx.account].push_back(&tx);
      }
    }
    if (item_txs.empty()) {
      return;
    }

    for (auto& [item_addr, txs] : item_txs) {
      if (std::none_of(txs.begin(), txs.end(), [](const auto* tx) { return is_effective_dns_tx(*tx); })) {
        continue;
      }

      // Only the state before the item's first transaction in the block is in the cell DB.
      // Failed transactions before the first effective one never change the data.
      const schema::Transaction* first_tx = txs.front();
      DnsItemState seed;
      if (first_tx->orig_status != schema::AccountStatus::nonexist &&
          first_tx->orig_status != schema::AccountStatus::uninit) {
        if (!block_->cell_db_reader_) {
          LOG(DEBUG) << "Failed to load DNS item seed for " << convert::to_raw_address(item_addr)
                     << ": cell_db_reader not available";
          continue;
        }
        auto cell_r = block_->cell_db_reader_->load_cell(first_tx->account_state_hash_before.as_slice());
        if (cell_r.is_error()) {
          LOG(DEBUG) << "Failed to load DNS item seed for " << convert::to_raw_address(item_addr) << ": "
                     << cell_r.move_as_error();
          continue;
        }
        auto account_r = ParseQuery::parse_account(cell_r.move_as_ok(), 0, td::Bits256{}, 0);
        if (account_r.is_error()) {
          LOG(DEBUG) << "Failed to load DNS item seed for " << convert::to_raw_address(item_addr) << ": "
                     << account_r.move_as_error();
          continue;
        }
        auto seed_r = parse_dns_item_state(account_r.move_as_ok().data);
        if (seed_r.is_error()) {
          LOG(DEBUG) << "Failed to parse DNS item seed for " << convert::to_raw_address(item_addr) << ": "
                     << seed_r.move_as_error();
          continue;
        }
        seed = seed_r.move_as_ok();
      }

      const auto& last_tx = *txs.back();
      std::optional<DnsItemState> final_state;
      for (const auto& acc_state : block_->account_states_) {
        if (acc_state.account == item_addr && acc_state.hash == last_tx.account_state_hash_after) {
          auto final_r = parse_dns_item_state(acc_state.data);
          if (final_r.is_ok()) {
            final_state = final_r.move_as_ok();
          }
          break;
        }
      }

      auto events = replay_dns_auction_block(dot_ton_collections.at(item_addr), std::move(seed), final_state, std::move(txs));
      for (auto& event : events) {
        block_->events_.push_back(std::move(event));
      }
    }
  }
};
