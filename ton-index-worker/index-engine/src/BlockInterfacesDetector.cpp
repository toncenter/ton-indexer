#include "BlockInterfacesDetector.h"
#include <td/actor/MultiPromise.h>
#include "Statistics.h"
#include "AccountStateHistory.h"
#include "smc-interfaces/AccountLookupContext.h"

// class methods
void BlockInterfaceProcessor::start_up() {
  timer_.resume();
  auto account_states_to_detect = account_history::final_states(*block_);
  if (trace_ids_) {
    // Match merge_trace_interface_memo, which reads the final interface for
    // tx.account. Preserve all shard roots and parent lookups for dependencies.
    std::unordered_set<block::StdAddress> accounts;
    for (const auto& shard : block_->blocks_) {
      for (const auto& tx : shard.transactions) {
        if (trace_ids_->contains(tx.trace_id)) accounts.insert(tx.account);
      }
    }
    std::erase_if(account_states_to_detect, [&](const auto& entry) { return !accounts.contains(entry.first); });
  }

  std::vector<td::Ref<vm::Cell>> shard_states;
  for (const auto &shard_state : block_->mc_block_.shard_blocks_) {
    shard_states.push_back(shard_state.block_state);
  }
  auto lookup = std::make_shared<AccountLookupContext>(shard_states, parents_, parent_view_, block_->cell_db_reader_);

  auto P = td::PromiseCreator::lambda(
      [&, SelfId = actor_id(this)](td::Result<td::Unit> res) mutable {
        td::actor::send_closure(SelfId, &BlockInterfaceProcessor::finish,
                                std::move(res));
      });

  td::MultiPromise mp;
  auto ig = mp.init_guard();
  ig.add_promise(std::move(P));

  for (const auto &[_, state] : account_states_to_detect) {
    const auto& account_state = *state;
    if (dex_snapshots_enabled() && (!account_state.code_hash || account_state.code.is_null() ||
        !dex_constants::is_pool_code_hash(account_state.code_hash->to_hex()))) {
      if (auto gone = make_dex_pool_removal(account_state.account, account_state.code_hash.value_or(td::Bits256::zero()),
                                            account_state.last_trans_lt)) {
        dex_pool_snapshots_.push_back(std::move(*gone));
        dex_removed_.insert(account_state.account);
      }
    }
    // Select the final state BEFORE filtering: a later destruction/freeze must
    // supersede an earlier active state from another shard block in this MC.
    interfaces_[account_state.account] = {};
    if (!account_state.code_hash || !account_state.data_hash ||
        account_state.code.is_null() || account_state.data.is_null()) {
      continue;
    }
    auto code_hash = account_state.code_hash.value();
    if (contract_methods_.find(code_hash) == contract_methods_.end()) {
      auto methods_result = parse_contract_methods(account_state.code, block_->mc_block_.config_.get());
      if (methods_result.is_ok()) {
        for (auto method_id : methods_result.move_as_ok()) {
          contract_methods_.emplace(code_hash, method_id);
        }
      }
    }
    auto token_detection = std::make_shared<TokenDetectionStatus>();
    td::actor::create_actor<FullDetector>("InterfacesDetector", account_state.account, account_state.code, account_state.data, shard_states, block_->mc_block_.config_,
                td::PromiseCreator::lambda([SelfId = actor_id(this), account_state, token_detection, promise = ig.get_promise()](td::Result<std::vector<typename FullDetector::DetectedInterface>> interfaces) mutable {
                    if (interfaces.is_error()) {
                        promise.set_error(interfaces.move_as_error());
                        return;
                    }
                    auto detected_interfaces = interfaces.move_as_ok();
                    td::actor::send_closure(SelfId, &BlockInterfaceProcessor::process_address_interfaces, account_state.account, std::move(detected_interfaces), 
                                            account_state.code_hash.value(), account_state.data_hash.value(), account_state.last_trans_lt,
                                            account_state.timestamp, *token_detection, std::move(promise));
            }), token_detection, DetectionOptions{true, lookup}).release();
  }
}
void BlockInterfaceProcessor::process_address_interfaces(
    block::StdAddress address,
    std::vector<FullDetector::DetectedInterface> interfaces,
    td::Bits256 code_hash, td::Bits256 data_hash, uint64_t last_trans_lt,
    uint32_t last_trans_now, TokenDetectionStatus token_detection, td::Promise<td::Unit> promise) {
  token_detection_[address] = token_detection;
  const bool dex_snapshots = dex_snapshots_enabled();
  bool pool_detected = false;
  for (auto &interface : interfaces) {
    std::visit(
        [&](auto &&arg) {
          using T = std::decay_t<decltype(arg)>;
          if constexpr (std::is_same_v<T, DedustPoolDetector::Result> || std::is_same_v<T, StonfiPoolDetector::Result>) {
            pool_detected = true;
            // An older state of a pool removed later in this block gives no snapshot.
            if (dex_snapshots && !dex_removed_.contains(address)) {
              dex_pool_snapshots_.push_back(make_dex_pool_snapshot(arg, last_trans_lt, code_hash));
            }
          }
          if constexpr (std::is_same_v<T, JettonMasterDetectorR::Result>) {
            schema::JettonMasterDataV2 jetton_master_data;
            jetton_master_data.address = address;
            jetton_master_data.total_supply = arg.total_supply;
            jetton_master_data.mintable = arg.mintable;
            jetton_master_data.admin_address = arg.admin_address;
            jetton_master_data.jetton_content = arg.jetton_content;
            jetton_master_data.jetton_wallet_code_hash =
                arg.jetton_wallet_code_hash.bits();
            jetton_master_data.data_hash = data_hash;
            jetton_master_data.code_hash = code_hash;
            jetton_master_data.last_transaction_lt = last_trans_lt;
            jetton_master_data.last_transaction_now = last_trans_now;
            interfaces_[address].push_back(jetton_master_data);
          } else if constexpr (std::is_same_v<T,
                                              JettonWalletDetectorR::Result>) {
            schema::JettonWalletDataV2 jetton_wallet_data;
            jetton_wallet_data.balance = arg.balance;
            jetton_wallet_data.address = address;
            jetton_wallet_data.owner = arg.owner;
            jetton_wallet_data.jetton = arg.jetton;
            jetton_wallet_data.mintless_is_claimed = arg.mintless_is_claimed;
            jetton_wallet_data.last_transaction_lt = last_trans_lt;
            jetton_wallet_data.last_transaction_now = last_trans_now;
            jetton_wallet_data.code_hash = code_hash;
            jetton_wallet_data.data_hash = data_hash;
            interfaces_[address].push_back(jetton_wallet_data);
          } else if constexpr (std::is_same_v<T,
                                              NftCollectionDetectorR::Result>) {
            schema::NFTCollectionDataV2 nft_collection_data;
            nft_collection_data.address = address;
            nft_collection_data.next_item_index = arg.next_item_index;
            nft_collection_data.owner_address = arg.owner_address;
            nft_collection_data.collection_content = arg.collection_content;
            nft_collection_data.last_transaction_lt = last_trans_lt;
            nft_collection_data.last_transaction_now = last_trans_now;
            nft_collection_data.code_hash = code_hash;
            nft_collection_data.data_hash = data_hash;
            interfaces_[address].push_back(nft_collection_data);
          } else if constexpr (std::is_same_v<T, NftItemDetectorR::Result>) {
            schema::NFTItemDataV2 nft_item_data;
            nft_item_data.address = address;
            nft_item_data.init = arg.init;
            nft_item_data.index = arg.index;
            nft_item_data.collection_address = arg.collection_address;
            nft_item_data.owner_address = arg.owner_address;
            nft_item_data.content = arg.content;
            nft_item_data.last_transaction_lt = last_trans_lt;
            nft_item_data.last_transaction_now = last_trans_now;
            nft_item_data.code_hash = code_hash;
            nft_item_data.data_hash = data_hash;
            if (arg.dns_entry) {
              nft_item_data.dns_entry = schema::NFTItemDataV2::DNSEntry{
                  arg.dns_entry->domain, arg.dns_entry->wallet,
                  arg.dns_entry->next_resolver, arg.dns_entry->site_adnl,
                  arg.dns_entry->storage_bag_id, arg.dns_entry->max_bid_address,
                  arg.dns_entry->max_bid_amount, arg.dns_entry->auction_end_time,
                  arg.dns_entry->last_fill_up_time};
            }
            interfaces_[address].push_back(nft_item_data);
          } else if constexpr (std::is_same_v<T, GetGemsNftAuction::Result>) {
            schema::GetGemsNftAuctionData auction_data;
            auction_data.address = address;
            auction_data.end = arg.end;
            auction_data.end_time = arg.end_time;
            auction_data.mp_addr = arg.mp_addr;
            auction_data.nft_addr = arg.nft_addr;
            auction_data.nft_owner = arg.nft_owner;
            auction_data.last_bid = arg.last_bid;
            auction_data.last_member = arg.last_member;
            auction_data.min_step = arg.min_step;
            auction_data.mp_fee_addr = arg.mp_fee_addr;
            auction_data.mp_fee_factor = arg.mp_fee_factor;
            auction_data.mp_fee_base = arg.mp_fee_base;
            auction_data.royalty_fee_addr = arg.royalty_fee_addr;
            auction_data.royalty_fee_factor = arg.royalty_fee_factor;
            auction_data.royalty_fee_base = arg.royalty_fee_base;
            auction_data.max_bid = arg.max_bid;
            auction_data.min_bid = arg.min_bid;
            auction_data.created_at = arg.created_at;
            auction_data.last_bid_at = arg.last_bid_at;
            auction_data.is_canceled = arg.is_canceled;
            auction_data.activated = arg.activated;
            auction_data.step_time = arg.step_time;
            auction_data.last_query_id = arg.last_query_id;
            auction_data.jetton_wallet = arg.jetton_wallet;
            auction_data.jetton_master = arg.jetton_master;
            auction_data.is_broken_state = arg.is_broken_state;
            auction_data.public_key = arg.public_key;
            auction_data.last_transaction_lt = last_trans_lt;
            auction_data.last_transaction_now = last_trans_now;
            auction_data.code_hash = code_hash;
            auction_data.data_hash = data_hash;
            interfaces_[address].push_back(auction_data);
          } else if constexpr (std::is_same_v<T,
                                              GetGemsNftFixPriceSale::Result>) {
            schema::GetGemsNftFixPriceSaleData fix_price_sale_data;
            fix_price_sale_data.address = address;
            fix_price_sale_data.is_complete = arg.is_complete;
            fix_price_sale_data.created_at = arg.created_at;
            fix_price_sale_data.marketplace_address = arg.marketplace_address;
            fix_price_sale_data.nft_address = arg.nft_address;
            fix_price_sale_data.nft_owner_address = arg.nft_owner_address;
            fix_price_sale_data.full_price = arg.full_price;
            fix_price_sale_data.marketplace_fee_address =
                arg.marketplace_fee_address;
            fix_price_sale_data.marketplace_fee = arg.marketplace_fee;
            fix_price_sale_data.royalty_address = arg.royalty_address;
            fix_price_sale_data.royalty_amount = arg.royalty_amount;
            fix_price_sale_data.last_transaction_lt = last_trans_lt;
            fix_price_sale_data.last_transaction_now = last_trans_now;
            fix_price_sale_data.code_hash = code_hash;
            fix_price_sale_data.data_hash = data_hash;
            interfaces_[address].push_back(fix_price_sale_data);
          } else if constexpr (std::is_same_v<
                                   T, GetGemsNftFixPriceSaleV4::Result>) {
            schema::GetGemsNftFixPriceSaleV4Data fix_price_sale_v4_data;
            fix_price_sale_v4_data.address = address;
            fix_price_sale_v4_data.is_complete = arg.is_complete;
            fix_price_sale_v4_data.created_at = arg.created_at;
            fix_price_sale_v4_data.marketplace_address =
                arg.marketplace_address;
            fix_price_sale_v4_data.nft_address = arg.nft_address;
            fix_price_sale_v4_data.nft_owner_address = arg.nft_owner_address;
            fix_price_sale_v4_data.full_price = arg.full_price;
            fix_price_sale_v4_data.marketplace_fee_address =
                arg.marketplace_fee_address;
            fix_price_sale_v4_data.marketplace_fee = arg.marketplace_fee;
            fix_price_sale_v4_data.royalty_address = arg.royalty_address;
            fix_price_sale_v4_data.royalty_amount = arg.royalty_amount;
            fix_price_sale_v4_data.sold_at = arg.sold_at;
            fix_price_sale_v4_data.sold_query_id = arg.sold_query_id;
            fix_price_sale_v4_data.jetton_price_dict = arg.jetton_price_dict;
            fix_price_sale_v4_data.last_transaction_lt = last_trans_lt;
            fix_price_sale_v4_data.last_transaction_now = last_trans_now;
            fix_price_sale_v4_data.code_hash = code_hash;
            fix_price_sale_v4_data.data_hash = data_hash;
            interfaces_[address].push_back(fix_price_sale_v4_data);
          } else if constexpr (std::is_same_v<T, MultisigContract::Result>) {
            schema::MultisigContractData multisig_contract_data;
            multisig_contract_data.address = address;
            multisig_contract_data.next_order_seqno = arg.next_order_seqno;
            multisig_contract_data.threshold = arg.threshold;
            multisig_contract_data.signers = arg.signers;
            multisig_contract_data.proposers = arg.proposers;
            multisig_contract_data.last_transaction_lt = last_trans_lt;
            multisig_contract_data.last_transaction_now = last_trans_now;
            multisig_contract_data.code_hash = code_hash;
            multisig_contract_data.data_hash = data_hash;
            interfaces_[address].push_back(multisig_contract_data);
          } else if constexpr (std::is_same_v<T, MultisigOrder::Result>) {
            schema::MultisigOrderData multisig_order_data;
            multisig_order_data.address = address;
            multisig_order_data.multisig_address = arg.multisig_address;
            multisig_order_data.order_seqno = arg.order_seqno;
            multisig_order_data.threshold = arg.threshold;
            multisig_order_data.sent_for_execution = arg.sent_for_execution;
            multisig_order_data.approvals_mask = arg.approvals_mask;
            multisig_order_data.approvals_num = arg.approvals_num;
            multisig_order_data.expiration_date = arg.expiration_date;
            multisig_order_data.order = arg.order;
            multisig_order_data.signers = arg.signers;
            multisig_order_data.last_transaction_lt = last_trans_lt;
            multisig_order_data.last_transaction_now = last_trans_now;
            multisig_order_data.code_hash = code_hash;
            multisig_order_data.data_hash = data_hash;
            interfaces_[address].push_back(multisig_order_data);
          } else if constexpr (std::is_same_v<T, VestingContract::Result>) {
            schema::VestingData vesting_data;
            vesting_data.address = address;
            vesting_data.vesting_start_time = arg.vesting_start_time;
            vesting_data.vesting_total_duration = arg.vesting_total_duration;
            vesting_data.unlock_period = arg.unlock_period;
            vesting_data.cliff_duration = arg.cliff_duration;
            vesting_data.vesting_total_amount = arg.vesting_total_amount;
            vesting_data.vesting_sender_address = arg.vesting_sender_address;
            vesting_data.owner_address = arg.owner_address;
            vesting_data.whitelist = arg.whitelist;
            vesting_data.last_transaction_lt = last_trans_lt;
            vesting_data.last_transaction_now = last_trans_now;
            vesting_data.code_hash = code_hash;
            vesting_data.data_hash = data_hash;
            interfaces_[address].push_back(vesting_data);
          } else if constexpr (std::is_same_v<T, NominatorPoolContract::Result>) {
            schema::NominatorPoolData pool_data;
            pool_data.address = address;
            pool_data.state = arg.state;
            pool_data.nominators_count = arg.nominators_count;
            pool_data.stake_amount_sent = arg.stake_amount_sent;
            pool_data.validator_amount = arg.validator_amount;
            pool_data.validator_address = arg.validator_address;
            pool_data.validator_reward_share = arg.validator_reward_share;
            pool_data.max_nominators_count = arg.max_nominators_count;
            pool_data.min_validator_stake = arg.min_validator_stake;
            pool_data.min_nominator_stake = arg.min_nominator_stake;
            for (const auto& nominator : arg.nominators) {
              pool_data.nominators.push_back({
                  .address = nominator.address,
                  .balance = nominator.amount,
                  .pending_balance = nominator.pending_deposit_amount,
              });
            }
            pool_data.last_transaction_lt = last_trans_lt;
            pool_data.last_transaction_now = last_trans_now;
            pool_data.code_hash = code_hash;
            pool_data.data_hash = data_hash;
            interfaces_[address].push_back(std::move(pool_data));
          } else if constexpr (std::is_same_v<T, TelemintContract::Result>) {
            schema::TelemintData telemint_data;
            telemint_data.address = address;
            telemint_data.token_name = arg.token_name;
            telemint_data.bidder_address = arg.bidder_address;
            telemint_data.bid = arg.bid;
            telemint_data.bid_ts = arg.bid_ts;
            telemint_data.min_bid = arg.min_bid;
            telemint_data.end_time = arg.end_time;
            telemint_data.beneficiary_address = arg.beneficiary_address;
            telemint_data.initial_min_bid = arg.initial_min_bid;
            telemint_data.max_bid = arg.max_bid;
            telemint_data.min_bid_step = arg.min_bid_step;
            telemint_data.min_extend_time = arg.min_extend_time;
            telemint_data.duration = arg.duration;
            telemint_data.royalty_numerator = arg.royalty_numerator;
            telemint_data.royalty_denominator = arg.royalty_denominator;
            telemint_data.royalty_destination = arg.royalty_destination;
            telemint_data.last_transaction_lt = last_trans_lt;
            telemint_data.last_transaction_now = last_trans_now;
            telemint_data.code_hash = code_hash;
            telemint_data.data_hash = data_hash;
            interfaces_[address].push_back(telemint_data);
          } else if constexpr (std::is_same_v<T, DedustPoolDetector::Result>) {
            schema::DedustPoolData dedust_pool_data;
            dedust_pool_data.address = address;
            dedust_pool_data.asset_1 = arg.asset_1;
            dedust_pool_data.asset_2 = arg.asset_2;
            dedust_pool_data.last_transaction_lt = last_trans_lt;
            dedust_pool_data.last_transaction_now = last_trans_now;
            dedust_pool_data.code_hash = code_hash;
            dedust_pool_data.data_hash = data_hash;
            dedust_pool_data.reserve_1 = arg.reserve_1;
            dedust_pool_data.reserve_2 = arg.reserve_2;
            dedust_pool_data.is_stable = arg.is_stable;
            dedust_pool_data.fee = arg.fee;
            interfaces_[address].push_back(dedust_pool_data);
          }
        },
        interface);
  }
  if (dex_snapshots && !pool_detected && !dex_removed_.contains(address) &&
      dex_constants::is_pool_code_hash(code_hash.to_hex())) {
    auto removed = make_dex_pool_removal(address, code_hash, last_trans_lt);
    if (removed) {
      dex_pool_snapshots_.push_back(std::move(*removed));
    }
  }
  promise.set_value(td::Unit());
}
void BlockInterfaceProcessor::finish(td::Result<td::Unit> status) {
  if (status.is_error()) {
    promise_.set_error(status.move_as_error_prefix("Failed to detect interfaces: "));
  } else {
    block_->account_interfaces_ = std::move(interfaces_);
    block_->token_detection_ = std::move(token_detection_);
    block_->contract_methods_ = std::move(contract_methods_);
    block_->dex_pool_snapshots_ = std::move(dex_pool_snapshots_);
    promise_.set_result(std::move(block_));
  }
  g_statistics.record_time(DETECT_INTERFACES_SEQNO, timer_.elapsed() * 1e3);
  stop();
}
