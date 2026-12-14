#pragma once
#include <vector>
#include <memory>
#include <variant>
#include <set>
#include "crypto/common/refcnt.hpp"
#include "validator/interfaces/block.h"
#include "validator/interfaces/shard.h"
#include "validator/interfaces/block-handle.h"
#include "crypto/block/block-auto.h"
#include "crypto/block/block-parse.h"
#include "smc-interfaces/InterfacesDetector.h"

namespace mch { struct BlockClassification; }

namespace schema {

struct CurrencyCollection {
  td::RefInt256 grams;
  std::map<uint32_t, td::RefInt256> extra_currencies;
};

enum AccountStatus {
  uninit = block::gen::AccountStatus::acc_state_uninit,
  frozen = block::gen::AccountStatus::acc_state_frozen,
  active = block::gen::AccountStatus::acc_state_active,
  nonexist = block::gen::AccountStatus::acc_state_nonexist
};

enum AccStatusChange {
  acst_unchanged = block::gen::AccStatusChange::acst_unchanged,
  acst_frozen = block::gen::AccStatusChange::acst_frozen,
  acst_deleted = block::gen::AccStatusChange::acst_deleted
};

struct TrStoragePhase {
  td::RefInt256 storage_fees_collected;
  std::optional<td::RefInt256> storage_fees_due;
  AccStatusChange status_change;
};

struct TrCreditPhase {
  std::optional<td::RefInt256> due_fees_collected;
  CurrencyCollection credit;
};

enum ComputeSkipReason {
  cskip_no_state = block::gen::ComputeSkipReason::cskip_no_state,
  cskip_bad_state = block::gen::ComputeSkipReason::cskip_bad_state,
  cskip_no_gas = block::gen::ComputeSkipReason::cskip_no_gas,
  cskip_suspended = block::gen::ComputeSkipReason::cskip_suspended,
};

struct TrComputePhase_skipped {
  ComputeSkipReason reason;
};

struct TrComputePhase_vm {
  bool success;
  bool msg_state_used;
  bool account_activated;
  td::RefInt256 gas_fees;
  uint64_t gas_used;
  uint64_t gas_limit;
  std::optional<uint64_t> gas_credit;
  int8_t mode;
  int32_t exit_code;
  std::optional<int32_t> exit_arg;
  uint32_t vm_steps;
  td::Bits256 vm_init_state_hash;
  td::Bits256 vm_final_state_hash;
};

using TrComputePhase = std::variant<TrComputePhase_skipped,
                                    TrComputePhase_vm>;

struct StorageUsed {
  uint64_t cells;
  uint64_t bits;
};

struct TrActionPhase {
  bool success;
  bool valid;
  bool no_funds;
  AccStatusChange status_change;
  std::optional<td::RefInt256> total_fwd_fees;
  std::optional<td::RefInt256> total_action_fees;
  int32_t result_code;
  std::optional<int32_t> result_arg;
  uint16_t tot_actions;
  uint16_t spec_actions;
  uint16_t skipped_actions;
  uint16_t msgs_created;
  td::Bits256 action_list_hash;
  StorageUsed tot_msg_size;
};

struct TrBouncePhase_negfunds {
};

struct TrBouncePhase_nofunds {
  StorageUsed msg_size;
  td::RefInt256 req_fwd_fees;
};

struct TrBouncePhase_ok {
  StorageUsed msg_size;
  td::RefInt256 msg_fees;
  td::RefInt256 fwd_fees;
};

using TrBouncePhase = std::variant<TrBouncePhase_negfunds,
                                   TrBouncePhase_nofunds,
                                   TrBouncePhase_ok>;

struct SplitMergeInfo {
  uint8_t cur_shard_pfx_len;
  uint8_t acc_split_depth;
  td::Bits256 this_addr;
  td::Bits256 sibling_addr;
};

struct TransactionDescr_ord {
  bool credit_first;
  std::optional<TrStoragePhase> storage_ph;
  std::optional<TrCreditPhase> credit_ph;
  TrComputePhase compute_ph;
  std::optional<TrActionPhase> action;
  bool aborted;
  std::optional<TrBouncePhase> bounce;
  bool destroyed;
};

struct TransactionDescr_storage {
  TrStoragePhase storage_ph;
};

struct TransactionDescr_tick_tock {
  bool is_tock;
  TrStoragePhase storage_ph;
  TrComputePhase compute_ph;
  std::optional<TrActionPhase> action;
  bool aborted;
  bool destroyed;
};

struct TransactionDescr_split_prepare {
  SplitMergeInfo split_info;
  std::optional<TrStoragePhase> storage_ph;
  TrComputePhase compute_ph;
  std::optional<TrActionPhase> action;
  bool aborted;
  bool destroyed;
};

struct TransactionDescr_split_install {
  SplitMergeInfo split_info;
  // Transaction prepare_transaction;
  bool installed;
};

struct TransactionDescr_merge_prepare {
  SplitMergeInfo split_info;
  TrStoragePhase storage_ph;
  bool aborted;
};

struct TransactionDescr_merge_install {
  SplitMergeInfo split_info;
  // Transaction prepare_transaction;
  std::optional<TrStoragePhase> storage_ph;
  std::optional<TrCreditPhase> credit_ph;
  TrComputePhase compute_ph;
  std::optional<TrActionPhase> action;
  bool aborted;
  bool destroyed;
};

using TransactionDescr = std::variant<TransactionDescr_ord,
                                       TransactionDescr_storage,
                                       TransactionDescr_tick_tock,
                                       TransactionDescr_split_prepare,
                                       TransactionDescr_split_install,
                                       TransactionDescr_merge_prepare,
                                       TransactionDescr_merge_install>;

struct Message {
  td::Bits256 hash;
  std::optional<td::Bits256> hash_norm;
  std::optional<std::string> source;
  std::optional<std::string> destination;
  std::optional<CurrencyCollection> value;
  std::optional<td::RefInt256> fwd_fee;
  std::optional<td::RefInt256> ihr_fee;
  std::optional<td::RefInt256> extra_flags;
  std::optional<uint64_t> created_lt;
  std::optional<uint32_t> created_at;
  std::optional<int32_t> opcode;
  std::optional<bool> ihr_disabled;
  std::optional<bool> bounce;
  std::optional<bool> bounced;
  std::optional<td::RefInt256> import_fee;

  td::Ref<vm::Cell> body;
  std::string body_boc;

  td::Ref<vm::Cell> init_state;
  std::optional<std::string> init_state_boc;

  td::Bits256 trace_id;
};

struct Transaction {
  td::Ref<vm::Cell> raw;
  td::Bits256 hash;
  block::StdAddress account;
  uint64_t lt;
  td::Bits256 prev_trans_hash;
  uint64_t prev_trans_lt;
  uint32_t now;
  uint32_t mc_seqno;

  AccountStatus orig_status;
  AccountStatus end_status;

  std::optional<Message> in_msg;
  std::vector<Message> out_msgs;

  CurrencyCollection total_fees;

  td::Bits256 account_state_hash_before;
  td::Bits256 account_state_hash_after;

  td::Bits256 trace_id;
  TransactionDescr description;
};

struct BlockReference {
  int32_t workchain;
  int64_t shard;
  uint32_t seqno;
};

struct Block {
  int32_t workchain;
  int64_t shard;
  uint32_t seqno;
  std::string root_hash;
  std::string file_hash;

  std::optional<int32_t> mc_block_workchain;
  std::optional<int64_t> mc_block_shard;
  std::optional<uint32_t> mc_block_seqno;

  int32_t global_id;
  int32_t version;
  bool after_merge;
  bool before_split;
  bool after_split;
  bool want_merge;
  bool want_split;
  bool key_block;
  bool vert_seqno_incr;
  int32_t flags;
  int32_t gen_utime;
  uint64_t start_lt;
  uint64_t end_lt;
  int32_t validator_list_hash_short;
  int32_t gen_catchain_seqno;
  int32_t min_ref_mc_seqno;
  int32_t prev_key_block_seqno;
  int32_t vert_seqno;
  std::optional<int32_t> master_ref_seqno;
  std::string rand_seed;
  std::string created_by;

  // Native block dictionary aggregates, in nanotons (before fee burning).
  td::RefInt256 transaction_fees;
  td::RefInt256 import_fees;
  // ValueFlow Toncoin issuance and protocol burning, in nanotons.
  td::RefInt256 created;
  td::RefInt256 burned;

  // Stored post-state metrics: global_balance is masterchain-only (nanotons).
  // Absent queue counters stay unknown; no queue traversal or supply calculation.
  td::RefInt256 global_balance;
  std::optional<std::uint64_t> out_msg_queue_size;

  std::vector<Transaction> transactions;
  std::vector<BlockReference> prev_blocks;
};

struct MasterchainBlockShard {
  uint32_t mc_seqno;
  uint64_t mc_block_start_lt;
  int32_t mc_block_gen_utime;

  int32_t workchain;
  int64_t shard;
  uint32_t seqno;
};

// Successful deployment event; classification uses the incoming StateInit code.
struct Deployment {
  std::uint32_t mc_seqno;
  std::uint32_t gen_utime;
  block::StdAddress account;
  std::uint64_t lt;
  td::Bits256 tx_hash;
  std::optional<td::Bits256> init_code_hash;
  std::uint32_t out_msgs_count;
};

struct AccountState {
  td::Bits256 hash;           // Note: hash is not unique in case account_status is "nonexist"
  block::StdAddress account;
  uint32_t timestamp;
  CurrencyCollection balance;
  std::string account_status; // "uninit", "frozen", "active", "nonexist"
  std::optional<td::Bits256> frozen_hash;
  td::Ref<vm::Cell> code;
  std::optional<td::Bits256> code_hash;
  td::Ref<vm::Cell> data;
  std::optional<td::Bits256> data_hash;
  td::Bits256 last_trans_hash;
  uint64_t last_trans_lt;     // in "nonexist" case it is lt of block, not tx. TODO: fix it

  bool operator==(const AccountState& other) const {
    return hash == other.hash && account == other.account && timestamp == other.timestamp;
  }
};

//
// Traces
//
struct TraceEdge {
  td::Bits256 trace_id;
  td::Bits256 msg_hash;
  std::uint64_t msg_lt;
  std::optional<td::Bits256> left_tx;
  std::optional<td::Bits256> right_tx;
  enum Type { ord = 0, sys = 1, ext = 2, logs = 3 } type;
  bool incomplete;
  bool broken;

  std::string str() const {
    td::StringBuilder sb;
    sb << "TraceEdge("
       << td::base64_encode(trace_id.as_slice()) << ", "
       << td::base64_encode(msg_hash.as_slice()) << ", "
       << (left_tx.has_value() ? td::base64_encode(left_tx.value().as_slice()) : "null") << ", "
       << (right_tx.has_value() ? td::base64_encode(right_tx.value().as_slice()) : "null") << ", "
       << (incomplete) << ", " << broken << ")";
    return sb.as_cslice().str();
  }
};

struct Trace {
  td::Bits256 trace_id;
  std::optional<td::Bits256> external_hash;
  std::optional<td::Bits256> external_hash_norm;
  std::int32_t mc_seqno_start;
  std::int32_t mc_seqno_end;

  // meta
  std::uint64_t start_lt;
  std::uint32_t start_utime;

  std::uint64_t end_lt;
  std::uint32_t end_utime;

  enum State { complete = 0, pending = 1, broken = 2} state;

  std::int64_t pending_edges_;
  std::int64_t edges_;
  std::int64_t nodes_;

  std::vector<TraceEdge> edges;
};

struct TraceAssemblerState {
  std::vector<TraceEdge> pending_edges_;
  std::vector<Trace> pending_traces_;
};

struct JettonMasterDataV2 {
  block::StdAddress address;
  td::RefInt256 total_supply;
  bool mintable;
  std::optional<block::StdAddress> admin_address;
  std::optional<std::map<std::string, std::string>> jetton_content;
  td::Bits256 jetton_wallet_code_hash;
  td::Bits256 data_hash;
  td::Bits256 code_hash;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
};

struct JettonWalletDataV2 {
  td::RefInt256 balance;
  block::StdAddress address;
  block::StdAddress owner;
  block::StdAddress jetton;
  std::optional<bool> mintless_is_claimed;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

// One observation at an MC boundary. NULL existing terminates the last known
// value just like false does, but represents an unknown interval, not absence.
struct JettonWalletState {
  block::StdAddress account;
  std::uint32_t mc_seqno;
  std::uint32_t gen_utime;
  std::uint64_t last_tx_lt;
  std::optional<bool> existing;
  td::RefInt256 balance;

  bool valid() const {
    return existing.value_or(false)
        ? balance.not_null() && balance->is_valid() && balance->sgn() >= 0
        : balance.is_null();
  }
};

struct NFTItemState {
  block::StdAddress account;
  std::uint32_t mc_seqno;
  std::uint32_t gen_utime;
  std::uint64_t last_tx_lt;
  std::optional<bool> existing;
  std::optional<block::StdAddress> owner;

  bool valid() const {
    // addr_none is valid for a confirmed NFT. Unknown/absent observations must
    // not carry a stale owner across the boundary.
    return existing.value_or(false) || !owner;
  }
};

struct VestingData
{
  block::StdAddress address;
  uint32_t vesting_start_time;
  uint32_t vesting_total_duration;
  uint32_t unlock_period;
  uint32_t cliff_duration;
  td::RefInt256 vesting_total_amount;
  block::StdAddress vesting_sender_address;
  block::StdAddress owner_address;
  std::vector<block::StdAddress> whitelist;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

struct NominatorPoolNominator {
  block::StdAddress address;
  td::RefInt256 balance;
  td::RefInt256 pending_balance;
};

struct NominatorPoolData {
  block::StdAddress address;
  int state;
  int nominators_count;
  td::RefInt256 stake_amount_sent;
  td::RefInt256 validator_amount;
  block::StdAddress validator_address;
  int validator_reward_share;
  int max_nominators_count;
  td::RefInt256 min_validator_stake;
  td::RefInt256 min_nominator_stake;
  std::vector<NominatorPoolNominator> nominators;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

struct TelemintData
{
  block::StdAddress address;
  std::string token_name;
  // Auction state
  std::optional<block::StdAddress> bidder_address;
  td::RefInt256 bid;
  uint32_t bid_ts;
  td::RefInt256 min_bid;
  uint32_t end_time;
  // Auction config
  std::optional<block::StdAddress> beneficiary_address;
  std::optional<td::RefInt256> initial_min_bid;
  std::optional<td::RefInt256> max_bid;
  std::optional<td::RefInt256> min_bid_step;
  std::optional<uint32_t> min_extend_time;
  std::optional<uint32_t> duration;
  // Royalty
  int royalty_numerator;
  int royalty_denominator;
  block::StdAddress royalty_destination;
  // Metadata
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

struct JettonTransfer {
  td::Bits256 trace_id;
  td::Bits256 transaction_hash;
  uint64_t transaction_lt;
  uint32_t transaction_now;
  bool transaction_aborted;
  uint32_t mc_seqno;
  uint64_t query_id;
  td::RefInt256 amount;
  std::string source;
  std::string destination;
  std::string jetton_wallet;
  std::string jetton_master;  // ignore
  std::string response_destination;
  td::Ref<vm::Cell> custom_payload;
  td::RefInt256 forward_ton_amount;
  td::Ref<vm::Cell> forward_payload;
};

struct JettonBurn {
  td::Bits256 trace_id;
  td::Bits256 transaction_hash;
  uint64_t transaction_lt;
  uint32_t transaction_now;
  bool transaction_aborted;
  uint32_t mc_seqno;
  uint64_t query_id;
  std::string owner;
  std::string jetton_wallet;
  std::string jetton_master;  // ignore
  td::RefInt256 amount;
  std::string response_destination;
  td::Ref<vm::Cell> custom_payload;
};

struct NominatorPoolEvent {
  td::Bits256 trace_id;
  td::Bits256 transaction_hash;
  uint64_t transaction_lt;
  uint32_t transaction_now;
  uint32_t mc_seqno;

  std::string pool_address;
  std::string nominator_address;
  uint32_t event_index;
  std::string event_type;
  td::RefInt256 amount;
  td::RefInt256 balance_delta;
  td::RefInt256 pending_balance_delta;
  td::RefInt256 balance_before;
  td::RefInt256 balance_after;
  td::RefInt256 pending_balance_before;
  td::RefInt256 pending_balance_after;
  bool withdraw_request_before;
  bool withdraw_request_after;
};

struct NominatorPoolValidatorEvent {
  td::Bits256 transaction_hash;
  uint64_t transaction_lt;
  uint32_t transaction_now;
  uint32_t mc_seqno;

  std::string pool_address;
  std::string validator_address;
  std::string event_type;
  td::RefInt256 amount;
  td::RefInt256 balance_delta;
  td::RefInt256 balance_before;
  td::RefInt256 balance_after;
  std::optional<uint64_t> query_id;
  std::optional<uint32_t> cycle_start;
  uint32_t validator_reward_share;
};

struct ValidatorEvent {
  td::Bits256 transaction_hash;
  uint64_t transaction_lt;
  uint32_t transaction_now;
  uint32_t mc_seqno;

  std::string event_type;
  std::string stake_holder_address;
  std::optional<std::string> validator_pubkey;
  std::optional<std::string> adnl_addr;
  std::optional<uint32_t> election_id;
  std::optional<uint64_t> query_id;
  td::RefInt256 amount;
  std::optional<int32_t> reason;
};

struct ValidatorElectionParticipant {
  uint32_t election_id;
  std::string validator_pubkey;
  td::RefInt256 stake;
  uint32_t max_factor;
  std::string stake_holder_address;
  std::string adnl_addr;
  uint32_t source_mc_seqno;
};

struct ValidatorElection {
  uint32_t election_id;
  uint32_t elect_close;
  td::RefInt256 min_stake;
  td::RefInt256 total_stake;
  bool failed;
  bool finished;
  uint32_t source_mc_seqno;
  std::vector<ValidatorElectionParticipant> participants;
};

// One final observation per election, immediately before scheduled unfreezing.
// Principal and accumulated rewards are separate exact nano-unit amounts.
struct ValidatorRoundResult {
  uint32_t election_id;
  std::string vset_hash;
  td::RefInt256 total_stake;
  td::RefInt256 bonuses;
  uint32_t unfreeze_mc_seqno;
  uint32_t unfreeze_utime;
  uint64_t unfreeze_tx_lt;
  td::Bits256 unfreeze_tx_hash;

  bool valid() const {
    auto coins = [](const td::RefInt256& value) {
      return value.not_null() && value->is_valid() && value->sgn() >= 0 && value->bit_size(false) <= 120;
    };
    return vset_hash.size() == 64 && coins(total_stake) && coins(bonuses);
  }
};

struct ValidatorCycleMember {
  uint32_t utime_since;
  uint32_t validator_index;
  std::string validator_pubkey;
  std::string adnl_addr;
  uint64_t weight;
  std::optional<td::RefInt256> stake;
  uint32_t source_mc_seqno;
};

struct ValidatorCycle {
  std::optional<uint32_t> election_id;
  uint32_t utime_since;
  uint32_t utime_until;
  uint32_t total;
  uint32_t main;
  uint64_t total_weight;
  std::optional<td::RefInt256> total_stake;
  uint32_t source_mc_seqno;
  uint32_t validators_elected_for;
  uint32_t elections_start_before;
  uint32_t elections_end_before;
  uint32_t stake_held_for;
  uint32_t max_validators;
  uint32_t max_main_validators;
  uint32_t min_validators;
  td::RefInt256 min_stake;
  td::RefInt256 max_stake;
  td::RefInt256 min_total_stake;
  uint32_t max_stake_factor;
  std::vector<ValidatorCycleMember> members;
};

struct ValidatorComplaint {
  uint32_t election_id;
  std::string complaint_hash;
  std::string validator_pubkey;
  std::optional<std::string> adnl_addr;
  std::string description_boc;
  uint32_t created_at;
  uint32_t severity;
  std::string reward_address;
  td::RefInt256 paid;
  td::RefInt256 suggested_fine;
  uint32_t suggested_fine_part;
  std::string voted_validators;
  std::string vset_id;
  int64_t weight_remaining;
  double approved_percent;
  bool is_passed;
  uint32_t source_mc_seqno;
};

struct NFTCollectionDataV2 {
  block::StdAddress address;
  td::RefInt256 next_item_index;
  std::optional<block::StdAddress> owner_address;
  std::optional<std::map<std::string, std::string>> collection_content;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 data_hash;
  td::Bits256 code_hash;
};

struct NFTItemDataV2 {
  struct DNSEntry {
    std::string domain;
    std::optional<block::StdAddress> wallet;
    std::optional<block::StdAddress> next_resolver;
    std::optional<td::Bits256> site_adnl;
    std::optional<td::Bits256> storage_bag_id;
    std::optional<block::StdAddress> max_bid_address;
    td::RefInt256 max_bid_amount;
    std::optional<uint64_t> auction_end_time;
    std::optional<uint64_t> last_fill_up_time;
  };

  block::StdAddress address;
  bool init;
  td::RefInt256 index;
  std::optional<block::StdAddress> collection_address;
  std::optional<block::StdAddress> owner_address;
  std::optional<std::map<std::string, std::string>> content;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
  std::optional<DNSEntry> dns_entry;
};

struct NFTTransfer {
  td::Bits256 trace_id;
  td::Bits256 transaction_hash;
  uint64_t transaction_lt;
  uint32_t transaction_now;
  bool transaction_aborted;
  uint32_t mc_seqno;
  uint64_t query_id;
  block::StdAddress nft_item;
  td::RefInt256 nft_item_index;  // ignore
  std::optional<std::string> nft_collection;  // ignore
  std::string old_owner;
  std::string new_owner;
  std::string response_destination;
  td::Ref<vm::Cell> custom_payload;
  td::RefInt256 forward_amount;
  td::Ref<vm::Cell> forward_payload;
};

struct DnsWalletWrite {
  td::Bits256 transaction_hash;
  uint64_t transaction_lt;
  block::StdAddress nft_item_address;
  std::string writer;
  uint32_t op;
};

struct DnsAuctionClaim {
  block::StdAddress winner;
  td::RefInt256 amount;
  td::RefInt256 fill_up;
};

struct DnsAuctionRelease {
  std::optional<block::StdAddress> prev_owner;
  td::RefInt256 payout;
};

struct DnsAuctionOutbid {
  block::StdAddress address;
  td::RefInt256 amount;
};

struct DnsAuctionBid {
  block::StdAddress bidder;
  td::RefInt256 amount;
  std::optional<std::string> opens;
  std::optional<uint64_t> auction_end_time;
  std::optional<DnsAuctionOutbid> outbid;
};

struct DnsAuctionEvent {
  td::Bits256 transaction_hash;
  uint64_t transaction_lt{0};
  uint32_t transaction_now{0};
  uint32_t mc_seqno{0};
  block::StdAddress nft_item_address;
  std::optional<DnsAuctionClaim> claim;
  std::optional<DnsAuctionRelease> release;
  std::optional<DnsAuctionBid> bid;
};

struct GetGemsNftAuctionData {
  block::StdAddress address;
  bool end;
  uint32_t end_time;
  block::StdAddress mp_addr;
  block::StdAddress nft_addr;
  std::optional<block::StdAddress> nft_owner;
  td::RefInt256 last_bid;
  std::optional<block::StdAddress> last_member;
  uint32_t min_step;
  block::StdAddress mp_fee_addr;
  uint32_t mp_fee_factor, mp_fee_base;
  block::StdAddress royalty_fee_addr;
  uint32_t royalty_fee_factor, royalty_fee_base;
  td::RefInt256 max_bid;
  td::RefInt256 min_bid;
  uint32_t created_at;
  uint32_t last_bid_at;
  bool is_canceled;
  std::optional<bool> activated;
  std::optional<uint32_t> step_time;
  std::optional<uint64_t> last_query_id;
  std::optional<block::StdAddress> jetton_wallet;
  std::optional<block::StdAddress> jetton_master;
  std::optional<bool> is_broken_state;
  std::optional<td::RefInt256> public_key;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

struct GetGemsNftFixPriceSaleData {
  block::StdAddress address;
  bool is_complete;
  uint32_t created_at;
  block::StdAddress marketplace_address;
  block::StdAddress nft_address;
  std::optional<block::StdAddress> nft_owner_address;
  td::RefInt256 full_price;
  block::StdAddress marketplace_fee_address;
  td::RefInt256 marketplace_fee;
  block::StdAddress royalty_address;
  td::RefInt256 royalty_amount;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

struct GetGemsNftFixPriceSaleV4Data {
  block::StdAddress address;
  bool is_complete;
  uint32_t created_at;
  block::StdAddress marketplace_address;
  block::StdAddress nft_address;
  std::optional<block::StdAddress> nft_owner_address;
  td::RefInt256 full_price;
  block::StdAddress marketplace_fee_address;
  td::RefInt256 marketplace_fee;
  block::StdAddress royalty_address;
  td::RefInt256 royalty_amount;
  uint32_t sold_at;
  uint64_t sold_query_id;
  std::map<std::string, std::string> jetton_price_dict;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

struct MultisigContractData {
  block::StdAddress address;
  td::RefInt256 next_order_seqno;
  uint32_t threshold;
  std::vector<block::StdAddress> signers;
  std::vector<block::StdAddress> proposers;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

struct MultisigOrderData {
  block::StdAddress address;
  block::StdAddress multisig_address;
  td::RefInt256 order_seqno;
  uint32_t threshold;
  bool sent_for_execution;
  td::RefInt256 approvals_mask;
  uint32_t approvals_num;
  td::RefInt256 expiration_date;
  td::Ref<vm::Cell> order;
  std::vector<block::StdAddress> signers;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

struct DedustPoolData {
  block::StdAddress address;
  std::optional<block::StdAddress> asset_1;
  std::optional<block::StdAddress> asset_2;
  uint64_t last_transaction_lt;
  uint32_t last_transaction_now;
  td::RefInt256 reserve_1;
  td::RefInt256 reserve_2;
  bool is_stable;
  double fee;
  td::Bits256 code_hash;
  td::Bits256 data_hash;
};

// Trusted pool state or removal. Assets are raw jetton masters; empty means native TON.
struct DexPoolSnapshot {
  block::StdAddress address;
  std::string dex;  // dedust | stonfi
  int dex_version{0};
  std::string pool_type;
  td::Bits256 code_hash;
  std::optional<block::StdAddress> router;  // STON.fi
  bool removed{false};
  std::string asset0;
  std::string asset1;
  td::RefInt256 reserve0;
  td::RefInt256 reserve1;
  td::RefInt256 lp_fee;  // numerators over fee_denominator (DeDust: the trade fee)
  td::RefInt256 protocol_fee;
  td::RefInt256 ref_fee;
  td::RefInt256 fee_denominator;
  td::RefInt256 amp;
  td::RefInt256 rate;
  td::RefInt256 w0;
  bool is_locked{false};
  td::RefInt256 lp_supply;
  uint64_t last_transaction_lt{0};
};

//
// Containers
//
struct BlockDataState {
  td::Ref<ton::validator::BlockData> block_data;
  td::Ref<vm::Cell> block_state;
  ton::validator::ConstBlockHandle handle;
};

struct MasterchainBlockDataState {
  std::vector<BlockDataState> shard_blocks_;  // shard state like /shards method
  std::vector<BlockDataState> shard_blocks_diff_;  // blocks corresponding to mc_block.

  std::shared_ptr<block::ConfigInfo> config_;
};

// Net account-status changes in the MC and its newly included shard blocks.
struct AccountDeltas {
  std::uint32_t mc_seqno;
  std::uint32_t gen_utime;
  std::int64_t delta_uninit = 0;
  std::int64_t delta_active = 0;
  std::int64_t delta_frozen = 0;
};

using BlockchainEvent = std::variant<JettonTransfer,
                                     JettonBurn,
                                     NFTTransfer,
                                     DnsWalletWrite,
                                     DnsAuctionEvent,
                                     NominatorPoolEvent,
                                     NominatorPoolValidatorEvent,
                                     ValidatorEvent>;

using BlockchainInterfaceV2 = std::variant<JettonWalletDataV2,
                                           JettonMasterDataV2,
                                           NFTCollectionDataV2,
                                           NFTItemDataV2,
                                           GetGemsNftFixPriceSaleData,
                                           GetGemsNftFixPriceSaleV4Data,
                                           GetGemsNftAuctionData,
                                           MultisigContractData,
                                           MultisigOrderData,
                                           VestingData,
                                           NominatorPoolData,
                                           TelemintData,
                                           DedustPoolData>;
}  // namespace schema

namespace std {
template <>
struct hash<td::Bits256> {
  auto operator()(const td::Bits256 &k) const -> size_t {
    std::size_t seed = 0;
    for(const auto& el : k.as_array()) {
        seed ^= std::hash<td::uint8>{}(el) + 0x9e3779b9 + (seed << 6) + (seed >> 2);
    }
    return seed;
  }
};

template <>
struct hash<block::StdAddress> {
  auto operator()(const block::StdAddress &addr) const -> size_t {
    return std::hash<td::uint32>{}(addr.workchain) ^ std::hash<td::Bits256>{}(addr.addr);
  }
};
}  // namespace std

struct ParsedBlock {
  schema::MasterchainBlockDataState mc_block_;
  std::shared_ptr<vm::CellDbReader> cell_db_reader_;  // for loading previous states

  std::optional<schema::AccountDeltas> account_deltas_;
  // nullopt = not calculated; an empty vector = successfully calculated zero events.
  std::optional<std::vector<schema::Deployment>> deployments_;

  std::vector<schema::Block> blocks_;
  std::vector<schema::AccountState> account_states_;
  std::vector<schema::MasterchainBlockShard> shard_state_;

  std::vector<schema::Trace> traces_;
  std::shared_ptr<mch::BlockClassification> classification_;

  std::vector<schema::BlockchainEvent> events_;
  std::vector<schema::ValidatorElection> validator_elections_;
  std::vector<schema::ValidatorCycle> validator_cycles_;
  std::vector<schema::ValidatorRoundResult> validator_round_results_;
  std::vector<schema::ValidatorComplaint> validator_complaints_;

  std::unordered_map<block::StdAddress, std::vector<schema::BlockchainInterfaceV2>> account_interfaces_;
  // Final-state token probes: true = verified, false = proven non-match,
  // nullopt = failed/indeterminate. Absence from this map means not probed.
  std::unordered_map<block::StdAddress, TokenDetectionStatus> token_detection_;
  // An empty vector is a calculated empty MC; nullopt means not collected.
  std::optional<std::vector<schema::JettonWalletState>> jetton_wallet_states_;
  std::optional<std::vector<schema::NFTItemState>> nft_item_states_;
  std::vector<schema::DexPoolSnapshot> dex_pool_snapshots_;

  template <class T>
  std::vector<T> get_events() {
    std::vector<T> result;
    for (auto& event: events_) {
      if (std::holds_alternative<T>(event)) {
        result.push_back(std::get<T>(event));
      }
    }
    return result;
  }

  template <class T>
  std::vector<T> get_accounts_v2() {
    std::vector<T> result;
    for (const auto& [addr, interfaces]: account_interfaces_) {
      for (const auto& interface: interfaces) {
        if (std::holds_alternative<T>(interface)) {
          result.push_back(std::get<T>(interface));
        }
      }
    }
    return result;
  }

  std::unordered_multimap<td::Bits256, uint64_t> contract_methods_;
};

using ParsedBlockPtr = std::shared_ptr<ParsedBlock>;
