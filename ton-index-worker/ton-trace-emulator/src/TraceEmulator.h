#pragma once
#include <any>
#include <cstdint>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <td/actor/actor.h>
#include <emulator/transaction-emulator.h>
#include "DbScanner.h"
#include "EmulationContext.h"
#include "Measurement.h"

#include "smc-interfaces/InterfacesDetector.h"

using TraceId = td::Bits256;


enum class FinalityState : uint8_t {
    Emulated = 0,  // tx was emulated but not confirmed onchain
    Confirmed = 1, // block is signed but not yet finalized in masterchain
    Finalized = 2  // tx was committed to shard account and the shard account was committed to masterchain
};

struct TraceNode {
    td::Bits256 node_id; // hash of cur tx in msg
    block::StdAddress address;
    std::vector<std::unique_ptr<TraceNode>> children;
    td::Ref<vm::Cell> transaction_root;

    ton::BlockSeqno mc_block_seqno;
    ton::BlockId block_id;

    FinalityState finality_state{FinalityState::Emulated};

    int depth() const {
        int res = 0;
        for (const auto& child : children) {
            if (!child) {
                continue;
            }
            res = std::max(res, child->depth());
        }
        return res + 1;
    }

    int transactions_count() const {
        // int res = transaction_root.not_null() ? 1 : 0;
        int res = 1;
        for (const auto& child : children) {
            if (!child) {
                continue;
            }
            res += child->transactions_count();
        }
        return res;
    }

    int emulated_transactions_count() const {
        int res = finality_state == FinalityState::Emulated ? 1 : 0;
        for (const auto& child : children) {
            if (!child) {
                continue;
            }
            res += child->emulated_transactions_count();
        }
        return res;
    }

    int confirmed_transactions_count() const {
        int res = finality_state == FinalityState::Confirmed ? 1 : 0;
        for (const auto& child : children) {
            if (!child) {
                continue;
            }
            res += child->confirmed_transactions_count();
        }
        return res;
    }

    int finalized_transactions_count() const {
        int res = finality_state == FinalityState::Finalized ? 1 : 0;
        for (const auto& child : children) {
            if (!child) {
                continue;
            }
            res += child->finalized_transactions_count();
        }
        return res;
    }

    std::string to_string(int tabs = 0) const {
        std::stringstream ss;
        ss << std::endl;
        for (int i = 0; i < tabs; i++) {
            ss << "--";
        }
        // print account, lt, status, bounced, in_msg opcode
        block::gen::Transaction::Record trans;
        block::gen::TransactionDescr::Record_trans_ord descr;
        tlb::unpack_cell(transaction_root, trans);
        tlb::unpack_cell(trans.description, descr);
        ss << "TX acc=" << trans.account_addr.to_hex() << " lt=" << trans.lt << " outmsg_cnt=" << trans.outmsg_cnt << " aborted=" << descr.aborted << std::endl;

        for (const auto& child : children) {
            if (!child) {
                continue;
            }
            ss << child->to_string(tabs + 1);
        }
        return ss.str();
    }

    std::unordered_set<block::StdAddress> get_addresses(bool only_committed) const {
        if (only_committed && finality_state == FinalityState::Emulated) {
            return {};
        }
        std::unordered_set<block::StdAddress> addresses;
        addresses.insert(address);
        for (const auto& child : children) {
            if (!child) {
                continue;
            }
            auto child_addresses = child->get_addresses(only_committed);
            addresses.insert(child_addresses.begin(), child_addresses.end());
        }
        return addresses;
    }
};

struct Trace {
    td::Bits256 root_tx_hash{td::Bits256::zero()};
    td::Bits256 ext_in_msg_hash{td::Bits256::zero()};
    td::Bits256 ext_in_msg_hash_norm{td::Bits256::zero()};
    std::unique_ptr<TraceNode> root;
    td::Bits256 rand_seed{td::Bits256::zero()};
    bool tx_limit_exceeded{false};

    // Keeps the block's lazy cell store alive while the trace holds interior
    // transaction cells. Listener-emulated traces do not need an anchor.
    std::shared_ptr<const std::vector<td::Ref<vm::Cell>>> cell_anchor;

    // Shared shard-state and config handles for tier-2 account lookups.
    // Listener-emulated traces leave them empty and receive no tier-2 results.
    AllShardStates shard_states;
    std::shared_ptr<block::ConfigInfo> config;

    // Detector results feed in-process lookups. Serializer.hpp controls which
    // variants are also present in the Redis interface payload.
    using Detector = InterfacesDetector<JettonWalletDetectorR, JettonMasterDetectorR,
                                        NftItemDetectorR, NftCollectionDetectorR,
                                        GetGemsNftFixPriceSale, GetGemsNftAuction,
                                        GetGemsNftFixPriceSaleV4, DedustPoolDetector,
                                        NominatorPoolContract, MultisigOrder,
                                        TelemintContract>;

    std::multimap<block::StdAddress, block::Account, AddrCmp> emulated_accounts;
    
    // set of all detected interfaces for final state of accounts in trace (both emulated and non-emulated)
    std::unordered_map<block::StdAddress, std::vector<typename Detector::DetectedInterface>> interfaces;

    // set of detected interfaces for final committed state of accounts in trace (no emulated accounts)
    std::unordered_map<block::StdAddress, std::vector<typename Detector::DetectedInterface>> committed_interfaces;
    // final committed state of accounts in trace (no emulated accounts)
    std::unordered_map<block::StdAddress, block::Account> committed_accounts;

    bool contains_root_transaction() const {
        return root && root->node_id == ext_in_msg_hash;
    }

    int depth() const {
        if (!root) {
            return 0;
        }
        return root->depth();
    }

    int transactions_count() const {
        if (!root) {
            return 0;
        }
        return root->transactions_count();
    }

    std::string to_string() const {
        if (!root) {
            return {};
        }
        return root->to_string();
    }

    std::unordered_set<block::StdAddress> get_addresses(bool only_committed) const {
        if (!root) {
            return {};
        }
        return root->get_addresses(only_committed);
    }
};

td::Result<block::StdAddress> fetch_msg_dest_address(td::Ref<vm::Cell> msg, int& type);

struct EmulationMessage {
    td::Ref<vm::Cell> msg;
    size_t depth{1};
};

struct ShardEmulationState;

class TraceEmulatorImpl: public td::actor::Actor {
private:
    ton::BlockId block_id_;
    std::shared_ptr<EmulationContext> context_;
    std::weak_ptr<ShardEmulationState> shard_emulation_state_;

    std::shared_ptr<emulator::TransactionEmulator> emulator_;

    std::unordered_map<TraceNode *, std::pair<std::unique_ptr<TraceNode>, td::Promise<std::unique_ptr<TraceNode>>>> result_promises_;
public:
    TraceEmulatorImpl(ton::BlockId block_id, std::shared_ptr<EmulationContext> context,
                      std::weak_ptr<ShardEmulationState> shard_emulation_state)
        : block_id_(block_id), context_(std::move(context)),
          shard_emulation_state_(std::move(shard_emulation_state)) {
        emulator_ = std::make_shared<emulator::TransactionEmulator>(context_->get_config(), 0);
        auto libraries_root = context_->get_config()->get_libraries_root();
        emulator_->set_libs(vm::Dictionary(libraries_root, 256));
        // Ignore chksig only on the root transaction.
        emulator_->set_ignore_chksig(context_->consume_ignore_chksig());
    }

    void emulate(td::Ref<vm::Cell> in_msg, block::StdAddress address, ton::LogicalTime lt, size_t depth,
                 td::Promise<std::unique_ptr<TraceNode>> promise);

private:
    void child_emulated(TraceNode *parent_node_raw, std::unique_ptr<TraceNode> child, size_t ind);
    void child_error(TraceNode *parent_node_raw, td::Status error);
};

struct ShardEmulationState {
    std::mutex mutex;
    std::unordered_map<block::StdAddress, td::actor::ActorOwn<TraceEmulatorImpl>> actors;
    bool cancelled{false};
};

class ShardBlockEmulator: public td::actor::Actor {
private:
    ton::BlockId block_id_;
    std::shared_ptr<EmulationContext> context_;
    std::vector<EmulationMessage> in_msgs_; // only msgs to accounts in current shard
    td::Promise<std::vector<std::unique_ptr<TraceNode>>> promise_;

    std::shared_ptr<ShardEmulationState> shard_emulation_state_;
    std::vector<std::unique_ptr<TraceNode>> result_{};

    MeasurementPtr measurement_;
public:
    ShardBlockEmulator(ton::BlockId block_id, std::shared_ptr<EmulationContext> context,
                       std::vector<EmulationMessage> in_msgs,
                       td::Promise<std::vector<std::unique_ptr<TraceNode>>> promise,
                       const MeasurementPtr& measurement)
        : block_id_(block_id), context_(std::move(context)), in_msgs_(std::move(in_msgs)), promise_(std::move(promise)),
          shard_emulation_state_(std::make_shared<ShardEmulationState>()), measurement_(measurement) {
    }

    void start_up() override;
    void tear_down() override;

private:
    void error(td::Status error);
    void child_emulated(std::unique_ptr<TraceNode> node, size_t child_ind);
};

struct ShardIdHash {
  size_t operator()(const block::ShardId& s) const noexcept {
    return std::hash<int32_t>{}(s.workchain_id) ^ (std::hash<uint64_t>{}(s.shard_pfx) << 1);
  }
};

class MasterchainBlockEmulator: public td::actor::Actor {
    std::shared_ptr<emulator::TransactionEmulator> emulator_;
    std::shared_ptr<EmulationContext> context_;
    std::vector<EmulationMessage> in_msgs_;
    td::Promise<std::vector<std::unique_ptr<TraceNode>>> promise_;
    std::vector<std::unique_ptr<TraceNode>> result_{};
    
    std::unordered_map<td::Bits256, size_t> input_index_;
    std::unordered_map<block::ShardId, std::vector<std::unique_ptr<TraceNode>>, ShardIdHash> shard_results_;

    MeasurementPtr measurement_;

public:
    MasterchainBlockEmulator(std::shared_ptr<EmulationContext> context, std::vector<EmulationMessage> in_msgs,
                            td::Promise<std::vector<std::unique_ptr<TraceNode>>> promise,
                            const MeasurementPtr& measurement)
        : context_(std::move(context)), in_msgs_(std::move(in_msgs)), promise_(std::move(promise)),
          measurement_(measurement) {
    }

    void start_up() override;

private:
    void shard_emulated(block::ShardId shard, std::vector<std::unique_ptr<TraceNode>> shard_traces, td::Promise<> promise);
    void all_shards_emulated();
    void error(td::Status error);
    void next_mc_emulated(std::vector<std::unique_ptr<TraceNode>> children);
};

// Emulates whole trace, in_msg is external inbound message
class TraceEmulator: public td::actor::Actor {
private:
    schema::MasterchainBlockDataState mc_data_state_;
    td::Ref<vm::Cell> in_msg_;
    bool ignore_chksig_;
    td::Promise<Trace> promise_;
    td::Bits256 rand_seed_;
    MeasurementPtr measurement_;

    std::shared_ptr<EmulationContext> context_;

    td::Timer timer_{false};
public:
    TraceEmulator(schema::MasterchainBlockDataState mc_data_state, td::Ref<vm::Cell> in_msg, bool ignore_chksig, td::Promise<Trace> promise, const MeasurementPtr& measurement);

    void start_up() override;
    void finish(td::Result<std::vector<std::unique_ptr<TraceNode>>> root_r);
};
