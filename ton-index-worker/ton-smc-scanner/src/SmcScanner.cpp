#include "SmcScanner.h"
#include "convert-utils.h"
#include "ShardBatchScanner.h"
#include "td/utils/base64.h"
#include <block/block.h>

void SmcScanner::start_up() {
    auto P = td::PromiseCreator::lambda([seqno = options_.seqno_, SelfId = actor_id(this)](td::Result<schema::MasterchainBlockDataState> R){
        if (R.is_error()) {
            LOG(ERROR) << "Failed to get seqno " << seqno << ": " << R.move_as_error();
            std::_Exit(2);
        }
        td::actor::send_closure(SelfId, &SmcScanner::got_block, R.move_as_ok());
    });

    td::actor::send_closure(db_scanner_, &DbScanner::fetch_seqno, options_.seqno_, std::move(P));
}

void SmcScanner::got_block(schema::MasterchainBlockDataState block) {
    LOG(INFO) << "Got block data state";
    if (block.shard_blocks_.empty() || !block.shard_blocks_.front().handle->id().is_masterchain() ||
        block.shard_blocks_.front().handle->id().id.seqno != options_.seqno_) {
        LOG(ERROR) << "Missing masterchain state at " << options_.seqno_;
        std::_Exit(2);
    }
    AllShardStates shard_states;
    shard_states.reserve(block.shard_blocks_.size());
    auto reload_context = std::make_shared<ReloadShardStateContext>();
    reload_context->state_root_hashes_.reserve(block.shard_blocks_.size());
    reload_context->config_block_id_ = block.shard_blocks_[0].handle->id();
    for (const auto &shard_ds : block.shard_blocks_) {
        shard_states.push_back(shard_ds.block_state);
        reload_context->state_root_hashes_.push_back(shard_ds.handle->state());
    }

    auto config_r = block::ConfigInfo::extract_config(
        block.shard_blocks_[0].block_state,
        reload_context->config_block_id_,
        block::ConfigInfo::needCapabilities | block::ConfigInfo::needLibraries | block::ConfigInfo::needShardHashes);
    if (config_r.is_error()) {
        LOG(ERROR) << "Failed to extract config: " << config_r.move_as_error();
        std::_Exit(2);
    }
    auto config = std::shared_ptr<block::ConfigInfo>(config_r.move_as_ok());

    // Verify the actual roots against the MC shard list before registering any work.
    auto ids = config->get_shard_hash_ids_ext(true);
    std::set<ton::BlockIdExt> expected(ids.begin(), ids.end());
    expected.insert(reload_context->config_block_id_);
    std::vector<ShardStateDataPtr> states;
    for (const auto& ds : block.shard_blocks_) {
        auto data = std::make_shared<ShardStateData>();
        data->shard_states_ = shard_states;
        data->config_ = config;
        auto& state = data->sstate_;
        if (!expected.erase(ds.handle->id()) || td::Bits256(ds.block_state->get_hash().bits()) != ds.handle->state() ||
            !tlb::unpack_cell(ds.block_state, state) ||
            ton::ShardIdFull(block::ShardId(state.shard_id)) != ds.handle->id().shard_full() ||
            state.seq_no != ds.handle->id().id.seqno) {
            LOG(ERROR) << "Unexpected shard state " << ds.handle->id().to_str();
            std::_Exit(2);
        }
        states.push_back(std::move(data));
    }
    if (!expected.empty()) {
        LOG(ERROR) << "Missing shard at " << options_.seqno_ << ": " << expected.begin()->to_str();
        std::_Exit(2);
    }

    if (options_.account_addresses_) {
        std::vector<std::vector<block::StdAddress>> per_shard_addresses(states.size());
        for (const auto &address : *options_.account_addresses_) {
            bool routed = false;
            for (std::size_t i = 0; i < states.size(); ++i) {
                if (ton::shard_contains(block.shard_blocks_[i].handle->id().shard_full(), ton::extract_addr_prefix(address.workchain, address.addr))) {
                    per_shard_addresses[i].push_back(address);
                    routed = true;
                    break;
                }
            }
            if (!routed) {
                LOG(WARNING) << "Listed account " << address.workchain << ":" << address.addr.to_hex()
                             << " does not belong to any scanned shard, skipping";
            }
        }

        for (std::size_t i = 0; i < states.size(); ++i) {
            if (per_shard_addresses[i].empty()) {
                continue;
            }
            std::string actor_name = "ALScanner:" + block.shard_blocks_[i].handle->id().shard_full().to_str();
            td::actor::create_actor<AccountListShardScanner>(
                actor_name,
                block.shard_blocks_[i].handle->id().shard_full(),
                states[i],
                options_,
                std::move(per_shard_addresses[i])).release();
        }
        stop();
        return;
    }

    std::vector<ScanRanges> ranges;
    for (const auto& ds : block.shard_blocks_) ranges.emplace_back(ds.handle->id().shard_full());
    if (options_.full_snapshot()) {
        try {
            const auto root = td::base64_encode(reload_context->config_block_id_.root_hash.as_slice());
            prepare_snapshot(*options_.snapshot_db_, options_.seqno_, root, options_.testnet_, options_.max_data_depth_, ranges);
        } catch (const std::exception& e) {
            LOG(ERROR) << "Cannot initialize snapshot: " << e.what();
            std::_Exit(2);
        }
    }
    for (std::size_t index = 0; index < block.shard_blocks_.size(); ++index) {
        const auto &shard_ds = block.shard_blocks_[index];
        std::string actor_name = "SScanner:" + shard_ds.handle->id().shard_full().to_str();
        td::actor::create_actor<ShardStateScanner>(
            actor_name,
            db_scanner_,
            index,
            reload_context,
            std::move(states[index]),
            options_, std::move(ranges[index])).release();
    }
    stop();
}
