#include "ShardBatchScanner.h"
#include "StateParser.h"

#include <algorithm>

ShardRangeScanner::ShardRangeScanner(vm::AugmentedDictionary accounts_dict, unsigned prefix_bits, unsigned prefix,
                                   td::Promise<std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>>> promise)
    : accounts_dict_(std::move(accounts_dict)), prefix_bits_(prefix_bits), prefix_(prefix), promise_(std::move(promise)) {
}

void ShardRangeScanner::start_up() {
    std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>> result;
    auto key = td::Bits256::zero();
    key.bits().store_uint(prefix_, prefix_bits_);
    // Match the prefix instead of an exclusive end key. The final bucket
    // includes the all-ones address, even though its successor cannot fit.
    for (bool first = true; ; first = false) {
        auto value = accounts_dict_.vm::DictionaryFixed::lookup_nearest_key(key.bits(), 256, true, first);
        if (value.is_null() || key.cbits().get_uint(prefix_bits_) != prefix_) break;
        block::gen::ShardAccount::Record account;
        if (!tlb::csr_unpack(accounts_dict_.extract_value(value), account)) {
            promise_.set_error(td::Status::Error("Failed to unpack ShardAccount for " + key.to_hex()));
            stop();
            return;
        }
        result.emplace_back(key, std::move(account));
    }
    promise_.set_value(std::move(result));
    stop();
}

ShardStateScanner::ShardStateScanner(td::actor::ActorId<DbScanner> db_scanner,
                                     std::size_t current_shard_index,
                                     ReloadShardStateContextPtr reload_context,
                                     ShardStateDataPtr shard_state_data,
                                     Options options, ScanRanges ranges)
    : db_scanner_(db_scanner)
    , current_shard_index_(current_shard_index)
    , reload_context_(std::move(reload_context))
    , shard_state_data_(std::move(shard_state_data))
    , options_(std::move(options))
    , ranges_(std::move(ranges))
    , shard_(ranges_.shard) {
}

void ShardStateScanner::start_up() {
    LOG(INFO) << "Shard " << shard_.to_str() << ": " << std::count(ranges_.committed.begin(), ranges_.committed.end(), true)
              << "/" << ranges_.committed.size() << " ranges already committed";
    schedule_next();
}

void ShardStateScanner::schedule_next() {
    if (refresh_in_progress_) return;
    vm::AugmentedDictionary accounts_dict{vm::load_cell_slice_ref(shard_state_data_->sstate_.accounts), 256,
                                           block::tlb::aug_ShardAccounts};
    while (in_flight_ < static_cast<unsigned>(options_.max_parallel_batches_) && next_range_ < ranges_.committed.size()) {
        const auto range = next_range_++;
        if (ranges_.committed[range]) continue;
        ++in_flight_;
        auto promise = td::PromiseCreator::lambda([self = actor_id(this), range](
                td::Result<std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>>> res) mutable {
            if (res.is_error()) {
                td::actor::send_closure(self, &ShardStateScanner::fail_range, range,
                                        res.move_as_error_prefix("Failed to scan range: "));
                return;
            }
            td::actor::send_closure(self, &ShardStateScanner::range_scan_completed, range, res.move_as_ok());
        });
        td::actor::create_actor<ShardRangeScanner>("range_scanner", accounts_dict, ranges_.prefix_bits,
                                                   ranges_.first + range, std::move(promise)).release();
    }
    if (in_flight_ == 0) {
        LOG(INFO) << "Shard " << shard_.to_str() << " finished with " << accounts_cnt_ << " accounts this run";
        stop();
    }
}

void ShardStateScanner::range_scan_completed(unsigned range, std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>> results) {
    if (results.empty()) {
        range_parsed(range, {});
        return;
    }

    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this), range](td::Result<std::vector<InsertData>> R) mutable {
        if (R.is_error()) {
            td::actor::send_closure(SelfId, &ShardStateScanner::fail_range, range,
                                    R.move_as_error_prefix("Failed to process batch: "));
            return;
        }
        td::actor::send_closure(SelfId, &ShardStateScanner::range_parsed, range, R.move_as_ok());
    });
    
    td::actor::create_actor<StateBatchParser>("parser", std::move(results), shard_state_data_, options_, std::move(P)).release();
}

void ShardStateScanner::range_parsed(unsigned range, std::vector<InsertData> results) {
    auto promise = td::PromiseCreator::lambda([self = actor_id(this), range](td::Result<td::Unit> res) mutable {
        if (res.is_error()) {
            td::actor::send_closure(self, &ShardStateScanner::fail_range, range,
                                    res.move_as_error_prefix("Failed to insert data: "));
            return;
        }
        td::actor::send_closure(self, &ShardStateScanner::batch_inserted, range);
    });
    const auto count = std::count_if(results.begin(), results.end(), [](const auto& row) {
        return std::holds_alternative<schema::AccountState>(row);
    });
    accounts_cnt_ += count;
    if (options_.full_snapshot()) {
        ScanCheckpoint checkpoint{shard_.to_str(), range, static_cast<std::size_t>(count)};
        td::actor::send_closure(options_.insert_manager_, &PostgreSQLInsertManager::insert_range,
                                std::move(results), std::move(checkpoint), std::move(promise));
    } else {
        td::actor::send_closure(options_.insert_manager_, &PostgreSQLInsertManager::insert_data,
                                std::move(results), std::move(promise));
    }
}

void ShardStateScanner::fail_range(unsigned range, td::Status error) {
    LOG(ERROR) << "Shard " << shard_.to_str() << " failed for range " << range << ": " << error;
    std::_Exit(2);
}

void ShardStateScanner::batch_inserted(unsigned range) {
    --in_flight_;
    ranges_.committed[range] = true;
    completed_batches_since_reload_++;
    if (refresh_in_progress_) {
        return;
    }
    if (options_.reload_shard_state_every_batches_ != 0 &&
        completed_batches_since_reload_ >= options_.reload_shard_state_every_batches_) {
        request_shard_state_reload();
        return;
    }

    schedule_next();
}

void ShardStateScanner::request_shard_state_reload() {
    // We intentionally rebuild shard-state roots from CellDb from time to time instead of
    // reusing the same root graph for the whole shard scan.
    //
    // Why this is needed:
    // 1. The scanner keeps traversing long-lived roots:
    //    - the shard accounts dictionary in shard_state_data_->sstate_.accounts
    //    - the shared shard-state roots used by interface detectors
    //    - config/libraries roots used by execute_smc_method()
    // 2. In TON VM, loading an ExtCell materializes and stores the corresponding DataCell
    //    under that live object graph. There is no general "unload this subtree" API that
    //    turns those loaded cells back into lazy/pruned placeholders.
    // 3. As scanning continues, repeated dictionary lookups and get-method execution keep
    //    attaching more loaded cells to the same roots, so the retained live graph grows.
    // 4. The practical way to drop that accumulated VM state is to stop using the old roots
    //    and rebuild a fresh graph from CellDb. In-flight actors still finish on the old
    //    ShardStateData, but once they release it, the old graph becomes collectible.
    //
    // Reloading is therefore a bounded-lifetime root rotation mechanism: it does not change
    // scanner semantics, it only prevents one root object graph from accumulating loaded VM
    // cells for the entire duration of a long scan.
    refresh_in_progress_ = true;
    LOG(INFO) << "Reloading shard-state snapshot for " << shard_.to_str() << " after "
              << completed_batches_since_reload_ << " completed batches";
    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this)](td::Result<std::shared_ptr<vm::CellDbReader>> result) {
        td::actor::send_closure(SelfId, &ShardStateScanner::got_reload_cell_db_reader, std::move(result));
    });
    td::actor::send_closure(db_scanner_, &DbScanner::get_cell_db_reader, std::move(P));
}

void ShardStateScanner::got_reload_cell_db_reader(td::Result<std::shared_ptr<vm::CellDbReader>> result) {
    if (result.is_error()) {
        LOG(FATAL) << "Failed to get CellDbReader for shard-state reload for " << shard_.to_str() << ": "
                   << result.move_as_error_prefix("");
    }

    auto reader = result.move_as_ok();
    AllShardStates shard_states;
    shard_states.reserve(reload_context_->state_root_hashes_.size());
    for (const auto &state_root_hash : reload_context_->state_root_hashes_) {
        auto state_r = reader->load_cell(state_root_hash.as_slice());
        if (state_r.is_error()) {
            LOG(FATAL) << "Failed to load fresh shard state for root hash " << state_root_hash.to_hex()
                       << " while reloading " << shard_.to_str() << ": "
                       << state_r.move_as_error_prefix("");
        }
        shard_states.push_back(state_r.move_as_ok());
    }

    if (current_shard_index_ >= shard_states.size()) {
        LOG(FATAL) << "Current shard index is out of range during shard-state reload for " << shard_.to_str();
    }

    auto shard_state_data = std::make_shared<ShardStateData>();
    shard_state_data->shard_states_ = std::move(shard_states);
    if (!tlb::unpack_cell(shard_state_data->shard_states_[current_shard_index_], shard_state_data->sstate_)) {
        LOG(FATAL) << "Failed to unpack reloaded ShardStateUnsplit for " << shard_.to_str();
    }

    auto config_r = block::ConfigInfo::extract_config(
        shard_state_data->shard_states_[0],
        reload_context_->config_block_id_,
        block::ConfigInfo::needCapabilities | block::ConfigInfo::needLibraries);
    if (config_r.is_error()) {
        LOG(FATAL) << "Failed to extract config from reloaded shard state for " << shard_.to_str() << ": "
                   << config_r.move_as_error_prefix("");
    }
    shard_state_data->config_ = std::shared_ptr<block::ConfigInfo>(config_r.move_as_ok());

    refresh_in_progress_ = false;
    shard_state_data_ = std::move(shard_state_data);
    completed_batches_since_reload_ = 0;
    schedule_next();
}

AccountListLookupScanner::AccountListLookupScanner(vm::AugmentedDictionary accounts_dict, std::vector<block::StdAddress> addresses,
                                                   ton::ShardIdFull shard,
                                                   td::Promise<std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>>> promise)
    : accounts_dict_(std::move(accounts_dict)), addresses_(std::move(addresses)),
      shard_(shard), promise_(std::move(promise)) {
}

void AccountListLookupScanner::start_up() {
    std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>> result;
    result.reserve(addresses_.size());
    for (const auto &address : addresses_) {
        auto shard_account_csr = accounts_dict_.lookup(address.addr);
        if (shard_account_csr.is_null()) {
            LOG(WARNING) << "Account " << address.workchain << ":" << address.addr.to_hex()
                         << " not found in shard " << shard_.to_str() << ", skipping";
            continue;
        }
        block::gen::ShardAccount::Record acc_info;
        if (!tlb::csr_unpack(std::move(shard_account_csr), acc_info)) {
            promise_.set_error(td::Status::Error("Failed to unpack ShardAccount for " + address.addr.to_hex()));
            stop();
            return;
        }
        result.emplace_back(address.addr, std::move(acc_info));
    }
    promise_.set_value(std::move(result));
    stop();
}

AccountListShardScanner::AccountListShardScanner(ton::ShardIdFull shard, ShardStateDataPtr shard_state_data, Options options,
                                                 std::vector<block::StdAddress> addresses)
    : shard_state_data_(std::move(shard_state_data))
    , options_(std::move(options))
    , addresses_(std::move(addresses))
    , shard_(shard) {
}

void AccountListShardScanner::start_up() {
    // Do NOT look anything up here: lookups are chunked and dispatched to parallel
    // AccountListLookupScanner actors so they overlap across scheduler threads with the
    // parse/insert pipeline instead of blocking one actor turn on the whole address list.
    LOG(INFO) << "Account-list mode: shard " << shard_.to_str() << " scanning " << addresses_.size()
              << " listed accounts in chunks of " << options_.batch_size_;
    schedule_next();
}

void AccountListShardScanner::schedule_next() {
    // Each spawned lookup actor gets its own copy of the accounts dictionary, built from a
    // read-only load of the shared shard state
    vm::AugmentedDictionary accounts_dict{vm::load_cell_slice_ref(shard_state_data_->sstate_.accounts), 256, block::tlb::aug_ShardAccounts};

    while (batches_in_flight_ < static_cast<std::uint32_t>(options_.max_parallel_batches_) && next_index_ < addresses_.size()) {
        std::size_t chunk_end = std::min<std::size_t>(next_index_ + options_.batch_size_, addresses_.size());
        std::vector<block::StdAddress> chunk(
            std::make_move_iterator(addresses_.begin() + next_index_),
            std::make_move_iterator(addresses_.begin() + chunk_end));
        next_index_ = chunk_end;

        auto P = td::PromiseCreator::lambda([SelfId = actor_id(this)](td::Result<std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>>> R) mutable {
            if (R.is_error()) {
                td::actor::send_closure(SelfId, &AccountListShardScanner::fail_batch,
                                        R.move_as_error_prefix("Failed to look up chunk: "));
                return;
            }
            td::actor::send_closure(SelfId, &AccountListShardScanner::chunk_looked_up, R.move_as_ok());
        });
        td::actor::create_actor<AccountListLookupScanner>("lookup", accounts_dict, std::move(chunk), shard_, std::move(P)).release();

        ++batches_in_flight_;
    }

    if (batches_in_flight_ == 0 && next_index_ >= addresses_.size()) {
        missing_cnt_ = addresses_.size() - found_cnt_;
        LOG(INFO) << "Account-list mode: shard " << shard_.to_str() << " finished: listed " << addresses_.size()
                  << ", found " << found_cnt_ << ", missing " << missing_cnt_
                  << ", inserted batches " << inserted_batches_;
        stop();
    }
}

void AccountListShardScanner::chunk_looked_up(std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>> results) {
    found_cnt_ += results.size();

    // An all-miss chunk yields nothing to parse/insert: it is a completed in-flight batch.
    if (results.empty()) {
        --batches_in_flight_;
        schedule_next();
        return;
    }

    // Feed the found records straight into the parse/insert pipeline
    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this)](td::Result<std::vector<InsertData>> R) mutable {
        if (R.is_error()) {
            td::actor::send_closure(SelfId, &AccountListShardScanner::fail_batch,
                                    R.move_as_error_prefix("Failed to process batch: "));
            return;
        }
        td::actor::send_closure(SelfId, &AccountListShardScanner::batch_parsed, R.move_as_ok());
    });
    td::actor::create_actor<StateBatchParser>("parser", std::move(results), shard_state_data_, options_, std::move(P)).release();
}

void AccountListShardScanner::batch_parsed(std::vector<InsertData> results) {
    if (results.empty()) {
        batch_inserted();
        return;
    }

    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this), cnt = results.size()](td::Result<td::Unit> R) mutable {
        if (R.is_error()) {
            td::actor::send_closure(SelfId, &AccountListShardScanner::fail_batch,
                                    R.move_as_error_prefix("Failed to insert data: "));
            return;
        }
        LOG(INFO) << "Account-list mode: inserted " << cnt << " accstates+interfaces";
        td::actor::send_closure(SelfId, &AccountListShardScanner::batch_inserted);
    });
    td::actor::send_closure(options_.insert_manager_, &PostgreSQLInsertManager::insert_data, std::move(results), std::move(P));
}

void AccountListShardScanner::batch_inserted() {
    ++inserted_batches_;
    --batches_in_flight_;
    schedule_next();
}

void AccountListShardScanner::fail_batch(td::Status error) {
    LOG(ERROR) << "Account-list mode: shard " << shard_.to_str() << " batch failed: " << error;
    std::_Exit(2);
}
