#pragma once
#include "td/actor/actor.h"
#include "IndexData.h"
#include "SmcScanner.h"
#include <set>

using ShardStateDataPtr = std::shared_ptr<ShardStateData>;


class ShardRangeScanner : public td::actor::Actor {
private:
    vm::AugmentedDictionary accounts_dict_;
    unsigned prefix_bits_;
    unsigned prefix_;
    td::Promise<std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>>> promise_;

public:
    ShardRangeScanner(vm::AugmentedDictionary accounts_dict, unsigned prefix_bits, unsigned prefix,
                     td::Promise<std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>>> promise);
    void start_up() override;
};

// Looks up one chunk of listed addresses against its own copy of the shard accounts
// dictionary and returns the found (address, ShardAccount) records
class AccountListLookupScanner : public td::actor::Actor {
private:
    vm::AugmentedDictionary accounts_dict_;
    std::vector<block::StdAddress> addresses_;
    ton::ShardIdFull shard_;
    td::Promise<std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>>> promise_;

public:
    AccountListLookupScanner(vm::AugmentedDictionary accounts_dict, std::vector<block::StdAddress> addresses,
                             ton::ShardIdFull shard,
                             td::Promise<std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>>> promise);
    void start_up() override;
};

class ShardStateScanner: public td::actor::Actor {
private:
  td::actor::ActorId<DbScanner> db_scanner_;
  std::size_t current_shard_index_;
  ReloadShardStateContextPtr reload_context_;

  ShardStateDataPtr shard_state_data_;
  Options options_;

  ScanRanges ranges_;
  unsigned next_range_{0};
  unsigned in_flight_{0};
  ton::ShardIdFull shard_;
  std::size_t accounts_cnt_{0};
  std::uint32_t completed_batches_since_reload_{0};
  bool refresh_in_progress_{false};

public:
  ShardStateScanner(td::actor::ActorId<DbScanner> db_scanner,
                    std::size_t current_shard_index,
                    ReloadShardStateContextPtr reload_context,
                    ShardStateDataPtr shard_state_data,
                    Options options, ScanRanges ranges);

  void schedule_next();
  void start_up() override;

  void range_scan_completed(unsigned range, std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>> results);

  void range_parsed(unsigned range, std::vector<InsertData> results);
  void batch_inserted(unsigned range);
  void fail_range(unsigned range, td::Status error);
  void request_shard_state_reload();
  void got_reload_cell_db_reader(td::Result<std::shared_ptr<vm::CellDbReader>> result);
};

// Scans accounts already assigned to this shard through the normal parse-and-insert path.
// Targeted scans do not use checkpoints or reload shard state.
class AccountListShardScanner: public td::actor::Actor {
private:
  ShardStateDataPtr shard_state_data_;
  Options options_;
  std::vector<block::StdAddress> addresses_;

  ton::ShardIdFull shard_;
  std::size_t next_index_{0};
  std::uint32_t batches_in_flight_{0};

  // Per-shard counters for the final summary.
  std::size_t found_cnt_{0};
  std::size_t missing_cnt_{0};
  std::size_t inserted_batches_{0};

public:
  AccountListShardScanner(ton::ShardIdFull shard, ShardStateDataPtr shard_state_data, Options options, std::vector<block::StdAddress> addresses);

  void start_up() override;
  void schedule_next();
  void chunk_looked_up(std::vector<std::pair<td::Bits256, block::gen::ShardAccount::Record>> results);
  void batch_parsed(std::vector<InsertData> results);
  void batch_inserted();
  void fail_batch(td::Status error);
};
