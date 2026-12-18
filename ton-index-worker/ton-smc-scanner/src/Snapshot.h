#pragma once

#include "ton/ton-shard.h"

#include <pqxx/pqxx>
#include <vector>

struct ScanRanges {
  ton::ShardIdFull shard;
  unsigned prefix_bits;
  unsigned first;
  std::vector<bool> committed;

  explicit ScanRanges(ton::ShardIdFull shard, unsigned basechain_bits = 16);
};

// Held for the scanner process lifetime. Targeted scans never create checkpoints.
void lock_scanner(pqxx::connection& db, bool full);
void prepare_snapshot(pqxx::connection& db, int seqno, const std::string& mc_root_hash,
                      bool testnet, int max_data_depth, std::vector<ScanRanges>& shards);
