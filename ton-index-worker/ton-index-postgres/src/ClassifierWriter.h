#pragma once

#include "ClassifierFailure.h"
#include "ClassifyCore.h"

#include <pqxx/pqxx>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

// Writes live results or task replacements in a caller-owned transaction.
// Live batches take non-blocking seqno advisory locks and write via chunked
// bulk inserts, falling back to per-block/per-trace isolation on data errors.
namespace mch {

void classify_lock_blocks(pqxx::dbtransaction &txn, const std::vector<std::uint32_t> &seqnos);
void record_block_issue(pqxx::dbtransaction &txn, std::uint32_t mc_seqno, const std::string &reason);
void record_pending_blocks(pqxx::dbtransaction &txn, const std::vector<std::uint32_t> &seqnos);
bool has_fresh_pending_blocks(pqxx::dbtransaction &txn, const std::vector<std::uint32_t> &seqnos,
                              std::chrono::seconds max_age = std::chrono::seconds{45});
std::optional<std::uint32_t> find_recent_pending_seqno(
    pqxx::dbtransaction &txn, std::uint32_t min_seqno, std::uint32_t max_seqno,
    std::chrono::seconds max_age = std::chrono::seconds{600});

struct ClassifierWriterStats {
  std::uint64_t blocks_written{0}, blocks_already_marked{0}, rows{0}, account_rows{0}, failed_traces{0};
  std::uint64_t rejected_traces{0};
  std::uint64_t blocks_unmarked{0}, rescue_unset{0}, rescue_rejected{0};
};

struct LiveBlockWrite {
  std::uint32_t mc_seqno;
  const BlockClassification *bc;
};

struct LiveBatchOptions {
  std::size_t max_json_bytes = 16u << 20;
  std::chrono::milliseconds budget{30'000};
  bool only_pending = false;
};

void classify_live_write(pqxx::dbtransaction &txn, std::uint32_t mc_seqno,
                         const BlockClassification &bc, ClassifierWriterStats &st);
void classify_live_batch(pqxx::dbtransaction &txn, const std::vector<LiveBlockWrite> &blocks,
                         ClassifierWriterStats &st, const LiveBatchOptions &opts = {});

struct TaskWrite {
  std::uint32_t mc_seqno;
  const BlockClassification *bc;
  bool whole_seqno;
  std::vector<std::int32_t> task_ids;
};

enum class TaskWriteResult { done, ineligible };

TaskWriteResult classify_task_replace(pqxx::dbtransaction &txn, const TaskWrite &w, ClassifierWriterStats &st);

}  // namespace mch
