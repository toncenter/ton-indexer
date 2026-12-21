#pragma once

#include "ClassifierFailure.h"
#include "ClassifyCore.h"

#include <pqxx/pqxx>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

// Writes live results in a caller-owned transaction.
// Live batches take non-blocking seqno advisory locks and write via chunked
// bulk inserts, falling back to per-block/per-trace isolation on data errors.
namespace mch {

struct ReclassificationDeferred : std::runtime_error {
  enum class Scope { target, block, batch };
  Scope scope;
  explicit ReclassificationDeferred(const std::string &reason, Scope scope = Scope::target)
      : std::runtime_error(reason), scope(scope) {}
};

// Returns a fresh transaction holding both destination locks. Only lock acquisition is retried.
std::unique_ptr<pqxx::work> begin_reclassification(pqxx::connection &db, const std::vector<std::uint32_t> &seqnos, bool archive);
void record_block_issue(pqxx::dbtransaction &txn, std::uint32_t mc_seqno, const std::string &reason);
void record_pending_blocks(pqxx::dbtransaction &txn, const std::vector<std::uint32_t> &seqnos);
inline constexpr std::chrono::seconds kPendingBlockMaxAge{45};
bool has_fresh_pending_blocks(pqxx::dbtransaction &txn, const std::vector<std::uint32_t> &seqnos,
                              std::chrono::seconds max_age = kPendingBlockMaxAge);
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

}  // namespace mch
