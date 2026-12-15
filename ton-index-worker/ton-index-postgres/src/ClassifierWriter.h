#pragma once

#include "ClassifierFailure.h"
#include "ClassifyCore.h"
#include "PgConnectionActor.h"
#include "td/actor/coro.h"

#include <pqxx/pqxx>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace mch {

inline constexpr auto kCheckLeader = R"(
    WITH ts AS (
      SELECT clock_timestamp() AS checked_at
    )
    UPDATE _ton_indexer_leader
    SET last_heartbeat = ts.checked_at
    FROM ts
    WHERE id = 1
      AND leader_worker_id = $1
      AND last_heartbeat >= ts.checked_at - INTERVAL '20 seconds'
    RETURNING 1;
  )";

using PgId = td::actor::ActorId<pg::PgConnectionActor>;
pg::Request pending_blocks_request(const std::vector<std::uint32_t>& seqnos);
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
  std::shared_ptr<const BlockClassification> bc;
};

// Both paths own a separate result transaction. Inputs remain owned by
// the calling CPU actor until the coroutine returns.
td::actor::Task<ClassifierWriterStats> classify_live_batch(
    PgId db, const std::vector<LiveBlockWrite>& blocks, std::string leader = {}, bool only_pending = false);

struct TaskWrite {
  std::uint32_t mc_seqno;
  const BlockClassification *bc;
  bool whole_seqno;
  std::vector<std::int32_t> task_ids;
};

enum class TaskWriteResult { done, ineligible };

td::actor::Task<TaskWriteResult> classify_task_replace(PgId db, const TaskWrite &w, ClassifierWriterStats &st);

}  // namespace mch
