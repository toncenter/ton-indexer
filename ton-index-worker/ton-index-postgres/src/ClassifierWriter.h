#pragma once

#include "ClassifyCore.h"
#include "PgConnectionActor.h"
#include "td/actor/coro.h"

#include <cstdint>
#include <map>
#include <memory>
#include <vector>

namespace mch {

using PgId = td::actor::ActorId<pg::PgConnectionActor>;
struct ClassifierWriterStats {
  std::uint64_t rows{0}, account_rows{0}, failed_traces{0}, rejected_traces{0};
};

// Render on the history CPU actor. The result owns all data needed for retries.
struct PreparedBlock;
using PreparedActions = std::map<std::uint32_t, std::shared_ptr<const PreparedBlock>>;
std::shared_ptr<const PreparedBlock> prepare_actions(std::uint32_t seqno, const BlockClassification& bc);

// Uses the caller's open history transaction. Only explicit tasks own a transaction.
td::actor::Task<td::Unit> write_actions(PgId db, std::uint64_t lease, const PreparedActions& blocks, bool replay);

struct TaskWrite {
  std::uint32_t mc_seqno;
  const BlockClassification *bc;
  bool whole_seqno;
  std::vector<std::int32_t> task_ids;
};

enum class TaskWriteResult { done, ineligible };

td::actor::Task<TaskWriteResult> classify_task_replace(PgId db, const TaskWrite &w, ClassifierWriterStats &st);

}  // namespace mch
