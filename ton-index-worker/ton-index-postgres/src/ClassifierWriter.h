#pragma once

#include "ActionCopy.h"
#include "PgConnectionActor.h"
#include "td/actor/coro.h"

#include <cstdint>
#include <map>
#include <memory>
#include <vector>

namespace mch {

using PgId = td::actor::ActorId<pg::PgConnectionActor>;
inline constexpr std::int64_t kClassifyLockBase = 0x4d43480000000000;

// Render on the history CPU actor. The result owns all data needed for retries.
struct PreparedBlock;
using PreparedActions = std::map<std::uint32_t, std::shared_ptr<const PreparedBlock>>;
std::shared_ptr<const PreparedBlock> prepare_actions(std::uint32_t seqno, const BlockClassification& bc, ActionOids oids);

// Uses the caller's open history transaction.
td::actor::Task<td::Unit> write_actions(PgId db, std::uint64_t lease, const PreparedActions& blocks, bool force);

}  // namespace mch
