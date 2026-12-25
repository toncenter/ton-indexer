#pragma once

#include "ActionCopy.h"
#include "InsertManagerBase.h"
#include "PgConnectionActor.h"
#include "ProgressTracker.h"
#include "Storage.h"
#include "td/actor/coro.h"

#include <functional>
#include <map>

// Read once at startup. An existing block can need metrics, never a
// second history or action write. Forced archives don't use this list.
struct ExistingBlock {
  std::string root_hash;
  bool needs_gramstat;
};
using ExistingBlocks = std::map<std::uint32_t, ExistingBlock>;

struct LiveHistory {
  td::actor::ActorId<ProgressTracker> progress;
  std::string leader;
  std::function<td::actor::Task<td::Unit>(std::uint32_t)> wait_for_state;
};

// One CPU actor and one reusable poll actor per busy insert slot.
class HistoryWriter final : public td::actor::Actor {
 public:
  HistoryWriter(std::string conninfo, bool force, bool gramstat, bool classifier,
                storage::Bodies bodies = storage::Bodies::ByHash, std::optional<LiveHistory> live = {},
                std::shared_ptr<const ExistingBlocks> existing = {})
      : conninfo_(std::move(conninfo)), force_(force), gramstat_(gramstat), classifier_(classifier),
        bodies_(bodies), live_(std::move(live)), existing_(std::move(existing)) {}

  void write(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done);

 private:
  td::actor::Task<td::Unit> run(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done);
  std::string conninfo_;
  bool force_, gramstat_, classifier_;
  std::optional<mch::ActionOids> action_oids_;
  storage::Bodies bodies_;
  std::optional<LiveHistory> live_;
  std::shared_ptr<const ExistingBlocks> existing_;
  td::actor::ActorOwn<pg::PgConnectionActor> connection_;
};
