#pragma once

#include "InsertManagerBase.h"
#include "PgConnectionActor.h"
#include "ProgressTracker.h"
#include "Storage.h"
#include "td/actor/coro.h"

#include <functional>

struct LiveHistory {
  td::actor::ActorId<ProgressTracker> progress;
  std::string leader;
  std::function<td::actor::Task<td::Unit>(std::uint32_t)> wait_for_state;
};

// One CPU actor and one reusable poll actor per busy insert slot.
class HistoryWriter final : public td::actor::Actor {
 public:
  HistoryWriter(std::string conninfo, bool replay, bool gramstat, bool classifier,
                storage::Bodies bodies = storage::Bodies::ByHash, std::optional<LiveHistory> live = {})
      : conninfo_(std::move(conninfo)), replay_(replay), gramstat_(gramstat), classifier_(classifier),
        bodies_(bodies), live_(std::move(live)) {}

  void write(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done);

 private:
  td::actor::Task<td::Unit> run(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done);
  std::string conninfo_;
  bool replay_, gramstat_, classifier_;
  storage::Bodies bodies_;
  std::optional<LiveHistory> live_;
  td::actor::ActorOwn<pg::PgConnectionActor> connection_;
};
