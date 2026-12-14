#pragma once

#include "InsertManagerBase.h"
#include "PgConnectionActor.h"
#include "td/actor/coro.h"

// One CPU actor and one reusable poll actor per busy insert slot.
class ArchiveWriter final : public td::actor::Actor {
 public:
  ArchiveWriter(std::string conninfo, bool replay, bool gramstat)
      : conninfo_(std::move(conninfo)), replay_(replay), gramstat_(gramstat) {}

  void write(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done);

 private:
  td::actor::Task<td::Unit> run(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done);
  std::string conninfo_;
  bool replay_, gramstat_;
  td::actor::ActorOwn<pg::PgConnectionActor> connection_;
};
