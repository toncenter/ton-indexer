#pragma once

#include "PartitionMaintenance.h"
#include "PgConnectionActor.h"
#include "td/actor/coro.h"

// The progress row is only updated after history commits. No batch holds
// its lock. With MCH enabled the same frontier covers actions.
class ProgressTracker final : public td::actor::Actor {
 public:
  explicit ProgressTracker(std::string dsn, td::actor::ActorOwn<PartitionMaintenance> maintenance = {})
      : dsn_(std::move(dsn)), maintenance_(std::move(maintenance)) {}
  void notify();
  void catch_up(td::Promise<std::int32_t> done);

 private:
  void start_up() override;
  void alarm() override;
  td::actor::Task<std::int32_t> advance();
  td::actor::Task<td::Unit> drain();

  std::string dsn_;
  td::actor::ActorOwn<pg::PgConnectionActor> db_;
  td::actor::ActorOwn<PartitionMaintenance> maintenance_;
  std::int32_t last_notified_ = -1;
  bool running_ = false;
  bool dirty_ = false;
  std::vector<td::Promise<std::int32_t>> waiters_;
};
