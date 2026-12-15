#pragma once

#include "PgConnectionActor.h"
#include "td/actor/coro.h"

// The progress row is only updated after history commits. No batch holds
// its lock and no classification marker can advance or stall the frontier.
class ProgressTracker final : public td::actor::Actor {
 public:
  explicit ProgressTracker(std::string dsn) : dsn_(std::move(dsn)) {}
  void notify();
  void catch_up(td::Promise<std::int32_t> done);

 private:
  void start_up() override;
  void alarm() override;
  td::actor::Task<std::int32_t> advance();
  td::actor::Task<td::Unit> drain();

  std::string dsn_;
  td::actor::ActorOwn<pg::PgConnectionActor> db_;
  bool running_ = false;
  bool dirty_ = false;
  std::vector<td::Promise<std::int32_t>> waiters_;
};
