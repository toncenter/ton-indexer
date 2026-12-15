#pragma once

#include "PgConnectionActor.h"
#include "td/actor/coro.h"

// Also run this as the last statement of each live history and MCH
// transaction. The row lock fences takeover through COMMIT.
inline constexpr auto kCheckLeader = R"SQL(
  UPDATE _ton_indexer_leader SET last_heartbeat = clock_timestamp()
  WHERE id = 1 AND leader_worker_id = $1
    AND last_heartbeat >= clock_timestamp() - interval '20 seconds'
  RETURNING 1
)SQL";

class LeaderLease final : public td::actor::Actor {
 public:
  LeaderLease(std::string dsn, std::string worker)
      : dsn_(std::move(dsn)), worker_(std::move(worker)) {}
  void acquire(td::Promise<td::Unit> ready);

 private:
  void alarm() override;
  td::actor::Task<td::Unit> refresh();
  std::string dsn_, worker_;
  td::actor::ActorOwn<pg::PgConnectionActor> db_;
  td::Promise<td::Unit> ready_;
};
