#pragma once

#include "PgConnectionActor.h"
#include "td/actor/coro.h"

// Also run this as the last statement of each live history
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
  td::actor::Task<td::Unit> wait_for_turn();
  td::actor::Task<td::Unit> acquire();
  void begin_batch(std::int32_t frontier, td::Promise<td::Unit> ready);
  void end_batch();

 private:
  void start_up() override;
  void alarm() override;
  td::actor::Task<td::Unit> refresh();
  std::string dsn_, worker_;
  td::actor::ActorOwn<pg::PgConnectionActor> db_;
  std::vector<td::Promise<td::Unit>> waiters_;
  std::int32_t resume_frontier_ = 0;
  std::size_t active_batches_ = 0;
  bool owned_ = false, refreshing_ = false, continuous_ = false;
};
