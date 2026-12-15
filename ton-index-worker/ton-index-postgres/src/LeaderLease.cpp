#include "LeaderLease.h"

#include <cstdlib>

void LeaderLease::acquire(td::Promise<td::Unit> ready) {
  CHECK(db_.empty());
  db_ = td::actor::create_actor<pg::PgConnectionActor>(
      td::actor::ActorOptions().with_name("HeartbeatDB").with_poll(), dsn_);
  ready_ = std::move(ready);
  alarm();
}

void LeaderLease::alarm() {
  refresh().start_immediate().detach();
}

td::actor::Task<td::Unit> LeaderLease::refresh() {
  // A standby starts its scheduler only after acquiring the lease and
  // reconciling committed history. Never reuse an old scheduler on takeover.
  static constexpr auto acquire_sql = R"SQL(
    UPDATE _ton_indexer_leader
    SET leader_worker_id = $1, last_heartbeat = clock_timestamp(), started_at = clock_timestamp()
    WHERE id = 1 AND (last_heartbeat < clock_timestamp() - interval '20 seconds' OR leader_worker_id = $1)
    RETURNING 1
  )SQL";
  const bool acquiring = static_cast<bool>(ready_);
  pg::Request query{.sql = acquiring ? acquire_sql : kCheckLeader};
  query.params.emplace_back(worker_);
  query.timeout = 5;
  auto result = co_await td::actor::ask(db_.get(), &pg::PgConnectionActor::execute, std::move(query)).wrap();
  if (result.is_error()) {
    LOG(WARNING) << "Postgres heartbeat failed: " << result.error();
    if (result.error().code() == pg::SqlError) std::_Exit(2);
  } else if (PQntuples(result.ok().result.get())) {
    if (acquiring) {
      LOG(INFO) << "Acquired Postgres leadership: " << worker_;
      auto ready = std::move(ready_);
      ready.set_value(td::Unit{});
    }
  } else if (!acquiring) {
    LOG(ERROR) << "Lost Postgres leadership: " << worker_;
    std::_Exit(2);
  }
  alarm_timestamp() = td::Timestamp::in(ready_ || result.is_error() ? 1.0 : 5.0);
  co_return td::Unit{};
}
