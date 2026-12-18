#include "LeaderLease.h"

#include <cstdlib>

namespace {
using namespace td::actor;

// The scheduler was prepared from this frontier. A raw COMMIT can be durable
// before ProgressTracker publishes it, so check the next MC block as well.
constexpr auto kAcquire = R"SQL(
  WITH frontier AS (
    SELECT id FROM _ton_indexer_progress WHERE id = 1 AND finalized_mc_seqno = $2::integer
      AND NOT EXISTS (SELECT FROM blocks WHERE workchain = -1 AND seqno = mc_block_seqno
                      AND mc_block_seqno = $2::bigint + 1)
  ), acquired AS (
    UPDATE _ton_indexer_leader SET leader_worker_id = $1,
      started_at = CASE WHEN leader_worker_id = $1 THEN started_at ELSE clock_timestamp() END,
      last_heartbeat = clock_timestamp()
    WHERE id IN (SELECT id FROM frontier)
      AND (leader_worker_id = $1 OR last_heartbeat < clock_timestamp() - interval '20 seconds')
    RETURNING id
  )
  SELECT EXISTS (SELECT FROM acquired) FROM frontier
)SQL";

// The process has a unique worker id. It can resume after an idle interval
// only if no successor has owned the row in the meantime.
constexpr auto kResume = R"SQL(
  UPDATE _ton_indexer_leader SET last_heartbeat = clock_timestamp()
  WHERE id = 1 AND leader_worker_id = $1 RETURNING 1
)SQL";
}  // namespace

void LeaderLease::start_up() {
  db_ = create_actor<pg::PgConnectionActor>(ActorOptions().with_name("HeartbeatDB").with_poll(), dsn_);
}

Task<td::Unit> LeaderLease::wait_for_turn() {
  // Do not allocate a standby's parser/writer batches while another worker
  // is active. A quiet chain may wake several readers, but it elects none.
  for (;;) {
    pg::Request probe{.sql = "SELECT 1 FROM _ton_indexer_leader WHERE id = 1 AND "
                             "last_heartbeat < clock_timestamp() - interval '20 seconds'", .timeout = 5};
    auto row = co_await ask(db_.get(), &pg::PgConnectionActor::execute, std::move(probe)).wrap();
    if (row.is_ok() && PQntuples(row.ok().result.get())) co_return td::Unit{};
    if (row.is_error()) {
      LOG(WARNING) << "Checking Postgres leadership: " << row.error();
      if (row.error().code() == pg::SqlError) std::_Exit(2);
    }
    co_await coro_sleep(td::Timestamp::in(1));
  }
}

Task<td::Unit> LeaderLease::acquire() {
  for (;;) {
    pg::Request query{.sql = R"SQL(
      UPDATE _ton_indexer_leader SET leader_worker_id=$1, started_at=clock_timestamp(),
        last_heartbeat=clock_timestamp()
      WHERE id=1 AND last_heartbeat < clock_timestamp() - interval '20 seconds' RETURNING id
    )SQL", .timeout = 5};
    query.params.emplace_back(worker_);
    auto result = co_await ask(db_.get(), &pg::PgConnectionActor::execute, std::move(query));
    if (PQntuples(result.result.get())) break;
    co_await coro_sleep(td::Timestamp::in(1));
  }
  owned_ = continuous_ = true;
  LOG(INFO) << "Acquired Postgres leadership: " << worker_;
  alarm_timestamp() = td::Timestamp::in(5);
  co_return td::Unit{};
}

void LeaderLease::begin_batch(std::int32_t frontier, td::Promise<td::Unit> ready) {
  if (active_batches_) {
    ++active_batches_;
    ready.set_value(td::Unit{});
    return;
  }
  resume_frontier_ = frontier;
  waiters_.push_back(std::move(ready));
  if (waiters_.size() == 1 && !refreshing_) alarm();
}

void LeaderLease::end_batch() {
  CHECK(active_batches_ > 0);
  if (--active_batches_ == 0) alarm_timestamp() = td::Timestamp::never();
}

void LeaderLease::alarm() {
  if (refreshing_ || (!continuous_ && !active_batches_ && waiters_.empty())) return;
  refreshing_ = true;
  refresh().start_immediate().detach();
}

Task<td::Unit> LeaderLease::refresh() {
  const auto* sql = !owned_ ? kAcquire : (continuous_ || active_batches_) ? kCheckLeader : kResume;
  pg::Request query{.sql = sql, .timeout = 5};
  query.params.emplace_back(worker_);
  if (!owned_) query.params.emplace_back(std::to_string(resume_frontier_));
  auto result = co_await ask(db_.get(), &pg::PgConnectionActor::execute, std::move(query)).wrap();
  refreshing_ = false;
  if (result.is_error()) {
    LOG(WARNING) << "Postgres heartbeat failed: " << result.error();
    if (continuous_ || result.error().code() == pg::SqlError) std::_Exit(2);
  } else if (!PQntuples(result.ok().result.get())) {
    // The supervisor starts a fresh scheduler at the new durable frontier.
    LOG(ERROR) << "Postgres leader or resume frontier changed; restarting worker " << worker_;
    std::_Exit(2);
  } else if (!owned_ && PQgetvalue(result.ok().result.get(), 0, 0)[0] == 'f') {
    // A concurrent candidate won. Once it advances F, discard these batches
    // and wait with a fresh scheduler instead of retaining them indefinitely.
    alarm_timestamp() = td::Timestamp::in(1);
    co_return td::Unit{};
  } else {
    if (!owned_) LOG(INFO) << "Acquired Postgres leadership: " << worker_;
    owned_ = true;
    active_batches_ += waiters_.size();
    for (auto& waiter : waiters_) waiter.set_value(td::Unit{});
    waiters_.clear();
  }
  if (continuous_ || active_batches_ || !waiters_.empty()) {
    alarm_timestamp() = td::Timestamp::in(result.is_error() ? 1 : 5);
  }
  co_return td::Unit{};
}
