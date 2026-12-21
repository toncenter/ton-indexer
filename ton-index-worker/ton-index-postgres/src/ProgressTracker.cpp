#include "ProgressTracker.h"
#ifdef TON_BENCH_LIVE_LATENCY
#include "LiveLatency.h"
#endif

#include <algorithm>
#include <charconv>
#include <limits>

namespace {
using namespace td::actor;
constexpr std::int32_t kWindow = 1000;

// Constrain the partition key as well as seqno. Beyond the first hole
// row_number() never catches up, even if later commits are already visible.
constexpr auto kAdvance = R"SQL(
  WITH present AS (
    SELECT DISTINCT seqno FROM blocks
    WHERE workchain = -1 AND mc_block_seqno = seqno
      AND mc_block_seqno > $1::integer AND mc_block_seqno <= $2::integer
      AND seqno > $1 AND seqno <= $2
  ), numbered AS (
    SELECT seqno, row_number() OVER (ORDER BY seqno) AS n FROM present
  ), frontier AS (
    SELECT max(seqno) AS last FROM numbered WHERE seqno = $1 + n
  ), advanced AS (
    UPDATE _ton_indexer_progress p SET finalized_mc_seqno = f.last, updated_at = clock_timestamp()
    FROM frontier f WHERE p.id = 1 AND p.finalized_mc_seqno = $1 AND f.last > $1
    RETURNING p.finalized_mc_seqno
  )
  SELECT CASE WHEN last IS NULL THEN $1 ELSE (SELECT finalized_mc_seqno FROM advanced) END FROM frontier
)SQL";

td::Result<std::int32_t> value(const pg::Reply& r) {
  auto* row = r.result.get();
  if (PQntuples(row) != 1 || PQgetisnull(row, 0, 0)) {
    return td::Status::Error(pg::InvalidRequest, "Missing _ton_indexer_progress row");
  }
  const auto* start = PQgetvalue(row, 0, 0);
  const auto* end = start + PQgetlength(row, 0, 0);
  std::int32_t seqno;
  auto result = std::from_chars(start, end, seqno);
  if (result.ec != std::errc{} || result.ptr != end || seqno < 0) {
    return td::Status::Error(pg::InvalidRequest, "Invalid finalized_mc_seqno");
  }
  return seqno;
}
}  // namespace

void ProgressTracker::start_up() {
  db_ = create_actor<pg::PgConnectionActor>(ActorOptions().with_name("ProgressDB").with_poll(), dsn_);
}

void ProgressTracker::catch_up(td::Promise<std::int32_t> done) {
  waiters_.push_back(std::move(done));
  notify();
}

void ProgressTracker::notify() {
  dirty_ = true;
  if (running_) return;
  alarm_timestamp() = td::Timestamp::never();
  running_ = true;
  drain().start_immediate().detach();
}

void ProgressTracker::alarm() {
  notify();
}

td::actor::Task<std::int32_t> ProgressTracker::advance() {
  for (;;) {
    auto row = co_await ask(db_.get(), &pg::PgConnectionActor::execute,
        pg::Request{.sql = "SELECT finalized_mc_seqno FROM _ton_indexer_progress WHERE id = 1"});
    auto current = value(row);
    if (current.is_error()) co_return current.move_as_error();
    const auto first = current.ok();
    const auto last = first + std::min(kWindow, std::numeric_limits<std::int32_t>::max() - first);
    pg::Request query{.sql = kAdvance};
    query.params = {std::to_string(first), std::to_string(last)};
    auto update = co_await ask(db_.get(), &pg::PgConnectionActor::execute, std::move(query));
    // Another writer won the compare-and-swap. Always reread durable F.
    if (PQgetisnull(update.result.get(), 0, 0)) continue;
    auto next = value(update);
    if (next.is_error()) co_return next.move_as_error();
#ifdef TON_BENCH_LIVE_LATENCY
    if (next.ok() > first) {
      CHECK(next.ok() == first + 1 && next.ok() <= live_latency::last);
      live_latency::mark(next.ok(), "finalized");
      if (next.ok() == live_latency::last) {
        live_latency::release = {};
        live_latency::finished = true;
      } else {
        live_latency::release(next.ok() + 1);
      }
    }
#endif
    if (next.ok() < last || first == last) co_return next.ok();
  }
}

td::actor::Task<td::Unit> ProgressTracker::drain() {
  do {
    dirty_ = false;
    auto result = co_await advance().wrap();
    if (result.is_error()) {
      const auto code = result.error().code();
      const auto state = pg::sqlstate(result.error());
      if (code == pg::InvalidRequest || (code == pg::SqlError && state != "40001" &&
          state != "40P01" && state != "55P03" && state != "57014")) {
        LOG(FATAL) << "Cannot advance history: " << result.error();
      }
      LOG(WARNING) << "Retrying history progress: " << result.error();
      // A lost reply may have committed the UPDATE. Retry even when idle.
      alarm_timestamp() = td::Timestamp::in(1);
      break;
    }
    if (!maintenance_.empty() && result.ok() > last_notified_) {
      last_notified_ = result.ok();
      send_closure(maintenance_.get(), &PartitionMaintenance::notify);
    }
    if (!dirty_) {
      for (auto& waiter : waiters_) waiter.set_value(std::int32_t{result.ok()});
      waiters_.clear();
    }
  } while (dirty_);
  running_ = false;
  co_return td::Unit{};
}
