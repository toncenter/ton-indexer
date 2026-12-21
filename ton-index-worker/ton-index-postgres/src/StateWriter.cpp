#include "StateWriter.h"
#include "StateDelta.h"
#ifdef TON_BENCH_LIVE_LATENCY
#include "LiveLatency.h"
#endif

#include <limits>

namespace {
using namespace td::actor;
using Db = ActorId<pg::PgConnectionActor>;
using Kind = pg::Request::Kind;

Task<td::Unit> apply(Db db, std::uint64_t tx, const PreparedCopyBatch& batch,
                     const state::Head& head, std::uint32_t last, bool initialize) {
  if (initialize) {
    co_await ask(db, &pg::PgConnectionActor::execute, pg::Request{.sql = state::init_session_sql(), .transaction = tx});
  }
  for (const auto& command : batch.commands) {
    pg::Request request{.kind = command.chunks ? Kind::Copy : Kind::Query,
                        .sql = command.sql, .chunks = command.chunks, .transaction = tx, .timeout = std::nullopt};
    co_await ask(db, &pg::PgConnectionActor::execute, std::move(request));
  }
  // Fence last, after all changes: a successor must be able to rotate
  // writer_epoch without waiting for the old writer's COPY to finish.
  pg::Request fence{.sql = "UPDATE _ton_state_watermark SET value=$3,updated_at=clock_timestamp() "
                           "WHERE id=1 AND value=$1 AND writer_epoch=$2 RETURNING value",
                    .params = {std::to_string(head.watermark), head.epoch, std::to_string(last)}, .transaction = tx};
  auto result = co_await ask(db, &pg::PgConnectionActor::execute, std::move(fence));
  if (PQntuples(result.result.get()) != 1) co_return td::Status::Error("State watermark or writer epoch changed");
  co_return td::Unit{};
}

Task<td::Unit> persist(Db db, const PreparedCopyBatch& batch, const state::Head& head, std::uint32_t last) {
  bool initialize = false;
  for (unsigned attempt = 0; ; ++attempt) {
    auto begin = co_await ask(db, &pg::PgConnectionActor::execute, pg::Request{.kind = Kind::Begin});
    const auto tx = begin.transaction;
    // The first transaction on a connection also rolls back its temporary tables on retry.
    initialize |= begin.new_connection;
    auto applied = co_await apply(db, tx, batch, head, last, initialize).wrap();
    if (applied.is_ok()) {
      // Never replay an ambiguous COMMIT under the old generation.
      co_await ask(db, &pg::PgConnectionActor::execute, pg::Request{.kind = Kind::Commit, .transaction = tx});
      co_return td::Unit{};
    }
    (co_await ask(db, &pg::PgConnectionActor::execute,
                  pg::Request{.kind = Kind::Rollback, .transaction = tx}).wrap()).ignore();
    auto code = pg::sqlstate(applied.error());
    if (attempt >= 3 || (code != "40001" && code != "40P01")) co_return applied.move_as_error();
    co_await coro_sleep(td::Timestamp::in(0.1 * (1 << attempt)));
  }
}
}  // namespace

void StateWriter::start_up() {
  if (head_.epoch.empty() || head_.watermark > INT32_MAX || !options_.buffer_blocks ||
      !options_.max_blocks || !options_.max_changes || !options_.parallelism || !options_.chunk_size) {
    cancel(td::Status::Error("Invalid state writer configuration"));
    return;
  }
  db_ = create_actor<pg::PgConnectionActor>(ActorOptions().with_name("StateDB").with_poll(), options_.dsn);
}

void StateWriter::push(std::uint32_t seqno, state::Block block, td::Promise<bool> accepted) {
  if (error_.is_error()) return accepted.set_error(error_.clone());
  if (!block || !seqno || seqno > INT32_MAX) {
    return accepted.set_error(td::Status::Error("Invalid state block"));
  }
  if (seqno <= selected_ || pending_.contains(seqno)) return accepted.set_value(true);
  if (seqno != selected_ + 1 && pending_.size() >= options_.buffer_blocks) return accepted.set_value(false);
  pending_.emplace(seqno, std::move(block));
  accepted.set_value(true);
  if (head_.watermark == selected_ && pending_.contains(selected_ + 1)) drain().start_immediate().detach();
}

void StateWriter::wait_for_space(std::uint32_t seqno, td::Promise<td::Unit> ready) {
  if (error_.is_error()) return ready.set_error(error_.clone());
  if (seqno <= selected_ + 1 || pending_.size() < options_.buffer_blocks) return ready.set_value(td::Unit{});
  wait_until_committed(head_.watermark + 1, std::move(ready));
}

void StateWriter::wait_until_committed(std::uint32_t seqno, td::Promise<td::Unit> done) {
  wait_for_history(seqno, 0, std::move(done));
}

void StateWriter::wait_for_history(std::uint32_t seqno, double timeout, td::Promise<td::Unit> done) {
  if (error_.is_error()) return done.set_error(error_.clone());
  if (seqno <= head_.watermark) return done.set_value(td::Unit{});
  const auto deadline = timeout > 0 ? td::Timestamp::in(timeout) : td::Timestamp::never();
  waiters_.emplace(seqno, Waiter{deadline, std::move(done)});
  alarm_timestamp().relax(deadline);
}

void StateWriter::alarm() {
  for (auto it = waiters_.begin(); it != waiters_.end();) {
    if (it->second.deadline && it->second.deadline.is_in_past()) {
      auto expired = waiters_.extract(it++);
      expired.mapped().done.set_error(td::Status::Error(WaitExpired, "Timeout waiting for state COMMIT"));
    } else {
      alarm_timestamp().relax(it->second.deadline);
      ++it;
    }
  }
}

void StateWriter::cancel(td::Status reason) {
  if (error_.is_error()) return;
  CHECK(reason.is_error());
  error_ = std::move(reason);
  db_.reset();
  pending_.clear();
  for (auto& [_, waiter] : waiters_) waiter.done.set_error(error_.clone());
  waiters_.clear();
}

void StateWriter::tear_down() {
  cancel(td::Status::Error("State writer stopped"));
}

state::Blocks StateWriter::select_range() {
  state::Blocks range;
  std::size_t changes = 0;
  while (!pending_.empty() && range.size() < options_.max_blocks) {
    auto it = pending_.begin();
    if (it->first != selected_ + 1) break;
    const auto size = it->second->account_states_.size() + it->second->events_.size();
    // A single large MC cannot be split across commits.
    if (!range.empty() && changes + size > options_.max_changes) break;
    changes += size;
    selected_ = it->first;
    range.insert(pending_.extract(it));
  }
  return range;
}

Task<td::Unit> StateWriter::drain() {
  while (error_.is_ok() && pending_.contains(selected_ + 1)) {
    auto range = select_range();
#ifdef TON_BENCH_LIVE_LATENCY
    CHECK(range.size() == 1);
    live_latency::mark(selected_, "state_prepare");
#endif
    auto batch = co_await spawn_actor("PrepareState", state::prepare_delta(std::move(range), options_)).wrap();
    if (error_.is_error()) break;
    if (batch.is_error()) {
      cancel(batch.move_as_error());
      break;
    }
#ifdef TON_BENCH_LIVE_LATENCY
    live_latency::mark(selected_, "state_write");
#endif
    auto result = co_await persist(db_.get(), batch.ok(), head_, selected_).wrap();
    if (error_.is_error()) break;
    if (result.is_error()) {
      cancel(result.move_as_error());
      break;
    }
    head_.watermark = selected_;
#ifdef TON_BENCH_LIVE_LATENCY
    live_latency::mark(selected_, "state_commit");
#endif
    if (baseline_) baseline_->state_watermark.store(selected_);
    while (!waiters_.empty() && waiters_.begin()->first <= head_.watermark) {
      auto waiter = waiters_.extract(waiters_.begin());
      waiter.mapped().done.set_value(td::Unit{});
    }
  }
  co_return td::Unit{};
}
