#include "FailoverWatchdog.h"
#include "PgConnectionActor.h"

#include <algorithm>
#include <cstdlib>

namespace {
using namespace td::actor;

[[noreturn]] void trip(const char* reason) {
  LOG(ERROR) << "Failover watchdog: " << reason << ". Restarting from durable progress";
  std::_Exit(FAILOVER_EXIT_CODE);
}

Task<pg::Reply> sample(const std::string& dsn, std::string sql) {
  auto db = create_actor<pg::PgConnectionActor>(ActorOptions().with_name("WatchdogDB").with_poll(), dsn);
  pg::Request request{.sql = std::move(sql), .timeout = 5};
  co_return co_await ask(db.get(), &pg::PgConnectionActor::execute, std::move(request));
}
}  // namespace

void FailoverWatchdog::start_up() {
  alarm_timestamp() = td::Timestamp::in(options_.check_interval);
}

void FailoverWatchdog::alarm() {
  check().start_immediate().detach();
}

Task<td::Unit> FailoverWatchdog::check() {
  const auto initial = baseline_->finalized_mc_seqno.load();
  if (initial != FailoverBaseline::kUnset) {
    auto [pending, promise] = StartedTask<std::int32_t>::make_bridge();
    getter_(std::move(promise));
    auto ack = co_await std::move(pending).wrap();
    if (ack.is_ok()) co_await verify(initial, ack.ok());
  }
  alarm_timestamp() = td::Timestamp::in(options_.check_interval);
  co_return td::Unit{};
}

Task<td::Unit> FailoverWatchdog::verify(std::int64_t initial, std::int32_t acknowledged) {
  auto history = co_await sample(history_, R"SQL(
    SELECT finalized_mc_seqno, EXISTS (
      SELECT FROM blocks WHERE workchain=-1 AND seqno=mc_block_seqno
      AND mc_block_seqno=p.finalized_mc_seqno::bigint+1)
    FROM _ton_indexer_progress p WHERE id=1
  )SQL").wrap();
  if (history.is_ok()) {
    auto* row = history.ok().result.get();
    if (!PQntuples(row)) trip("history progress disappeared");
    const auto current = std::stoll(PQgetvalue(row, 0, 0));
    if (current < initial || current < finalized_) trip("history progress regressed");
    finalized_ = current;
    if (acknowledged > current && *PQgetvalue(row, 0, 1) == 'f') {
      if (++missing_ >= options_.strikes) trip("acknowledged history block missing");
    } else {
      missing_ = 0;
    }
  } else {
    LOG(WARNING) << "History watchdog: " << history.error();
  }

  if (state_) {
    const auto committed = baseline_->state_watermark.load();
    auto state = co_await sample(*state_, "SELECT value, writer_epoch FROM _ton_state_watermark WHERE id=1").wrap();
    if (state.is_error()) {
      LOG(WARNING) << "State watchdog: " << state.error();
    } else {
      auto* row = state.ok().result.get();
      if (!PQntuples(row)) trip("state watermark disappeared");
      if (baseline_->epoch != PQgetvalue(row, 0, 1)) trip("state writer epoch changed");
      if (std::stoll(PQgetvalue(row, 0, 0)) < std::max<std::int64_t>(committed, acknowledged)) {
        trip("state watermark regressed");
      }
    }
  }
  co_return td::Unit{};
}
