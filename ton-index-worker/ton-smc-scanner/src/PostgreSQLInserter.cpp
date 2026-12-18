#include "PostgreSQLInserter.h"

#include <algorithm>

namespace {
using namespace td::actor;
using Db = ActorId<pg::PgConnectionActor>;
using Kind = pg::Request::Kind;

Task<td::Unit> write_batch(Db db, const PreparedCopyBatch& batch) {
  auto begin = co_await ask(db, &pg::PgConnectionActor::execute, pg::Request{.kind = Kind::Begin});
  auto tx = begin.transaction;
  for (const auto& cmd : batch.commands) {
    pg::Request request{.kind = cmd.chunks ? Kind::Copy : Kind::Query,
                        .sql = cmd.sql, .chunks = cmd.chunks, .transaction = tx};
    auto result = co_await ask(db, &pg::PgConnectionActor::execute, std::move(request)).wrap();
    if (result.is_error()) {
      (co_await ask(db, &pg::PgConnectionActor::execute,
                    pg::Request{.kind = Kind::Rollback, .transaction = tx}).wrap()).ignore();
      co_return result.move_as_error();
    }
  }
  co_await ask(db, &pg::PgConnectionActor::execute, pg::Request{.kind = Kind::Commit, .transaction = tx});
  co_return td::Unit{};
}

bool retriable(const td::Status& error) {
  // A snapshot batch replaces the same keys at the same height on retry.
  if (error.code() == pg::ConnectionLost || error.code() == pg::Timeout ||
      error.code() == pg::CommitUnknown || error.code() == pg::OutcomeUnknown) return true;
  const auto code = pg::sqlstate(error);
  return code == "40001" || code == "40P01";
}
}  // namespace

Task<td::Unit> PostgreSQLInserter::insert(std::vector<InsertData> data) {
  PreparedCopyBatch batch;
  try {
    batch = state::prepare_rows(data, config_.source_mc_seqno, config_.max_data_depth);
    data.clear();
  } catch (const std::exception& e) {
    co_return td::Status::Error("Cannot prepare scanner rows: " + std::string(e.what()));
  }
  if (batch.commands.empty()) co_return td::Unit{};
  if (connection_.empty()) {
    connection_ = create_actor<pg::PgConnectionActor>(ActorOptions().with_name("ScannerDB").with_poll(),
                                                     config_.postgres_connection_string);
  }
  auto delay = config_.insert_retry_initial_delay;
  for (std::uint32_t attempt = 0; ; ++attempt) {
    auto result = co_await write_batch(connection_.get(), batch).wrap();
    if (result.is_ok()) co_return td::Unit{};
    if (attempt >= config_.max_insert_retries || !retriable(result.error())) co_return result.move_as_error();
    LOG(WARNING) << "Retrying scanner batch in " << delay.count() << " ms: " << result.error();
    co_await coro_sleep(td::Timestamp::in(delay.count() / 1000.0));
    delay = std::min(config_.insert_retry_max_delay, delay * 2);
  }
}

void PostgreSQLInsertManager::insert_data(std::vector<InsertData> data, td::Promise<td::Unit> promise) {
  dispatch(std::move(data), std::move(promise)).start_immediate().detach();
}

Task<td::Unit> PostgreSQLInsertManager::dispatch(std::vector<InsertData> data, td::Promise<td::Unit> promise) {
  if (idle_.empty()) idle_.push_back(create_actor<PostgreSQLInserter>("ScannerInserter", config_));
  auto writer = std::move(idle_.back());
  idle_.pop_back();
  auto result = co_await ask(writer.get(), &PostgreSQLInserter::insert, std::move(data)).wrap();
  idle_.push_back(std::move(writer));
  promise.set_result(std::move(result));
  co_return td::Unit{};
}
