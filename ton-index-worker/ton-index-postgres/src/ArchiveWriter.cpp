#include "ArchiveWriter.h"
#include "HistoryRows.h"
#include "ClassifierWriter.h"

#include <map>
#include <stdexcept>

namespace {
using namespace td::actor;
using Id = ActorId<pg::PgConnectionActor>;
using Kind = pg::Request::Kind;

Task<pg::Reply> send(Id db, pg::Request request) {
  co_return co_await ask(db, &pg::PgConnectionActor::execute, std::move(request));
}

Task<td::Unit> write_history(Id db, std::uint64_t tx, const PreparedCopyBatch& batch,
                             const std::optional<pg::Request>& pending) {
  for (const auto& cmd : batch.commands) {
    co_await send(db, {.kind = cmd.chunks ? Kind::Copy : Kind::Query,
                       .sql = cmd.sql, .chunks = cmd.chunks, .transaction = tx});
  }
  if (pending) {
    auto request = *pending;
    request.transaction = tx;
    co_await send(db, std::move(request));
  }
  co_return td::Unit{};
}

Task<td::Unit> write_transaction(Id db, const PreparedCopyBatch& batch,
                                 const std::optional<pg::Request>& pending) {
  const auto tx = (co_await send(db, {.kind = Kind::Begin})).transaction;
  auto result = co_await write_history(db, tx, batch, pending).wrap();
  if (result.is_error()) {
    // COMMIT has not been sent. Roll back even for 40003. If the connection
    // was lost, the lease is already invalid and the original error wins.
    (co_await send(db, {.kind = Kind::Rollback, .transaction = tx}).wrap()).ignore();
    co_return result.move_as_error();
  }
  co_await send(db, {.kind = Kind::Commit, .transaction = tx});
  co_return td::Unit{};
}

// The archive has no progress row. In a fresh, non-overlapping range every
// masterchain block is a receipt for the entire transaction containing it.
// A batch can be sparse after a restart, so check the exact set and roots.
using Roots = std::map<std::string, std::string>;
Roots masterchain_roots(const std::vector<InsertTaskStruct>& tasks) {
  Roots roots;
  for (const auto& task : tasks) {
    for (const auto& block : task.parsed_block_->blocks_) {
      if (block.workchain != -1) continue;
      if (block.seqno != task.mc_seqno_ || block.mc_block_seqno != block.seqno ||
          !roots.emplace(std::to_string(block.seqno), block.root_hash).second) {
        throw std::runtime_error("Invalid masterchain block in archive batch");
      }
    }
  }
  if (roots.size() != tasks.size()) throw std::runtime_error("Missing masterchain block in archive batch");
  return roots;
}

Task<bool> committed(Id db, Roots expected, bool replay) {
  std::string seqnos = "{";
  for (const auto& [seqno, _] : expected) {
    if (seqnos.size() > 1) seqnos += ',';
    seqnos += seqno;
  }
  seqnos += '}';
  pg::Request query{.sql = "SELECT seqno, root_hash::text FROM blocks WHERE workchain=-1 "
                           "AND mc_block_seqno = ANY($1::int[]) AND seqno=mc_block_seqno"};
  query.params.emplace_back(std::move(seqnos));
  auto reply = co_await send(db, std::move(query));
  auto* result = reply.result.get();
  if (PQntuples(result) == 0) co_return false;
  for (int i = 0; i < PQntuples(result); ++i) {
    auto it = expected.find(PQgetvalue(result, i, 0));
    if (it == expected.end() || it->second != PQgetvalue(result, i, 1)) {
      co_return td::Status::Error("Conflicting masterchain block after uncertain archive COMMIT");
    }
    expected.erase(it);
  }
  // A forced replay or Gramstat backfill can start with any subset
  // present. Check the roots, then repeat the idempotent staged upserts.
  if (replay) co_return false;
  if (!expected.empty()) co_return td::Status::Error("Partial archive batch after uncertain COMMIT");
  co_return true;
}

Task<td::Unit> persist(Id db, const PreparedCopyBatch& batch,
                       const Roots& roots, bool replay, const std::optional<pg::Request>& pending) {
  bool uncertain = false;
  for (int attempt = 0; ; ++attempt) {
    auto result = co_await write_transaction(db, batch, pending).wrap();
    if (result.is_ok()) co_return td::Unit{};
    auto error = result.move_as_error();
    uncertain |= error.code() == pg::CommitUnknown;
    LOG(WARNING) << "Cold batch with " << roots.size() << " MC blocks: " << error;
    if (uncertain && (co_await committed(db, roots, replay))) {
      LOG(INFO) << "Confirmed archive COMMIT for " << roots.size() << " masterchain blocks";
      co_return td::Unit{};
    }
    if (attempt >= 3 || error.code() == pg::InvalidRequest) {
      co_return std::move(error);
    }
    co_await coro_sleep(td::Timestamp::in(0.25 * (1 << attempt)));
  }
}
}  // namespace

void ArchiveWriter::write(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done) {
  run(std::move(tasks), std::move(done)).start_immediate().detach();
}

td::actor::Task<td::Unit> ArchiveWriter::run(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done) {
  PreparedCopyBatch batch;
  Roots roots;
  std::vector<mch::LiveBlockWrite> classified;
  std::optional<pg::Request> pending;
  try {
    roots = masterchain_roots(tasks);
    batch = prepare_cold_history(tasks, replay_, gramstat_);
    std::vector<std::uint32_t> seqnos;
    for (auto& task : tasks) {
      // An empty classification is a completed block with no actions.
      if (auto& bc = task.parsed_block_->classification_) {
        classified.push_back({task.mc_seqno_, bc});
        seqnos.push_back(task.mc_seqno_);
      }
      task.parsed_block_.reset();
    }
    if (!seqnos.empty()) pending = mch::pending_blocks_request(seqnos);
  } catch (const std::exception& e) {
    LOG(FATAL) << "Cannot prepare cold history starting at " << tasks.front().mc_seqno_ << ": " << e.what();
  }
  if (connection_.empty()) {
    connection_ = td::actor::create_actor<pg::PgConnectionActor>(
        td::actor::ActorOptions().with_name("ColdPostgres").with_poll(), conninfo_);
  }
  auto result = co_await persist(connection_.get(), batch, roots, replay_, pending).wrap();
  if (result.is_error()) {
    LOG(FATAL) << "Cannot commit cold history starting at " << tasks.front().mc_seqno_ << ": " << result.error();
  }
  // History is durable. Only retry the result transaction from this point.
  batch.commands.clear();
  if (!classified.empty()) {
    auto written = co_await mch::classify_live_batch(connection_.get(), classified).wrap();
    if (written.is_error()) {
      LOG(FATAL) << "History committed, classification needs recovery: " << written.error();
    }
  }
  for (auto& task : tasks) task.promise_.set_result(InsertManagerInterface::InsertResult{});
  done.set_result(td::Unit{});
  co_return td::Unit{};
}
