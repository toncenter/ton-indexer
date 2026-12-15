#include "HistoryWriter.h"
#include "HistoryRows.h"
#include "ClassifierWriter.h"
#include "LeaderLease.h"

#include <map>
#include <stdexcept>

namespace {
using namespace td::actor;
using Id = ActorId<pg::PgConnectionActor>;
using Kind = pg::Request::Kind;

Task<pg::Reply> send(Id db, pg::Request request) {
  co_return co_await ask(db, &pg::PgConnectionActor::execute, std::move(request));
}

struct HistoryTransaction {
  const PreparedCopyBatch& batch;
  const std::optional<pg::Request>& pending;
  const std::optional<LiveHistory>& live;
  std::uint32_t last;
};

Task<td::Unit> write_history(Id db, std::uint64_t tx, const HistoryTransaction& work) {
  const auto& [batch, pending, live, last] = work;
  for (const auto& cmd : batch.commands) {
    co_await send(db, {.kind = cmd.chunks ? Kind::Copy : Kind::Query,
                       .sql = cmd.sql, .chunks = cmd.chunks, .transaction = tx});
  }
  if (pending) {
    auto request = *pending;
    request.transaction = tx;
    co_await send(db, std::move(request));
  }
  if (live) {
    // Do not hold the shared leader row while waiting for state.
    if (live->wait_for_state) co_await live->wait_for_state(last);
    pg::Request check{.sql = kCheckLeader, .transaction = tx};
    check.params.emplace_back(live->leader);
    auto lease = co_await send(db, std::move(check));
    if (!PQntuples(lease.result.get())) {
      co_return td::Status::Error(pg::InvalidRequest, "Lost leadership before history COMMIT");
    }
  }
  co_return td::Unit{};
}

Task<td::Unit> write_transaction(Id db, const HistoryTransaction& work) {
  const auto tx = (co_await send(db, {.kind = Kind::Begin})).transaction;
  auto result = co_await write_history(db, tx, work).wrap();
  if (result.is_error()) {
    // COMMIT has not been sent. Roll back even for 40003. If the connection
    // was lost, the lease is already invalid and the original error wins.
    (co_await send(db, {.kind = Kind::Rollback, .transaction = tx}).wrap()).ignore();
    co_return result.move_as_error();
  }
  co_await send(db, {.kind = Kind::Commit, .transaction = tx});
  co_return td::Unit{};
}

// Progress can lag durable history. In a fresh non-overlapping range each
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
        throw std::runtime_error("Invalid masterchain block in history batch");
      }
    }
  }
  if (roots.size() != tasks.size()) throw std::runtime_error("Missing masterchain block in history batch");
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
      co_return td::Status::Error("Conflicting masterchain block after uncertain history COMMIT");
    }
    expected.erase(it);
  }
  // Live resume, forced replay and Gramstat backfill can start with a
  // subset already present. Check roots, then repeat staged upserts.
  if (replay) co_return false;
  if (!expected.empty()) co_return td::Status::Error("Partial history batch after uncertain COMMIT");
  co_return true;
}

Task<td::Unit> persist(Id db, const HistoryTransaction& work, const Roots& roots, bool replay) {
  bool uncertain = false;
  for (int attempt = 0; ; ++attempt) {
    auto result = co_await write_transaction(db, work).wrap();
    if (result.is_ok()) co_return td::Unit{};
    auto error = result.move_as_error();
    uncertain |= error.code() == pg::CommitUnknown;
    LOG(WARNING) << "History batch with " << roots.size() << " MC blocks: " << error;
    if (uncertain && (co_await committed(db, roots, replay))) {
      LOG(INFO) << "Confirmed history COMMIT for " << roots.size() << " masterchain blocks";
      co_return td::Unit{};
    }
    if (attempt >= 3 || error.code() == pg::InvalidRequest) {
      co_return std::move(error);
    }
    co_await coro_sleep(td::Timestamp::in(0.25 * (1 << attempt)));
  }
}
}  // namespace

void HistoryWriter::write(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done) {
  run(std::move(tasks), std::move(done)).start_immediate().detach();
}

td::actor::Task<td::Unit> HistoryWriter::run(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done) {
  PreparedCopyBatch batch;
  Roots roots;
  std::vector<mch::LiveBlockWrite> classified;
  std::optional<pg::Request> pending;
  try {
    roots = masterchain_roots(tasks);
    batch = prepare_history(tasks, replay_, gramstat_, bodies_);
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
    LOG(FATAL) << "Cannot prepare history starting at " << tasks.front().mc_seqno_ << ": " << e.what();
  }
  if (connection_.empty()) {
    connection_ = td::actor::create_actor<pg::PgConnectionActor>(
        td::actor::ActorOptions().with_name("HistoryDB").with_poll(), conninfo_);
  }
  std::uint32_t last = 0;
  for (const auto& task : tasks) last = std::max(last, task.mc_seqno_);
  HistoryTransaction work{batch, pending, live_, last};
  auto result = co_await persist(connection_.get(), work, roots, replay_).wrap();
  if (result.is_error()) {
    LOG(FATAL) << "Cannot commit history starting at " << tasks.front().mc_seqno_ << ": " << result.error();
  }
  // History is durable. Only retry the result transaction from this point.
  if (live_) td::actor::send_closure(live_->progress, &ProgressTracker::notify);
  batch.commands.clear();
  if (!classified.empty()) {
    auto written = co_await mch::classify_live_batch(connection_.get(), classified,
                                                     live_ ? live_->leader : std::string{}).wrap();
    if (written.is_error()) {
      LOG(FATAL) << "History committed, classification needs recovery: " << written.error();
    }
  }
  InsertManagerInterface::InsertResult inserted;
  if (live_) inserted.is_leader = true;
  for (auto& task : tasks) task.promise_.set_result(inserted);
  done.set_result(td::Unit{});
  co_return td::Unit{};
}
