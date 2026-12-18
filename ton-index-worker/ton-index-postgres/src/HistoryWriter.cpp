#include "HistoryWriter.h"
#include "HistoryRows.h"
#include "ClassifierWriter.h"
#include "LeaderLease.h"

#include <map>
#include <set>
#include <stdexcept>

namespace {
using namespace td::actor;
using Id = ActorId<pg::PgConnectionActor>;
using Kind = pg::Request::Kind;

Task<pg::Reply> send(Id db, pg::Request request) {
  co_return co_await ask(db, &pg::PgConnectionActor::execute, std::move(request));
}

using Roots = std::map<std::uint32_t, std::string>;

// A durable MC block is a receipt for the entire batch, including actions.
// Use only exact seqnos and verify roots, even for sparse replay batches.
Task<Roots> missing_blocks(Id db, std::uint64_t tx, Roots expected) {
  std::string seqnos = "{";
  for (const auto& [seqno, _] : expected) {
    if (seqnos.size() > 1) seqnos += ',';
    seqnos += std::to_string(seqno);
  }
  seqnos += '}';
  pg::Request query{.sql = "SELECT seqno, root_hash::text FROM blocks WHERE workchain=-1 "
                           "AND mc_block_seqno = ANY($1::int[]) AND seqno=mc_block_seqno",
                    .transaction = tx};
  query.params.emplace_back(std::move(seqnos));
  auto reply = co_await send(db, std::move(query));
  auto* result = reply.result.get();
  for (int i = 0; i < PQntuples(result); ++i) {
    auto it = expected.find(std::stoul(PQgetvalue(result, i, 0)));
    if (it == expected.end() || it->second != PQgetvalue(result, i, 1)) {
      co_return td::Status::Error(pg::InvalidRequest, "Conflicting masterchain block in history");
    }
    expected.erase(it);
  }
  co_return expected;
}

struct HistoryTransaction {
  const PreparedCopyBatch& batch;
  const mch::PreparedActions& actions;
  const Roots& roots;
  bool replay;
  const std::optional<LiveHistory>& live;
  std::uint32_t last;
};

Task<td::Unit> write_history(Id db, std::uint64_t tx, const HistoryTransaction& work) {
  const auto& [batch, actions, roots, replay, live, last] = work;
  // A live restart can span an already committed suffix. Never overwrite
  // explicit reclassification or duplicate failure records on retry.
  mch::PreparedActions fresh;
  if (replay && !actions.empty()) {
    auto missing = co_await missing_blocks(db, tx, roots);
    for (const auto& [seqno, _] : missing) fresh.emplace(seqno, actions.at(seqno));
  }
  for (const auto& cmd : batch.commands) {
    co_await send(db, {.kind = cmd.chunks ? Kind::Copy : Kind::Query,
                       .sql = cmd.sql, .chunks = cmd.chunks, .transaction = tx});
  }
  const auto& selected = replay ? fresh : actions;
  if (!selected.empty()) co_await mch::write_actions(db, tx, selected);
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

Roots masterchain_roots(const std::vector<InsertTaskStruct>& tasks) {
  CHECK(!tasks.empty());
  Roots roots;
  for (const auto& task : tasks) {
    for (const auto& block : task.parsed_block_->blocks_) {
      if (block.workchain != -1) continue;
      if (block.seqno != task.mc_seqno_ || block.mc_block_seqno != block.seqno ||
          !roots.emplace(block.seqno, block.root_hash).second) {
        throw std::runtime_error("Invalid masterchain block in history batch");
      }
    }
  }
  if (roots.size() != tasks.size()) throw std::runtime_error("Missing masterchain block in history batch");
  return roots;
}

std::shared_ptr<const mch::PreparedBlock> prepare_block_actions(const InsertTaskStruct& task) {
  const auto& parsed = *task.parsed_block_;
  if (!parsed.classification_) throw std::runtime_error("Missing block classification at MC " + std::to_string(task.mc_seqno_));
  // A successful empty result is only valid if no completed trace is missing.
  std::set<td::Bits256> expected;
  for (const auto& t : parsed.traces_) {
    if (t.state == schema::Trace::State::complete) expected.insert(t.trace_id);
  }
  for (const auto& t : parsed.classification_->traces) {
    if (t.outcome != mch::TraceOutcome::skipped_broken && !expected.erase(t.trace.trace_id)) {
      throw std::runtime_error("Unexpected or duplicate classification at MC " + std::to_string(task.mc_seqno_));
    }
  }
  if (!expected.empty()) throw std::runtime_error("Missing trace classification at MC " + std::to_string(task.mc_seqno_));
  return mch::prepare_actions(task.mc_seqno_, *parsed.classification_);
}

Task<td::Unit> persist(Id db, const HistoryTransaction& work) {
  const auto& roots = work.roots;
  bool uncertain = false;
  for (int attempt = 0; ; ++attempt) {
    auto result = co_await write_transaction(db, work).wrap();
    if (result.is_ok()) co_return td::Unit{};
    auto error = result.move_as_error();
    uncertain |= error.code() == pg::CommitUnknown;
    LOG(WARNING) << "History batch with " << roots.size() << " MC blocks: " << error;
    if (uncertain) {
      const auto missing = co_await missing_blocks(db, 0, roots);
      // Replay batches may include blocks that predate this attempt.
      if (!work.replay && missing.empty()) {
        LOG(INFO) << "Confirmed history COMMIT for " << roots.size() << " masterchain blocks";
        co_return td::Unit{};
      }
      if (!work.replay && missing.size() != roots.size()) {
        co_return td::Status::Error("Partial history batch after uncertain COMMIT");
      }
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
  mch::PreparedActions actions;
  try {
    roots = masterchain_roots(tasks);
    batch = prepare_history(tasks, replay_, gramstat_, bodies_);
    for (auto& task : tasks) {
      if (classifier_) actions.emplace(task.mc_seqno_, prepare_block_actions(task));
      task.parsed_block_.reset();
    }
  } catch (const std::exception& e) {
    LOG(FATAL) << "Cannot prepare history starting at " << tasks.front().mc_seqno_ << ": " << e.what();
  }
  if (connection_.empty()) {
    connection_ = td::actor::create_actor<pg::PgConnectionActor>(
        td::actor::ActorOptions().with_name("HistoryDB").with_poll(), conninfo_);
  }
  HistoryTransaction work{batch, actions, roots, replay_, live_, roots.rbegin()->first};
  auto result = co_await persist(connection_.get(), work).wrap();
  if (result.is_error()) {
    LOG(FATAL) << "Cannot commit history starting at " << tasks.front().mc_seqno_ << ": " << result.error();
  }
  if (live_) td::actor::send_closure(live_->progress, &ProgressTracker::notify);
  InsertManagerInterface::InsertResult inserted;
  if (live_) inserted.is_leader = true;
  for (auto& task : tasks) task.promise_.set_result(inserted);
  done.set_result(td::Unit{});
  co_return td::Unit{};
}
