#include "HistoryWriter.h"
#ifdef TON_BENCH_LIVE_LATENCY
#include "LiveLatency.h"
#endif
#include "HistoryRows.h"
#include "GramstatPostgres.h"
#include "ClassifierWriter.h"
#include "LeaderLease.h"
#include "StateWriter.h"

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

constexpr int kMaxRetries = 3;

td::Timestamp retry_at(int attempt) {
  return td::Timestamp::in(0.25 * (1 << attempt));
}

bool retry_oid_lookup(const td::Status& error) {
  // The SELECT is safe to replay even if the connection dropped after dispatch.
  if (error.code() == pg::ConnectionLost || error.code() == pg::Timeout || error.code() == pg::OutcomeUnknown)
    return true;
  const auto state = pg::sqlstate(error);
  return state.starts_with("08") || state == "57P01" || state == "57P02" || state == "57P03" ||
         state == "40001" || state == "40P01" || state == "53300";
}

Task<mch::ActionOids> read_action_oids(Id db) {
  for (int attempt = 0;; ++attempt) {
    auto reply = co_await send(db, {.sql = mch::ActionOids::query}).wrap();
    if (reply.is_ok()) {
      auto* result = reply.ok().result.get();
      co_return mch::ActionOids{static_cast<std::uint32_t>(std::stoul(PQgetvalue(result, 0, 0))),
                                static_cast<std::uint32_t>(std::stoul(PQgetvalue(result, 0, 1)))};
    }
    if (attempt == kMaxRetries || !retry_oid_lookup(reply.error())) co_return reply.move_as_error();
    LOG(WARNING) << "Retrying action type OID lookup: " << reply.error();
    co_await coro_sleep(retry_at(attempt));
  }
}

using Roots = std::map<std::uint32_t, std::string>;

// Only count rows that this transaction adds. During a metrics backfill
// the MC root alone already existed before BEGIN.
Task<Roots> missing_blocks(Id db, Roots expected, bool gramstat) {
  std::string seqnos = "{";
  for (const auto& [seqno, _] : expected) {
    if (seqnos.size() > 1) seqnos += ',';
    seqnos += std::to_string(seqno);
  }
  seqnos += '}';
  pg::Request query{.sql = "SELECT seqno, root_hash::text FROM blocks WHERE workchain=-1 "
                           "AND mc_block_seqno = ANY($1::int[]) AND seqno=mc_block_seqno"};
  query.sql += gramstat::postgres::completed_block_condition(gramstat);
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
  bool force, gramstat;
  const std::optional<LiveHistory>& live;
  std::uint32_t last;
};

Task<td::Unit> write_history(Id db, std::uint64_t tx, const HistoryTransaction& work) {
  for (const auto& cmd : work.batch.commands) {
    co_await send(db, {.kind = cmd.chunks ? Kind::Copy : Kind::Query,
                       .sql = cmd.sql, .chunks = cmd.chunks, .transaction = tx, .timeout = std::nullopt});
  }
  if (!work.actions.empty()) co_await mch::write_actions(db, tx, work.actions, work.force);
  if (const auto& live = work.live) {
    // Do not hold the shared leader row while waiting for state.
    if (live->wait_for_state) {
#ifdef TON_BENCH_LIVE_LATENCY
      live_latency::mark(work.last, "wait");
#endif
      auto ready = co_await live->wait_for_state(work.last).wrap();
#ifdef TON_BENCH_LIVE_LATENCY
      live_latency::mark(work.last, "ready");
#endif
      if (ready.is_error()) {
        if (ready.error().code() == StateWriter::WaitExpired) co_return ready.move_as_error();
        co_return td::Status::Error(pg::InvalidRequest, PSLICE() << "State writer stopped: " << ready.error());
      }
    }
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

// Keep only new history in tasks. Fully committed blocks are acknowledged
// immediately. A metrics-only block still belongs to this batch's receipt.
std::vector<InsertTaskStruct> skip_existing(std::vector<InsertTaskStruct>& tasks, Roots& roots,
                                            const ExistingBlocks& existing,
                                            const InsertManagerInterface::InsertResult& inserted) {
  std::vector<InsertTaskStruct> fresh, metrics_only;
  for (auto& task : tasks) {
    auto it = existing.find(task.mc_seqno_);
    if (it == existing.end()) {
      fresh.push_back(std::move(task));
      continue;
    }
    if (it->second.root_hash != roots.at(task.mc_seqno_)) {
      throw std::runtime_error("Conflicting masterchain block at " + std::to_string(task.mc_seqno_));
    }
    if (it->second.needs_gramstat) {
      metrics_only.push_back(std::move(task));
    } else {
      roots.erase(task.mc_seqno_);
      task.promise_.set_result(inserted);
    }
  }
  tasks = std::move(fresh);
  return metrics_only;
}

std::shared_ptr<const mch::PreparedBlock> prepare_block_actions(const InsertTaskStruct& task, mch::ActionOids oids) {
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
  return mch::prepare_actions(task.mc_seqno_, *parsed.classification_, oids);
}

Task<td::Unit> persist(Id db, const HistoryTransaction& work) {
  const auto& roots = work.roots;
  bool uncertain = false;
  int retries = 0;
  for (;;) {
    auto result = co_await write_transaction(db, work).wrap();
    if (result.is_ok()) co_return td::Unit{};
    auto error = result.move_as_error();
    uncertain |= error.code() == pg::CommitUnknown;
    LOG(WARNING) << "History batch with " << roots.size() << " MC blocks: " << error;
    // Only --force may overwrite all its receipts. Repeat the replacement.
    if (uncertain && !work.force) {
      const auto missing = co_await missing_blocks(db, roots, work.gramstat);
      if (missing.empty()) {
        LOG(INFO) << "Confirmed history COMMIT for " << roots.size() << " masterchain blocks";
        co_return td::Unit{};
      }
      if (missing.size() != roots.size()) {
        co_return td::Status::Error("Partial history batch after uncertain COMMIT");
      }
    }
    if (error.code() == StateWriter::WaitExpired) continue;
    if (retries >= kMaxRetries || error.code() == pg::InvalidRequest) {
      co_return std::move(error);
    }
    co_await coro_sleep(retry_at(retries++));
  }
}
}  // namespace

void HistoryWriter::write(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done) {
  run(std::move(tasks), std::move(done)).start_immediate().detach();
}

td::actor::Task<td::Unit> HistoryWriter::run(std::vector<InsertTaskStruct> tasks, td::Promise<td::Unit> done) {
  const auto first = tasks.front().mc_seqno_;
#ifdef TON_BENCH_LIVE_LATENCY
  CHECK(tasks.size() == 1);
  live_latency::mark(first, "history_prepare");
#endif
  InsertManagerInterface::InsertResult inserted;
  if (live_) inserted.is_leader = true;
  if (connection_.empty()) {
    connection_ = td::actor::create_actor<pg::PgConnectionActor>(
        td::actor::ActorOptions().with_name("HistoryDB").with_poll(), conninfo_);
  }
  if (classifier_ && !action_oids_) {
    auto oids = co_await read_action_oids(connection_.get()).wrap();
    if (oids.is_error()) LOG(FATAL) << "Cannot read action type OIDs: " << oids.error();
    action_oids_ = oids.move_as_ok();
  }
  PreparedCopyBatch batch;
  Roots roots;
  mch::PreparedActions actions;
  try {
    roots = masterchain_roots(tasks);
    std::vector<InsertTaskStruct> metrics_only;
    if (existing_ && !existing_->empty() && roots.begin()->first <= existing_->rbegin()->first) {
      metrics_only = skip_existing(tasks, roots, *existing_, inserted);
    }
    if (roots.empty()) {
      done.set_result(td::Unit{});
      co_return td::Unit{};
    }
    if (!tasks.empty()) {
      batch = prepare_history(tasks, force_, bodies_);
      if (classifier_) {
        for (const auto& task : tasks) actions.emplace(task.mc_seqno_, prepare_block_actions(task, *action_oids_));
      }
    }
    if (gramstat_) {
      // Write each metrics table once, even for a mix of old and new MCs.
      for (auto& task : metrics_only) tasks.push_back(std::move(task));
      gramstat::postgres::insert_deployments(batch, tasks);
      gramstat::postgres::insert_account_deltas(batch, tasks);
    }
    for (auto& task : tasks) task.parsed_block_.reset();
  } catch (const std::exception& e) {
    LOG(FATAL) << "Cannot prepare history starting at " << first << ": " << e.what();
  }
  HistoryTransaction work{batch, actions, roots, force_, gramstat_, live_, roots.rbegin()->first};
#ifdef TON_BENCH_LIVE_LATENCY
  live_latency::mark(first, "history_write");
#endif
  auto result = co_await persist(connection_.get(), work).wrap();
  if (result.is_error()) {
    LOG(FATAL) << "Cannot commit history starting at " << first << ": " << result.error();
  }
#ifdef TON_BENCH_LIVE_LATENCY
  live_latency::mark(first, "history_commit");
#endif
  if (live_) td::actor::send_closure(live_->progress, &ProgressTracker::notify);
  for (auto& task : tasks) task.promise_.set_result(inserted);
  done.set_result(td::Unit{});
  co_return td::Unit{};
}
