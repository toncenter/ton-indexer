#include "ClassifierWriter.h"
#include "LeaderLease.h"

#include "ActionJson.h"
#include "ClassifierFailure.h"
#include "td/utils/logging.h"

#include <algorithm>
#include <cstdlib>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace mch {
namespace {

constexpr std::int64_t kClassifyLockBase = 0x4d43480000000000;
constexpr auto kTryLockBlocks =
    "SELECT k FROM unnest($1::int8[]) AS k WHERE NOT pg_try_advisory_xact_lock(k)";
constexpr auto kHasMarker = "SELECT 1 FROM _blocks_classified WHERE mc_seqno = $1";
constexpr auto kHasMarkers = "SELECT mc_seqno FROM _blocks_classified WHERE mc_seqno = ANY($1::int4[])";
constexpr auto kInsertActions =
    "INSERT INTO actions SELECT * FROM jsonb_populate_recordset(NULL::actions, $1::jsonb) "
    "ON CONFLICT DO NOTHING";
constexpr auto kInsertAccounts =
    "INSERT INTO action_accounts SELECT * FROM jsonb_populate_recordset(NULL::action_accounts, $1::jsonb) "
    "ON CONFLICT DO NOTHING";
constexpr auto kInsertFailuresBulk =
    "INSERT INTO _classifier_failed_traces(trace_id, broken, error) "
    "SELECT t::tonhash, false, e FROM unnest($1::text[], $2::varchar[]) AS u(t, e)";
constexpr auto kInsertMarker =
    "INSERT INTO _blocks_classified(mc_seqno) VALUES ($1) ON CONFLICT DO NOTHING";
constexpr auto kInsertMarkersBulk =
    "INSERT INTO _blocks_classified(mc_seqno) SELECT unnest($1::int4[]) ON CONFLICT DO NOTHING";
constexpr auto kDeleteActions = "DELETE FROM actions WHERE trace_id = $1 AND trace_mc_seqno_end = $2";
constexpr auto kDeleteAccounts = "DELETE FROM action_accounts WHERE trace_id = $1 AND trace_mc_seqno_end = $2";
constexpr auto kDeleteTasks = "DELETE FROM _classifier_tasks WHERE id = ANY($1)";
constexpr auto kInsertIssue =
    "INSERT INTO _classifier_block_issues(mc_seqno, reason) SELECT $1::integer, $2::varchar "
    "WHERE NOT EXISTS (SELECT 1 FROM _classifier_block_issues WHERE mc_seqno = $1 AND reason = $2) "
    "AND NOT EXISTS (SELECT 1 FROM _blocks_classified WHERE mc_seqno = $1)";
constexpr auto kInsertPendingBlocks =
    "INSERT INTO _classifier_block_issues(mc_seqno, reason, created_at) "
    "SELECT DISTINCT s, 'live_write_pending', statement_timestamp() "
    "FROM unnest($1::int4[]) AS s "
    "WHERE NOT EXISTS (SELECT 1 FROM _blocks_classified b WHERE b.mc_seqno = s) "
    "AND NOT EXISTS (SELECT 1 FROM _classifier_block_issues i WHERE i.mc_seqno = s)";
constexpr auto kHasFreshPendingBlocks =
    "SELECT 1 FROM _classifier_block_issues i "
    "WHERE i.mc_seqno = ANY($1::int4[]) AND i.reason = 'live_write_pending' "
    "AND i.created_at > statement_timestamp() - ($2::bigint * interval '1 second') "
    "AND NOT EXISTS (SELECT 1 FROM _blocks_classified b WHERE b.mc_seqno = i.mc_seqno) "
    "LIMIT 1";
constexpr auto kFindRecentPendingSeqno =
    "SELECT min(i.mc_seqno) FROM _classifier_block_issues i "
    "WHERE i.reason = 'live_write_pending' AND i.mc_seqno BETWEEN $1::integer AND $2::integer "
    "AND i.created_at > statement_timestamp() - ($3::bigint * interval '1 second') "
    "AND NOT EXISTS (SELECT 1 FROM _blocks_classified b WHERE b.mc_seqno = i.mc_seqno)";
constexpr auto kSelectPendingBlocks =
    "SELECT DISTINCT mc_seqno FROM _classifier_block_issues "
    "WHERE mc_seqno = ANY($1::int4[]) AND reason = 'live_write_pending'";
constexpr auto kDeletePendingBlocks =
    "DELETE FROM _classifier_block_issues WHERE mc_seqno = ANY($1::int4[]) AND reason = 'live_write_pending'";
constexpr auto kDeleteIssues = "DELETE FROM _classifier_block_issues WHERE mc_seqno = $1";

bool recoverable_skip(TraceOutcome outcome) {
  return outcome == TraceOutcome::skipped_evicted || outcome == TraceOutcome::skipped_incomplete ||
         outcome == TraceOutcome::skipped_missing_root;
}

void add_stats(ClassifierWriterStats &dst, const ClassifierWriterStats &src) {
  dst.blocks_written += src.blocks_written;
  dst.blocks_already_marked += src.blocks_already_marked;
  dst.rows += src.rows;
  dst.account_rows += src.account_rows;
  dst.failed_traces += src.failed_traces;
  dst.rejected_traces += src.rejected_traces;
  dst.blocks_unmarked += src.blocks_unmarked;
  dst.rescue_unset += src.rescue_unset;
  dst.rescue_rejected += src.rescue_rejected;
}

using td::actor::Task;
using Kind = pg::Request::Kind;
using Params = std::vector<std::optional<std::string>>;

Task<pg::Reply> send(PgId db, pg::Request req) {
  co_return co_await td::actor::ask(db, &pg::PgConnectionActor::execute, std::move(req));
}

struct Tx {
  PgId db;
  std::uint64_t lease;
  std::chrono::steady_clock::time_point deadline;

  Task<pg::Result> exec(std::string sql, Params params = {}) const {
    const auto remaining = std::chrono::duration<double>(deadline - std::chrono::steady_clock::now()).count();
    if (remaining <= 0) co_return td::Status::Error(pg::Timeout, "Classification budget expired");
    auto r = co_await send(db, {.sql = std::move(sql), .params = std::move(params),
                                .transaction = lease, .timeout = remaining});
    co_return std::move(r.result);
  }
};

std::uint64_t affected(const pg::Result& result) {
  return std::strtoull(PQcmdTuples(result.get()), nullptr, 10);
}

template <class T>
std::string array(const std::vector<T>& values) {
  return pqxx::to_string(values);
}

void append_json(std::string& dest, const std::string& array) {
  if (array.size() <= 2) return;
  if (dest.empty()) {
    dest = array;
  } else {
    dest.back() = ',';
    dest.append(array, 1);
  }
}

struct Rows {
  std::string actions, accounts;
};

struct TraceRows {
  std::uint32_t seqno;
  std::string id;
  Rows primary, rescue;
  std::optional<std::string> failure;
  // Only needed for a capped trace restored without its in-memory summary.
  const schema::Trace* from_history = nullptr;
};

struct BlockRows {
  std::vector<TraceRows> traces;
  std::set<std::string> issues;
};

using Prepared = std::map<std::uint32_t, BlockRows>;

Rows render(const Action& action, const ActionRowContext& ctx) {
  return {"[" + action_row_json(action, ctx) + "]", action_account_rows_json(action, ctx)};
}

// CPU work, including the unknown fallback, happens once before BEGIN.
// Keep trace boundaries so a rejected chunk can be split without re-encoding.
BlockRows prepare(std::uint32_t seqno, const BlockClassification& bc) {
  BlockRows block;
  for (const auto& t : bc.traces) {
    if (recoverable_skip(t.outcome)) block.issues.insert(trace_outcome_name(t.outcome));
    const bool capped = t.outcome == TraceOutcome::skipped_capped;
    if (!capped && !should_persist_outcome(t.outcome)) continue;
    const auto ctx = row_context(t.trace);
    if (ctx.trace_mc_seqno_end != static_cast<std::int32_t>(seqno)) {
      throw std::runtime_error("Classification end block mismatch");
    }
    TraceRows row{seqno, ctx.trace_id};
    if (is_failure_outcome(t.outcome) || !t.failure_reason.empty()) row.failure = bounded_reason(t.failure_reason);
    if (capped) {
      if (t.capped_summary && !t.capped_summary->accounts.empty() &&
          (t.trace.nodes_ <= 0 || t.capped_summary->tx_count == static_cast<std::size_t>(t.trace.nodes_))) {
        Action unknown;
        unknown.action_id = ctx.trace_id;
        unknown.type = "unknown";
        unknown.start_lt = t.trace.start_lt;
        unknown.end_lt = ctx.trace_end_lt;
        unknown.start_utime = t.trace.start_utime;
        unknown.end_utime = ctx.trace_end_utime;
        unknown.mc_seqno_end = seqno;
        unknown.success = t.capped_summary->success;
        unknown.accounts = t.capped_summary->accounts;
        row.primary = render(unknown, ctx);
      } else {
        row.from_history = &t.trace;
      }
    } else {
      if (!t.rescue.action_id.empty()) row.rescue = render(t.rescue, ctx);
      try {
        row.primary.actions = action_rows_json(t.rows, ctx);
        for (const auto& a : t.rows) append_json(row.primary.accounts, action_account_rows_json(a, ctx));
      } catch (...) {
        row.failure = classifier_failure_reason(std::current_exception(), "render: ", "render: ");
        row.primary = {};
      }
      if (row.primary.actions.size() <= 2) {
        if (row.rescue.actions.empty()) {
          block.issues.insert("rescue_unset");
          continue;
        }
        row.primary = std::move(row.rescue);
      }
    }
    block.traces.push_back(std::move(row));
  }
  return block;
}

struct Output {
  ClassifierWriterStats stats;
  std::map<std::uint32_t, std::set<std::string>> issues;
  std::vector<std::string> failed, reasons;

  void failure(const TraceRows& trace, std::string reason) {
    failed.push_back(trace.id);
    reasons.push_back(bounded_reason(std::move(reason)));
  }
};

Task<td::Unit> insert_rows(const Tx& tx, const Rows& rows, Output& out) {
  auto actions = affected(co_await tx.exec(kInsertActions, {rows.actions}));
  if (rows.accounts.size() > 2) {
    out.stats.account_rows += affected(co_await tx.exec(kInsertAccounts, {rows.accounts}));
  }
  out.stats.rows += actions;
  co_return td::Unit{};
}

Task<td::Unit> insert_capped(const Tx& tx, const TraceRows& row, Output& out) {
  const auto& t = *row.from_history;
  const auto ctx = row_context(t);
  const auto bounds = Params{row.id, std::to_string(t.mc_seqno_start), std::to_string(row.seqno)};
  auto visible = co_await tx.exec(
      "SELECT count(*), bool_and(NOT coalesce(aborted, false)) FROM transactions WHERE trace_id=$1 "
      "AND mc_block_seqno BETWEEN $2 AND $3", bounds);
  const auto count = std::atoll(PQgetvalue(visible.get(), 0, 0));
  if (!count || count < t.nodes_) co_return td::Status::Error("incomplete_capped_transactions");
  auto actions = affected(co_await tx.exec(
      "INSERT INTO actions (trace_id,action_id,type,start_lt,end_lt,start_utime,end_utime,mc_seqno_end,"
      "trace_end_lt,trace_end_utime,trace_mc_seqno_end,trace_external_hash,trace_external_hash_norm,"
      "tx_hashes,ancestor_type,success,payload) VALUES ($1,$1,'unknown',$2,$3,$4,$5,$6,$3,$5,$6,$7,$8,"
      "'{}','{}',$9,decode('0180','hex')) ON CONFLICT DO NOTHING",
      {row.id, std::to_string(t.start_lt), std::to_string(t.end_lt), std::to_string(t.start_utime),
       std::to_string(t.end_utime), bounds[2], ctx.trace_external_hash, ctx.trace_external_hash_norm,
       PQgetvalue(visible.get(), 0, 1)}));
  out.stats.account_rows += affected(co_await tx.exec(
      "INSERT INTO action_accounts(action_id,trace_id,account,trace_end_lt,action_end_lt,"
      "trace_end_utime,trace_mc_seqno_end,action_end_utime) "
      "SELECT DISTINCT $1::tonhash,$1::tonhash,account,$4::bigint,$4::bigint,$5::bigint,$3::integer,$5::bigint "
      "FROM transactions WHERE trace_id=$1::tonhash AND mc_block_seqno BETWEEN $2::integer AND $3::integer "
      "ON CONFLICT DO NOTHING",
      {bounds[0], bounds[1], bounds[2], std::to_string(t.end_lt), std::to_string(t.end_utime)}));
  out.stats.rows += actions;
  co_return td::Unit{};
}

bool rejected(const td::Status& error) {
  return insert_rejected(pg::sqlstate(error));
}

// Only bad data is eligible for isolation and unknown rescue. Infrastructure
// errors abort the transaction, leaving the pending rows or task ids intact.
Task<td::Unit> flush(const Tx& tx, std::span<const TraceRows* const> chunk, Output& out) {
  if (chunk.empty()) co_return td::Unit{};
  const auto& first = *chunk.front();
  Rows rows;
  for (const auto* t : chunk) {
    append_json(rows.actions, t->primary.actions);
    append_json(rows.accounts, t->primary.accounts);
  }
  co_await tx.exec("SAVEPOINT actions_chunk");
  auto result = co_await (first.from_history ? insert_capped(tx, first, out) : insert_rows(tx, rows, out)).wrap();
  if (result.is_ok()) {
    co_await tx.exec("RELEASE SAVEPOINT actions_chunk");
    for (const auto* t : chunk) if (t->failure) out.failure(*t, *t->failure);
    co_return td::Unit{};
  }
  if (!rejected(result.error()) && result.error().message() != "incomplete_capped_transactions") {
    co_return result.move_as_error();
  }
  co_await tx.exec("ROLLBACK TO SAVEPOINT actions_chunk");
  if (chunk.size() > 1) {
    rows = {};  // Release the failed JSON buffers before splitting.
    co_await tx.exec("RELEASE SAVEPOINT actions_chunk");
    auto mid = chunk.size() / 2;
    co_await flush(tx, chunk.first(mid), out);
    co_await flush(tx, chunk.subspan(mid), out);
    co_return td::Unit{};
  }
  ++out.stats.rejected_traces;
  std::string reason = result.error().message().str();
  if (!first.rescue.actions.empty()) {
    auto rescue = co_await insert_rows(tx, first.rescue, out).wrap();
    if (rescue.is_ok()) {
      co_await tx.exec("RELEASE SAVEPOINT actions_chunk");
      out.failure(first, reason);
      co_return td::Unit{};
    }
    if (!rejected(rescue.error())) co_return rescue.move_as_error();
    reason = rescue.error().message().str();
    co_await tx.exec("ROLLBACK TO SAVEPOINT actions_chunk");
  }
  co_await tx.exec("RELEASE SAVEPOINT actions_chunk");
  out.failure(first, reason);
  ++out.stats.rescue_rejected;
  out.issues[first.seqno].insert("rescue_rejected");
  co_return td::Unit{};
}

Task<td::Unit> write_blocks(const Tx& tx, const Prepared& blocks, const std::vector<std::uint32_t>& active,
                            bool replacing, Output& out) {
  constexpr std::size_t max_bytes = 16u << 20;
  std::vector<const TraceRows*> chunk;
  std::size_t bytes = 0;
  for (auto seqno : active) {
    const auto& block = blocks.at(seqno);
    if (!block.issues.empty()) out.issues[seqno] = block.issues;
    if (block.issues.count("rescue_unset")) ++out.stats.rescue_unset;
    for (const auto& trace : block.traces) {
      auto size = trace.primary.actions.size() + trace.primary.accounts.size();
      if (bytes + size > max_bytes || trace.from_history) {
        co_await flush(tx, chunk, out);
        chunk.clear();
        bytes = 0;
      }
      chunk.push_back(&trace);
      bytes += size;
      if (trace.from_history) {
        co_await flush(tx, chunk, out);
        chunk.clear();
      }
    }
  }
  co_await flush(tx, chunk, out);
  if (replacing && !out.issues.empty()) {
    co_return td::Status::Error("Rejected task replacement, preserving original actions");
  }
  if (!out.failed.empty()) {
    out.stats.failed_traces += affected(co_await tx.exec(kInsertFailuresBulk, {array(out.failed), array(out.reasons)}));
  }
  co_return td::Unit{};
}

std::set<std::uint32_t> seqnos(const pg::Result& result) {
  std::set<std::uint32_t> values;
  for (int i = 0; i < PQntuples(result.get()); ++i) {
    values.insert(std::strtoul(PQgetvalue(result.get(), i, 0), nullptr, 10));
  }
  return values;
}

Task<td::Unit> write_live(const Tx& tx, const Prepared& blocks, bool only_pending, Output& out) {
  std::vector<std::int64_t> keys;
  for (const auto& [seqno, _] : blocks) keys.push_back(kClassifyLockBase + seqno);
  auto busy = co_await tx.exec(kTryLockBlocks, {array(keys)});
  std::set<std::uint32_t> contested;
  for (int i = 0; i < PQntuples(busy.get()); ++i) {
    contested.insert(std::stoll(PQgetvalue(busy.get(), i, 0)) - kClassifyLockBase);
  }
  std::vector<std::uint32_t> locked;
  for (const auto& [seqno, _] : blocks) if (!contested.count(seqno)) locked.push_back(seqno);
  if (!contested.empty()) LOG(WARNING) << "Skipped contested classification locks: " << contested.size();
  if (locked.empty()) co_return td::Unit{};
  const auto ids = array(locked);
  // After a failover a missing pending row may also mean lost history.
  auto present = co_await tx.exec("SELECT seqno FROM blocks WHERE workchain=-1 "
      "AND mc_block_seqno=ANY($1::int[]) AND seqno=mc_block_seqno", {ids});
  if (seqnos(present).size() != locked.size()) co_return td::Status::Error("Missing classification history");
  auto marked = seqnos(co_await tx.exec(kHasMarkers, {ids}));
  std::set<std::uint32_t> pending;
  if (only_pending) pending = seqnos(co_await tx.exec(kSelectPendingBlocks, {ids}));
  std::vector<std::uint32_t> active;
  for (auto k : locked) {
    if (marked.count(k)) ++out.stats.blocks_already_marked;
    else if (!only_pending || pending.count(k)) active.push_back(k);
  }
  if (!active.empty()) {
    co_await write_blocks(tx, blocks, active, false, out);
    std::vector<std::uint32_t> complete;
    for (auto k : active) {
      if (!out.issues.count(k)) {
        complete.push_back(k);
        continue;
      }
      ++out.stats.blocks_unmarked;
      for (const auto& reason : out.issues.at(k)) co_await tx.exec(kInsertIssue, {std::to_string(k), reason});
    }
    if (!complete.empty()) {
      auto done = array(complete);
      out.stats.blocks_written += affected(co_await tx.exec(kInsertMarkersBulk, {done}));
      co_await tx.exec("DELETE FROM _classifier_block_issues WHERE mc_seqno=ANY($1::int[])", {done});
    }
  }
  co_await tx.exec(kDeletePendingBlocks, {ids});
  co_return td::Unit{};
}

Task<TaskWriteResult> replace(const Tx& tx, const Prepared& blocks, const TaskWrite& task, Output& out) {
  const auto key = std::to_string(task.mc_seqno);
  co_await tx.exec("SELECT pg_advisory_xact_lock($1::bigint)", {std::to_string(kClassifyLockBase + task.mc_seqno)});
  // The task rows are the receipt for an ambiguous COMMIT. Lock them before
  // checking eligibility so a late worker cannot replace a newer result.
  const auto ids = array(task.task_ids);
  auto claimed = co_await tx.exec("SELECT id FROM _classifier_tasks WHERE id=ANY($1::int[]) FOR UPDATE", {ids});
  if (!PQntuples(claimed.get())) co_return TaskWriteResult::done;
  if (std::size_t(PQntuples(claimed.get())) != task.task_ids.size()) co_return TaskWriteResult::ineligible;
  auto history = co_await tx.exec(
      "SELECT 1 FROM blocks WHERE workchain=-1 AND seqno=$1 AND mc_block_seqno=$1", {key});
  if (!PQntuples(history.get())) co_return TaskWriteResult::ineligible;
  if (task.whole_seqno) {
    co_await tx.exec("DELETE FROM action_accounts WHERE trace_mc_seqno_end=$1", {key});
    co_await tx.exec("DELETE FROM actions WHERE trace_mc_seqno_end=$1", {key});
  } else {
    auto marker = co_await tx.exec(kHasMarker, {key});
    if (!PQntuples(marker.get())) co_return TaskWriteResult::ineligible;
    for (const auto& trace : task.bc->traces) {
      const auto ctx = row_context(trace.trace);
      co_await tx.exec(kDeleteAccounts, {ctx.trace_id, key});
      co_await tx.exec(kDeleteActions, {ctx.trace_id, key});
    }
  }
  const std::vector<std::uint32_t> active{task.mc_seqno};
  co_await write_blocks(tx, blocks, active, true, out);
  if (task.whole_seqno) {
    co_await tx.exec(kDeleteIssues, {key});
    out.stats.blocks_written += affected(co_await tx.exec(kInsertMarker, {key}));
  }
  co_await tx.exec(kDeleteTasks, {ids});
  co_return TaskWriteResult::done;
}

Task<TaskWriteResult> execute(const Tx& tx, const Prepared& blocks, const TaskWrite* task,
                              const std::string& leader, bool only_pending, Output& out) {
  co_await tx.exec("SET LOCAL lock_timeout='10s'");
  if (task) co_return co_await replace(tx, blocks, *task, out);
  co_await write_live(tx, blocks, only_pending, out);
  if (!leader.empty()) {
    auto result = co_await tx.exec(kCheckLeader, {leader});
    if (!PQntuples(result.get())) co_return td::Status::Error("Lost leadership during classification");
  }
  co_return TaskWriteResult::done;
}

Task<TaskWriteResult> transaction(PgId db, const Prepared& blocks, const TaskWrite* task,
                                  const std::string& leader, bool only_pending, Output& out) {
  const auto lease = (co_await send(db, {.kind = Kind::Begin})).transaction;
  Tx tx{db, lease, std::chrono::steady_clock::now() + std::chrono::seconds(30)};
  auto result = co_await execute(tx, blocks, task, leader, only_pending, out).wrap();
  if (result.is_error() || result.ok() == TaskWriteResult::ineligible) {
    // A 40003 response may leave a failed but still leased transaction.
    (co_await send(db, {.kind = Kind::Rollback, .transaction = lease}).wrap()).ignore();
    if (result.is_error()) co_return result.move_as_error();
    co_return TaskWriteResult::ineligible;
  }
  co_await send(db, {.kind = Kind::Commit, .transaction = lease});
  co_return TaskWriteResult::done;
}

Task<TaskWriteResult> persist(PgId db, const Prepared& blocks, const TaskWrite* task,
                              const std::string& leader, bool only_pending, ClassifierWriterStats& stats) {
  for (int attempt = 0; ; ++attempt) {
    Output out;
    auto result = co_await transaction(db, blocks, task, leader, only_pending, out).wrap();
    if (result.is_ok()) {
      add_stats(stats, out.stats);
      co_return result.ok();
    }
    const auto code = result.error().code();
    if (attempt || (code != pg::CommitUnknown && code != pg::ConnectionLost &&
                    code != pg::OutcomeUnknown && code != pg::Timeout)) co_return result.move_as_error();
    // Once COMMIT was sent, re-check pending rows or task ids under the
    // seqno lock. Never replay the history transaction.
    LOG(WARNING) << "Retrying classification: " << result.error();
    only_pending |= code == pg::CommitUnknown;
    co_await td::actor::coro_sleep(td::Timestamp::in(0.25));
  }
}
}  // namespace

pg::Request pending_blocks_request(const std::vector<std::uint32_t>& seqnos) {
  return {.sql = kInsertPendingBlocks, .params = {array(seqnos)}};
}

Task<ClassifierWriterStats> classify_live_batch(
    PgId db, const std::vector<LiveBlockWrite>& blocks, std::string leader, bool only_pending) {
  Prepared prepared;
  try {
    for (const auto& block : blocks) prepared.emplace(block.mc_seqno, prepare(block.mc_seqno, *block.bc));
  } catch (const std::exception& e) {
    co_return td::Status::Error(td::Slice(e.what()));
  }
  ClassifierWriterStats st;
  co_await persist(db, prepared, nullptr, leader, only_pending, st);
  LOG(INFO) << "Classification batch: blocks_written=" << st.blocks_written
            << " blocks_already_marked=" << st.blocks_already_marked
            << " rows=" << st.rows << " account_rows=" << st.account_rows
            << " failed_traces=" << st.failed_traces << " rejected=" << st.rejected_traces
            << " blocks_unmarked=" << st.blocks_unmarked << " rescue_unset=" << st.rescue_unset
            << " rescue_rejected=" << st.rescue_rejected;
  co_return st;
}

Task<TaskWriteResult> classify_task_replace(PgId db, const TaskWrite& task, ClassifierWriterStats& stats) {
  if (!outcomes_allow_replacement(*task.bc)) co_return TaskWriteResult::ineligible;
  Prepared prepared;
  try {
    prepared.emplace(task.mc_seqno, prepare(task.mc_seqno, *task.bc));
  } catch (const std::exception& e) {
    co_return td::Status::Error(td::Slice(e.what()));
  }
  co_return co_await persist(db, prepared, &task, {}, false, stats);
}

void record_pending_blocks(pqxx::dbtransaction &txn, const std::vector<std::uint32_t> &seqnos) {
  if (seqnos.empty()) return;
  std::vector<std::int32_t> ids;
  ids.reserve(seqnos.size());
  for (const auto seqno : seqnos) ids.push_back(static_cast<std::int32_t>(seqno));
  txn.exec(kInsertPendingBlocks, pqxx::params{ids});
}

bool has_fresh_pending_blocks(pqxx::dbtransaction &txn, const std::vector<std::uint32_t> &seqnos,
                              std::chrono::seconds max_age) {
  if (seqnos.empty()) return false;
  std::vector<std::int32_t> ids;
  ids.reserve(seqnos.size());
  for (const auto seqno : seqnos) ids.push_back(static_cast<std::int32_t>(seqno));
  return !txn.exec(kHasFreshPendingBlocks, pqxx::params{ids, static_cast<std::int64_t>(max_age.count())}).empty();
}

std::optional<std::uint32_t> find_recent_pending_seqno(
    pqxx::dbtransaction &txn, std::uint32_t min_seqno, std::uint32_t max_seqno,
    std::chrono::seconds max_age) {
  if (min_seqno > max_seqno) return std::nullopt;
  const auto res = txn.exec(
      kFindRecentPendingSeqno,
      pqxx::params{static_cast<std::int32_t>(min_seqno), static_cast<std::int32_t>(max_seqno),
                   static_cast<std::int64_t>(max_age.count())});
  if (res.empty() || res[0][0].is_null()) return std::nullopt;
  return res[0][0].as<std::uint32_t>();
}

}  // namespace mch
