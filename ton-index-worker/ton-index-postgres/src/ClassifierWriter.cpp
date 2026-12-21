#include "ClassifierWriter.h"

#include "ActionJson.h"
#include "ClassifierFailure.h"
#include "td/utils/logging.h"

#include <chrono>
#include <cstdlib>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>

namespace mch {
namespace {

constexpr std::int64_t kClassifyLockBase = 0x4d43480000000000;
constexpr auto kInsertActions =
    "INSERT INTO actions SELECT * FROM jsonb_populate_recordset(NULL::actions, $1::jsonb)";
constexpr auto kInsertAccounts =
    "INSERT INTO action_accounts SELECT * FROM jsonb_populate_recordset(NULL::action_accounts, $1::jsonb) "
    "ON CONFLICT DO NOTHING";
constexpr auto kInsertFailuresBulk =
    "INSERT INTO _classifier_failed_traces(trace_id, broken, error) "
    "SELECT t::tonhash, false, e FROM unnest($1::text[], $2::varchar[]) AS u(t, e)";
constexpr auto kDeleteActions = "DELETE FROM actions WHERE trace_id = $1 AND trace_mc_seqno_end = $2";
constexpr auto kDeleteAccounts = "DELETE FROM action_accounts WHERE trace_id = $1 AND trace_mc_seqno_end = $2";
constexpr auto kDeleteTasks = "DELETE FROM _classifier_tasks WHERE id = ANY($1)";
using td::actor::Task;
using Kind = pg::Request::Kind;
using Params = std::vector<std::optional<std::string>>;

Task<pg::Reply> send(PgId db, pg::Request req) {
  co_return co_await td::actor::ask(db, &pg::PgConnectionActor::execute, std::move(req));
}

struct Tx {
  PgId db;
  std::uint64_t lease;
  std::optional<std::chrono::steady_clock::time_point> deadline;

  Task<pg::Result> exec(std::string sql, Params params = {}) const {
    std::optional<double> remaining;
    if (deadline) {
      remaining = std::chrono::duration<double>(*deadline - std::chrono::steady_clock::now()).count();
      if (*remaining <= 0) co_return td::Status::Error(pg::Timeout, "Classification budget expired");
    }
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
  std::unique_ptr<schema::Trace> from_history;
};

Rows render(const Action& action, const ActionRowContext& ctx) {
  return {"[" + action_row_json(action, ctx) + "]", action_account_rows_json(action, ctx)};
}

}  // namespace

struct PreparedBlock {
  std::vector<TraceRows> traces;
};

// Keep trace boundaries so a rejected chunk can be split without re-encoding.
std::shared_ptr<const PreparedBlock> prepare_actions(std::uint32_t seqno, const BlockClassification& bc) {
  auto block = std::make_shared<PreparedBlock>();
  for (const auto& t : bc.traces) {
    if (t.outcome == TraceOutcome::skipped_broken || t.outcome == TraceOutcome::skipped_lone_tick_tock) continue;
    const bool capped = t.outcome == TraceOutcome::skipped_capped;
    if (!capped && !should_persist_outcome(t.outcome)) {
      throw std::runtime_error("Incomplete classification at MC " + std::to_string(seqno) + ": " +
                               trace_outcome_name(t.outcome));
    }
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
        row.from_history = std::make_unique<schema::Trace>(t.trace);
      }
    } else {
      if (!t.rescue.action_id.empty()) row.rescue = render(t.rescue, ctx);
      // The engine may return a subset when an individual payload fails
      // encoding. Persist one whole-trace unknown instead of partial actions.
      if (t.skipped_payload_actions) {
        if (!row.failure) row.failure = "incomplete action payload";
      } else {
        try {
          row.primary.actions = action_rows_json(t.rows, ctx);
          for (const auto& a : t.rows) append_json(row.primary.accounts, action_account_rows_json(a, ctx));
        } catch (...) {
          row.failure = classifier_failure_reason(std::current_exception(), "render: ", "render: ");
          row.primary = {};
        }
      }
      if (row.primary.actions.size() <= 2) {
        if (row.rescue.actions.empty()) {
          throw std::runtime_error("No actions or unknown fallback for trace " + row.id);
        }
        row.primary = std::move(row.rescue);
      }
    }
    block->traces.push_back(std::move(row));
  }
  return block;
}

namespace {

struct Output {
  ClassifierWriterStats stats;
  std::vector<std::string> failed, reasons;

  void failure(const TraceRows& trace, const std::string& reason) {
    failed.push_back(trace.id);
    reasons.push_back(reason);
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
  if (!count || (t.nodes_ > 0 && count != t.nodes_)) co_return td::Status::Error("incomplete_capped_transactions");
  auto actions = affected(co_await tx.exec(
      "INSERT INTO actions (trace_id,action_id,type,start_lt,end_lt,start_utime,end_utime,mc_seqno_end,"
      "trace_end_lt,trace_end_utime,trace_mc_seqno_end,trace_external_hash,trace_external_hash_norm,"
      "tx_hashes,ancestor_type,success,payload) VALUES ($1,$1,'unknown',$2,$3,$4,$5,$6,$3,$5,$6,$7,$8,"
      "'{}','{}',$9,decode('0180','hex'))",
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
// errors abort the entire transaction, including history or task replacement.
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
  if (!rejected(result.error())) {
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
  std::string reason = bounded_reason(result.error().message().str());
  if (!first.rescue.actions.empty()) {
    auto rescue = co_await insert_rows(tx, first.rescue, out).wrap();
    if (rescue.is_ok()) {
      co_await tx.exec("RELEASE SAVEPOINT actions_chunk");
      out.failure(first, reason);
      co_return td::Unit{};
    }
    if (!rejected(rescue.error())) co_return rescue.move_as_error();
    reason = bounded_reason(rescue.error().message().str());
  }
  co_return td::Status::Error(pg::InvalidRequest, "Cannot persist actions for trace " + first.id + ": " + reason);
}

Task<td::Unit> write_blocks(const Tx& tx, const PreparedActions& blocks, Output& out, bool force = false) {
  constexpr std::size_t max_bytes = 16u << 20;
  std::vector<const TraceRows*> chunk;
  std::size_t bytes = 0;
  for (const auto& [_, block] : blocks) {
    for (const auto& trace : block->traces) {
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
  if (!out.failed.empty()) {
    std::string sql = kInsertFailuresBulk;
    if (force) {
      sql += " WHERE NOT EXISTS (SELECT FROM _classifier_failed_traces f "
             "WHERE f.trace_id=u.t::tonhash AND NOT f.broken AND f.error=u.e)";
    }
    out.stats.failed_traces += affected(co_await tx.exec(std::move(sql), {array(out.failed), array(out.reasons)}));
  }
  co_return td::Unit{};
}

// Take the same locks for --force and explicit tasks. Use a separate
// statement so subsequent deletes see the preceding writer's commit.
Task<td::Unit> lock_blocks(const Tx& tx, const std::string& seqnos) {
  co_await tx.exec("SELECT pg_advisory_xact_lock($2::bigint + seqno) "
                   "FROM unnest($1::int[]) AS blocks(seqno) ORDER BY seqno",
                   {seqnos, std::to_string(kClassifyLockBase)});
  co_return td::Unit{};
}

Task<td::Unit> clear_blocks(const Tx& tx, const std::string& seqnos) {
  co_await tx.exec("DELETE FROM action_accounts WHERE trace_mc_seqno_end=ANY($1::int[])", {seqnos});
  co_await tx.exec("DELETE FROM actions WHERE trace_mc_seqno_end=ANY($1::int[])", {seqnos});
  co_return td::Unit{};
}

Task<TaskWriteResult> replace(const Tx& tx, const PreparedActions& blocks, const TaskWrite& task, Output& out) {
  co_await tx.exec("SET LOCAL lock_timeout='10s'");
  const auto key = std::to_string(task.mc_seqno);
  const auto seqnos = array(std::vector{task.mc_seqno});
  co_await lock_blocks(tx, seqnos);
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
    co_await clear_blocks(tx, seqnos);
  } else {
    for (const auto& trace : task.bc->traces) {
      const auto ctx = row_context(trace.trace);
      co_await tx.exec(kDeleteAccounts, {ctx.trace_id, key});
      co_await tx.exec(kDeleteActions, {ctx.trace_id, key});
    }
  }
  co_await write_blocks(tx, blocks, out);
  co_await tx.exec(kDeleteTasks, {ids});
  co_return TaskWriteResult::done;
}

Task<TaskWriteResult> transaction(PgId db, const PreparedActions& blocks, const TaskWrite& task, Output& out) {
  const auto lease = (co_await send(db, {.kind = Kind::Begin})).transaction;
  Tx tx{db, lease, std::chrono::steady_clock::now() + std::chrono::seconds(30)};
  auto result = co_await replace(tx, blocks, task, out).wrap();
  if (result.is_error() || result.ok() == TaskWriteResult::ineligible) {
    // A 40003 response may leave a failed but still leased transaction.
    (co_await send(db, {.kind = Kind::Rollback, .transaction = lease}).wrap()).ignore();
    if (result.is_error()) co_return result.move_as_error();
    co_return TaskWriteResult::ineligible;
  }
  co_await send(db, {.kind = Kind::Commit, .transaction = lease});
  co_return TaskWriteResult::done;
}

}  // namespace

Task<td::Unit> write_actions(PgId db, std::uint64_t lease, const PreparedActions& blocks, bool force) {
  Tx tx{db, lease, std::nullopt};
  if (force) {
    std::vector<std::uint32_t> seqnos;
    for (const auto& [seqno, _] : blocks) seqnos.push_back(seqno);
    const auto keys = array(seqnos);
    co_await lock_blocks(tx, keys);
    co_await clear_blocks(tx, keys);
  }
  Output out;
  co_await write_blocks(tx, blocks, out, force);
  co_return td::Unit{};
}

Task<TaskWriteResult> classify_task_replace(PgId db, const TaskWrite& task, ClassifierWriterStats& stats) {
  if (!outcomes_allow_replacement(*task.bc)) co_return TaskWriteResult::ineligible;
  PreparedActions blocks;
  try {
    blocks.emplace(task.mc_seqno, prepare_actions(task.mc_seqno, *task.bc));
  } catch (const std::exception& e) {
    co_return td::Status::Error(td::Slice(e.what()));
  }
  for (int attempt = 0; ; ++attempt) {
    Output out;
    auto result = co_await transaction(db, blocks, task, out).wrap();
    if (result.is_ok()) {
      stats.rows += out.stats.rows;
      stats.account_rows += out.stats.account_rows;
      stats.failed_traces += out.stats.failed_traces;
      stats.rejected_traces += out.stats.rejected_traces;
      co_return result.ok();
    }
    const auto code = result.error().code();
    if (attempt || (code != pg::CommitUnknown && code != pg::ConnectionLost &&
                    code != pg::OutcomeUnknown && code != pg::Timeout)) co_return result.move_as_error();
    // Re-check the task ids under the seqno lock after an ambiguous COMMIT.
    LOG(WARNING) << "Retrying classification task: " << result.error();
    co_await td::actor::coro_sleep(td::Timestamp::in(0.25));
  }
}

}  // namespace mch
