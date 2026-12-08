#include "ClassifierWriter.h"

#include "ActionJson.h"
#include "ClassifierFailure.h"
#include "td/utils/logging.h"

#include <algorithm>
#include <optional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace mch {
namespace {

constexpr std::int64_t kClassifyLockBase = 0x4d43480000000000;
constexpr auto kLockBlocks = "SELECT pg_advisory_xact_lock(k) FROM unnest($1::int8[]) AS k";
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
constexpr auto kInsertFailure =
    "INSERT INTO _classifier_failed_traces(trace_id, broken, error) VALUES ($1, false, $2)";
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
    "SELECT DISTINCT s, 'live_write_pending', statement_timestamp() AT TIME ZONE 'UTC' "
    "FROM unnest($1::int4[]) AS s "
    "WHERE NOT EXISTS (SELECT 1 FROM _blocks_classified b WHERE b.mc_seqno = s) "
    "AND NOT EXISTS (SELECT 1 FROM _classifier_block_issues i WHERE i.mc_seqno = s)";
constexpr auto kHasFreshPendingBlocks =
    "SELECT 1 FROM _classifier_block_issues i "
    "WHERE i.mc_seqno = ANY($1::int4[]) AND i.reason = 'live_write_pending' "
    "AND i.created_at > (statement_timestamp() AT TIME ZONE 'UTC') - ($2::bigint * interval '1 second') "
    "AND NOT EXISTS (SELECT 1 FROM _blocks_classified b WHERE b.mc_seqno = i.mc_seqno) "
    "LIMIT 1";
constexpr auto kFindRecentPendingSeqno =
    "SELECT min(i.mc_seqno) FROM _classifier_block_issues i "
    "WHERE i.reason = 'live_write_pending' AND i.mc_seqno BETWEEN $1::integer AND $2::integer "
    "AND i.created_at > (statement_timestamp() AT TIME ZONE 'UTC') - ($3::bigint * interval '1 second') "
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

std::pair<std::uint64_t, std::uint64_t> insert_capped(
    pqxx::dbtransaction &txn, const TraceClassificationResult &result, const ActionRowContext &ctx) {
  const auto &trace = result.trace;
  const bool use_summary = result.capped_summary &&
      (trace.nodes_ <= 0 ||
       result.capped_summary->tx_count == static_cast<std::size_t>(trace.nodes_));
  std::optional<bool> success;
  if (use_summary) {
    success = result.capped_summary->success;
  } else {
    // Concurrent batches may commit out of order; reject until every transaction in the trace is visible.
    std::int64_t visible_txs = 0;
    std::tie(visible_txs, success) = txn.query1<std::int64_t, std::optional<bool>>(
        "SELECT count(*)::bigint, bool_and(NOT coalesce(aborted, false)) "
        "FROM transactions WHERE trace_id = $1::tonhash "
        "AND mc_block_seqno BETWEEN $2::integer AND $3::integer",
        pqxx::params{ctx.trace_id, trace.mc_seqno_start, trace.mc_seqno_end});
    if (trace.nodes_ > 0 && visible_txs < trace.nodes_) {
      throw std::runtime_error("incomplete_capped_transactions");
    }
  }
  const auto rows = txn.exec(
      "INSERT INTO actions (trace_id, action_id, type, start_lt, end_lt, start_utime, end_utime, "
      "mc_seqno_end, trace_end_lt, trace_end_utime, trace_mc_seqno_end, trace_external_hash, "
      "trace_external_hash_norm, tx_hashes, ancestor_type, success, payload) "
      "VALUES ($1::tonhash, $1::tonhash, 'unknown', $2::bigint, $3::bigint, $4::integer, $5::integer, "
      "$6::integer, $3::bigint, $5::integer, $6::integer, $7::tonhash, $8::tonhash, '{}', '{}', "
      "$9::boolean, decode('0180', 'hex')) "
      "ON CONFLICT DO NOTHING",
      pqxx::params{ctx.trace_id, trace.start_lt, ctx.trace_end_lt, trace.start_utime,
                   ctx.trace_end_utime, ctx.trace_mc_seqno_end, ctx.trace_external_hash,
                   ctx.trace_external_hash_norm, success}).affected_rows();
  std::uint64_t accounts = 0;
  if (use_summary) {
    if (!result.capped_summary->accounts.empty()) {
      Action acc_row;
      acc_row.action_id = ctx.trace_id;
      acc_row.end_lt = ctx.trace_end_lt;
      acc_row.end_utime = ctx.trace_end_utime;
      acc_row.accounts = result.capped_summary->accounts;
      accounts = txn.exec(kInsertAccounts, pqxx::params{action_account_rows_json(acc_row, ctx)}).affected_rows();
    }
  } else {
    accounts = txn.exec(
        "INSERT INTO action_accounts(action_id, trace_id, account, trace_end_lt, action_end_lt, "
        "trace_end_utime, trace_mc_seqno_end, action_end_utime) "
        "SELECT DISTINCT $1::tonhash, $1::tonhash, account, $2::bigint, $3::bigint, $4::integer, $5::integer, "
        "$6::bigint FROM transactions WHERE trace_id = $1::tonhash "
        "AND mc_block_seqno BETWEEN $7::integer AND $8::integer "
        "ON CONFLICT DO NOTHING",
        pqxx::params{ctx.trace_id, ctx.trace_end_lt, ctx.trace_end_lt, ctx.trace_end_utime,
                     ctx.trace_mc_seqno_end, ctx.trace_end_utime, trace.mc_seqno_start, trace.mc_seqno_end}).affected_rows();
  }
  return {rows, accounts};
}

std::pair<std::uint64_t, std::uint64_t> insert_rows(
    pqxx::dbtransaction &txn, const std::vector<Action> &rows, const ActionRowContext &ctx) {
  std::uint64_t row_count = 0, account_count = 0;
  if (!rows.empty()) {
    row_count = txn.exec(kInsertActions, pqxx::params{action_rows_json(rows, ctx)}).affected_rows();
    for (const auto &row : rows) {
      if (!row.accounts.empty()) {
        account_count += txn.exec(kInsertAccounts, pqxx::params{action_account_rows_json(row, ctx)}).affected_rows();
      }
    }
  }
  return {row_count, account_count};
}

bool insert_trace(pqxx::dbtransaction &txn, const TraceClassificationResult &trace, ClassifierWriterStats &st) {
  const bool capped = trace.outcome == TraceOutcome::skipped_capped;
  if (!should_persist_outcome(trace.outcome) && !capped) return true;
  if (!capped && trace.rows.empty() && trace.rescue.action_id.empty()) {
    ++st.rescue_unset;
    return false;
  }
  std::string reason;
  const auto ctx = row_context(trace.trace);
  try {
    pqxx::subtransaction sub(txn, "trace");
    const auto [rows, accounts] = capped ? insert_capped(sub, trace, ctx)
        : trace.rows.empty() ? insert_rows(sub, {trace.rescue}, ctx) : insert_rows(sub, trace.rows, ctx);
    if (capped && accounts == 0 &&
        sub.exec("SELECT 1 FROM action_accounts WHERE trace_id = $1 AND trace_mc_seqno_end = $2 LIMIT 1",
                 pqxx::params{ctx.trace_id, ctx.trace_mc_seqno_end}).empty()) {
      throw std::runtime_error("no_account_links");
    }
    std::uint64_t failed = 0;
    if (is_failure_outcome(trace.outcome) || !trace.failure_reason.empty()) {
      failed = sub.exec(kInsertFailure, pqxx::params{ctx.trace_id,
          bounded_reason(trace.failure_reason)}).affected_rows();
    }
    sub.commit();
    st.rows += rows;
    st.account_rows += accounts;
    st.failed_traces += failed;
    return true;
  } catch (...) {
    reason = classifier_failure_reason(std::current_exception(), "insert_rejected: ",
                                       "insert_failed: ");
  }
  LOG(WARNING) << "Classification insert failed: " << reason;
  ++st.rejected_traces;
  if (!capped && trace.rescue.action_id.empty()) {
    ++st.rescue_unset;
    return false;
  }
  if (!capped && !trace.rows.empty()) {
    try {
      pqxx::subtransaction sub(txn, "rescue");
      const auto [rows, accounts] = insert_rows(sub, {trace.rescue}, ctx);
      const auto failed = sub.exec(kInsertFailure, pqxx::params{ctx.trace_id, reason}).affected_rows();
      sub.commit();
      st.rows += rows;
      st.account_rows += accounts;
      st.failed_traces += failed;
      return true;
    } catch (...) {
      reason = classifier_failure_reason(std::current_exception(),
                                         "insert_rejected_unknown: ",
                                         "insert_failed_unknown: ");
    }
  }
  ++st.rescue_rejected;
  LOG(ERROR) << "Classification unknown insert failed: " << reason;
  try {
    pqxx::subtransaction sub(txn, "failure_record");
    const auto failed = sub.exec(kInsertFailure, pqxx::params{ctx.trace_id, reason}).affected_rows();
    sub.commit();
    st.failed_traces += failed;
  } catch (...) {
    const auto failure_reason = classifier_failure_reason(std::current_exception(),
                                                          "failure_record_rejected: ",
                                                          "failure_record_failed: ");
    LOG(ERROR) << failure_reason;
  }
  return false;
}

struct BudgetExpired {};

// Flushes JSON object items as valid JSON arrays once each chunk reaches max_bytes.
struct StreamingJsonChunks {
  pqxx::dbtransaction &txn;
  const char *sql;
  std::size_t max_bytes;
  std::chrono::steady_clock::time_point deadline;
  std::uint64_t &affected;
  std::string current;

  void flush() {
    if (current.empty()) return;
    if (std::chrono::steady_clock::now() >= deadline) throw BudgetExpired{};
    current.push_back(']');
    affected += txn.exec(sql, pqxx::params{current}).affected_rows();
    current.clear();
  }

  void append_items(std::string_view items) {
    if (items.empty()) return;
    if (!current.empty() && current.size() + 2 + items.size() > max_bytes) flush();
    current.push_back(current.empty() ? '[' : ',');
    current.append(items);
  }

  void add_array(std::string_view json_array) {
    if (json_array.size() <= 2) return;
    append_items(json_array.substr(1, json_array.size() - 2));
  }
};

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

// Writes capped traces before bulk action flushes so transactions locks precede actions locks.
void write_bulk_blocks(pqxx::dbtransaction &txn, const std::vector<LiveBlockWrite> &blocks,
                       std::size_t max_json_bytes, std::chrono::steady_clock::time_point deadline,
                       ClassifierWriterStats &st, std::vector<std::int32_t> &resolved_seqnos) {
  std::vector<std::int32_t> seqnos;
  seqnos.reserve(blocks.size());
  for (const auto &block : blocks) seqnos.push_back(static_cast<std::int32_t>(block.mc_seqno));
  std::set<std::uint32_t> already_marked;
  for (const auto &row : txn.exec(kHasMarkers, pqxx::params{seqnos})) {
    already_marked.insert(row[0].as<std::uint32_t>());
  }

  ClassifierWriterStats local;
  std::vector<std::int32_t> local_resolved;
  local_resolved.reserve(blocks.size());
  std::vector<LiveBlockWrite> active_blocks;
  active_blocks.reserve(blocks.size());
  for (const auto &block : blocks) {
    if (already_marked.count(block.mc_seqno) != 0) {
      ++local.blocks_already_marked;
      local_resolved.push_back(static_cast<std::int32_t>(block.mc_seqno));
      continue;
    }
    active_blocks.push_back(block);
  }

  std::vector<std::set<std::string>> issues_per_block(active_blocks.size());
  for (std::size_t i = 0; i < active_blocks.size(); ++i) {
    for (const auto &trace : active_blocks[i].bc->traces) {
      if (trace.outcome != TraceOutcome::skipped_capped) continue;
      if (std::chrono::steady_clock::now() >= deadline) throw BudgetExpired{};
      if (!insert_trace(txn, trace, local)) {
        issues_per_block[i].insert("rescue_rejected");
      }
    }
  }

  StreamingJsonChunks action_chunks{txn, kInsertActions, max_json_bytes, deadline, local.rows, {}};
  StreamingJsonChunks account_chunks{txn, kInsertAccounts, max_json_bytes, deadline, local.account_rows, {}};
  std::vector<std::string> failed_ids;
  std::vector<std::string> failed_errors;
  std::vector<std::int32_t> marked_seqnos;
  std::vector<std::pair<std::uint32_t, std::string>> block_issues;

  const auto append_action = [&](const Action &row, const ActionRowContext &ctx) {
    action_chunks.append_items(action_row_json(row, ctx));
    if (!row.accounts.empty()) account_chunks.add_array(action_account_rows_json(row, ctx));
  };

  for (std::size_t i = 0; i < active_blocks.size(); ++i) {
    const auto &block = active_blocks[i];
    auto &issues = issues_per_block[i];
    for (const auto &trace : block.bc->traces) {
      if (trace.outcome == TraceOutcome::skipped_capped) continue;
      if (recoverable_skip(trace.outcome)) issues.insert(trace_outcome_name(trace.outcome));
      if (!should_persist_outcome(trace.outcome)) continue;
      if (trace.rows.empty() && trace.rescue.action_id.empty()) {
        ++local.rescue_unset;
        issues.insert("rescue_unset");
        continue;
      }
      const auto ctx = row_context(trace.trace);
      if (trace.rows.empty()) {
        append_action(trace.rescue, ctx);
      } else {
        for (const auto &row : trace.rows) append_action(row, ctx);
      }
      if (is_failure_outcome(trace.outcome) || !trace.failure_reason.empty()) {
        failed_ids.push_back(ctx.trace_id);
        failed_errors.push_back(bounded_reason(trace.failure_reason));
      }
    }
    if (!issues.empty()) {
      for (const auto &reason : issues) block_issues.emplace_back(block.mc_seqno, reason);
      ++local.blocks_unmarked;
    } else {
      marked_seqnos.push_back(static_cast<std::int32_t>(block.mc_seqno));
    }
    local_resolved.push_back(static_cast<std::int32_t>(block.mc_seqno));
  }

  action_chunks.flush();
  account_chunks.flush();
  if (!failed_ids.empty()) {
    local.failed_traces +=
        txn.exec(kInsertFailuresBulk, pqxx::params{failed_ids, failed_errors}).affected_rows();
  }
  if (!marked_seqnos.empty()) {
    local.blocks_written += txn.exec(kInsertMarkersBulk, pqxx::params{marked_seqnos}).affected_rows();
  }
  for (const auto &[seqno, reason] : block_issues) {
    record_block_issue(txn, seqno, reason);
  }
  add_stats(st, local);
  resolved_seqnos.insert(resolved_seqnos.end(), local_resolved.begin(), local_resolved.end());
}

void classify_live_write_impl(pqxx::dbtransaction &txn, std::uint32_t mc_seqno,
                              const BlockClassification &bc, ClassifierWriterStats &st,
                              std::optional<std::chrono::steady_clock::time_point> deadline) {
  if (!txn.exec(kHasMarker, pqxx::params{mc_seqno}).empty()) {
    ++st.blocks_already_marked;
    return;
  }
  std::set<std::string> issues;
  for (const auto &trace : bc.traces) {
    if (deadline && std::chrono::steady_clock::now() >= *deadline) throw BudgetExpired{};
    const auto rescue_unset = st.rescue_unset;
    if (!insert_trace(txn, trace, st)) {
      issues.insert(st.rescue_unset != rescue_unset ? "rescue_unset" : "rescue_rejected");
    }
    if (recoverable_skip(trace.outcome)) issues.insert(trace_outcome_name(trace.outcome));
  }
  if (!issues.empty()) {
    for (const auto &reason : issues) {
      record_block_issue(txn, mc_seqno, reason);
    }
    ++st.blocks_unmarked;
    return;
  }
  st.blocks_written += txn.exec(kInsertMarker, pqxx::params{mc_seqno}).affected_rows();
}

}  // namespace

void classify_lock_blocks(pqxx::dbtransaction &txn, const std::vector<std::uint32_t> &seqnos) {
  if (seqnos.empty()) return;
  std::vector<std::int64_t> keys;
  keys.reserve(seqnos.size());
  for (const auto seqno : seqnos) keys.push_back(kClassifyLockBase + seqno);
  std::sort(keys.begin(), keys.end());
  keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
  txn.exec(kLockBlocks, pqxx::params{keys});
}

void record_block_issue(pqxx::dbtransaction &txn, std::uint32_t mc_seqno, const std::string &reason) {
  txn.exec(kInsertIssue, pqxx::params{mc_seqno, reason});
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

void classify_live_write(pqxx::dbtransaction &txn, std::uint32_t mc_seqno,
                         const BlockClassification &bc, ClassifierWriterStats &st) {
  classify_live_write_impl(txn, mc_seqno, bc, st, std::nullopt);
}

void classify_live_batch(pqxx::dbtransaction &txn, const std::vector<LiveBlockWrite> &blocks,
                         ClassifierWriterStats &st, const LiveBatchOptions &opts) {
  if (blocks.empty()) return;
  const auto deadline = std::chrono::steady_clock::now() + opts.budget;
  const auto log_budget = [](const char *stage, std::size_t remaining, std::uint32_t seqno) {
    LOG(ERROR) << "Classification budget exceeded in " << stage << ": remaining=" << remaining
               << " starting_seqno=" << seqno;
  };

  std::vector<std::int64_t> keys;
  keys.reserve(blocks.size());
  for (const auto &block : blocks) keys.push_back(kClassifyLockBase + block.mc_seqno);
  std::sort(keys.begin(), keys.end());
  keys.erase(std::unique(keys.begin(), keys.end()), keys.end());

  std::set<std::int64_t> contested;
  for (const auto &row : txn.exec(kTryLockBlocks, pqxx::params{keys})) {
    contested.insert(row[0].as<std::int64_t>());
  }
  if (!contested.empty()) {
    LOG(WARNING) << "Classification skipped contested blocks: count=" << contested.size()
                 << " total=" << keys.size();
  }

  std::vector<LiveBlockWrite> locked_blocks;
  locked_blocks.reserve(blocks.size());
  for (const auto &block : blocks) {
    if (contested.count(kClassifyLockBase + block.mc_seqno) != 0) continue;
    locked_blocks.push_back(block);
  }
  if (locked_blocks.empty()) return;

  // On retry after an ambiguous commit, skip blocks whose pending row was already cleared.
  if (opts.only_pending) {
    std::vector<std::int32_t> locked_seqnos;
    locked_seqnos.reserve(locked_blocks.size());
    for (const auto &block : locked_blocks) locked_seqnos.push_back(static_cast<std::int32_t>(block.mc_seqno));
    std::set<std::uint32_t> pending;
    for (const auto &row : txn.exec(kSelectPendingBlocks, pqxx::params{locked_seqnos})) {
      pending.insert(row[0].as<std::uint32_t>());
    }
    locked_blocks.erase(std::remove_if(locked_blocks.begin(), locked_blocks.end(),
                                       [&](const LiveBlockWrite &b) { return pending.count(b.mc_seqno) == 0; }),
                        locked_blocks.end());
    if (locked_blocks.empty()) return;
  }

  std::vector<std::int32_t> resolved_seqnos;
  resolved_seqnos.reserve(locked_blocks.size());
  bool need_fallback = false;
  bool budget_exceeded = false;

  try {
    pqxx::subtransaction bulk_sub(txn, "classification_bulk");
    ClassifierWriterStats bulk_st;
    std::vector<std::int32_t> bulk_resolved;
    write_bulk_blocks(bulk_sub, locked_blocks, opts.max_json_bytes, deadline, bulk_st, bulk_resolved);
    bulk_sub.commit();
    add_stats(st, bulk_st);
    resolved_seqnos.insert(resolved_seqnos.end(), bulk_resolved.begin(), bulk_resolved.end());
  } catch (const BudgetExpired &) {
    budget_exceeded = true;
    log_budget("bulk write", locked_blocks.size(), locked_blocks.front().mc_seqno);
  } catch (...) {
    const auto reason = classifier_failure_reason(std::current_exception(),
                                                  "bulk_rejected: ", "bulk_failed: ");
    LOG(WARNING) << "Bulk classification insert failed, falling back: " << reason;
    need_fallback = true;
  }

  if (need_fallback && !budget_exceeded) {
    std::vector<LiveBlockWrite> per_trace_blocks;
    if (locked_blocks.size() > 1) {
      for (std::size_t i = 0; i < locked_blocks.size(); ++i) {
        try {
          if (std::chrono::steady_clock::now() >= deadline) throw BudgetExpired{};
          pqxx::subtransaction block_bulk(txn, "classification_block");
          ClassifierWriterStats block_st;
          std::vector<std::int32_t> block_resolved;
          write_bulk_blocks(block_bulk, {locked_blocks[i]}, opts.max_json_bytes, deadline,
                            block_st, block_resolved);
          block_bulk.commit();
          add_stats(st, block_st);
          resolved_seqnos.insert(resolved_seqnos.end(), block_resolved.begin(), block_resolved.end());
        } catch (const BudgetExpired &) {
          budget_exceeded = true;
          log_budget("block fallback", locked_blocks.size() - i, locked_blocks[i].mc_seqno);
          break;
        } catch (...) {
          const auto reason = classifier_failure_reason(std::current_exception(),
                                                        "block_bulk_rejected: ", "block_bulk_failed: ");
          LOG(WARNING) << "Block bulk classification failed, falling back to per-trace: seqno="
                       << locked_blocks[i].mc_seqno << " " << reason;
          per_trace_blocks.push_back(locked_blocks[i]);
        }
      }
    } else {
      per_trace_blocks = locked_blocks;
    }

    if (!budget_exceeded) {
      for (std::size_t i = 0; i < per_trace_blocks.size(); ++i) {
        const auto &[seqno, bc] = per_trace_blocks[i];
        const auto before = st;
        try {
          if (std::chrono::steady_clock::now() >= deadline) throw BudgetExpired{};
          pqxx::subtransaction sub(txn, "classification");
          classify_live_write_impl(sub, seqno, *bc, st, deadline);
          sub.commit();
          resolved_seqnos.push_back(static_cast<std::int32_t>(seqno));
        } catch (const BudgetExpired &) {
          st = before;
          log_budget("trace fallback", per_trace_blocks.size() - i, seqno);
          break;
        } catch (...) {
          const auto reason = classifier_failure_reason(std::current_exception(),
                                                        "action_write_failed: ", "action_write_failed: ");
          LOG(ERROR) << "Classification write failed: seqno=" << seqno << " " << reason;
          st = before;
          record_block_issue(txn, seqno, reason);
          ++st.blocks_unmarked;
          resolved_seqnos.push_back(static_cast<std::int32_t>(seqno));
        }
      }
    }
  }

  // Clear pending rows only for blocks that committed a marker or specific issue here.
  if (!resolved_seqnos.empty()) {
    txn.exec(kDeletePendingBlocks, pqxx::params{resolved_seqnos});
  }
}

TaskWriteResult classify_task_replace(pqxx::dbtransaction &txn, const TaskWrite &w, ClassifierWriterStats &st) {
  classify_lock_blocks(txn, {w.mc_seqno});
  if (!w.whole_seqno && txn.exec(kHasMarker, pqxx::params{w.mc_seqno}).empty()) {
    return TaskWriteResult::ineligible;
  }
  if (!outcomes_allow_replacement(*w.bc)) return TaskWriteResult::ineligible;
  for (const auto &trace : w.bc->traces) {
    const auto ctx = row_context(trace.trace);
    txn.exec(kDeleteActions, pqxx::params{ctx.trace_id, w.mc_seqno});
    txn.exec(kDeleteAccounts, pqxx::params{ctx.trace_id, w.mc_seqno});
    if (!insert_trace(txn, trace, st)) {
      throw std::runtime_error("rescue rejected for trace " + ctx.trace_id);
    }
  }
  if (w.whole_seqno) {
    txn.exec(kDeleteIssues, pqxx::params{w.mc_seqno});
    st.blocks_written += txn.exec(kInsertMarker, pqxx::params{w.mc_seqno}).affected_rows();
  }
  txn.exec(kDeleteTasks, pqxx::params{w.task_ids});
  return TaskWriteResult::done;
}

}  // namespace mch
