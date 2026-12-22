#include "ReclassifyPostgres.h"

#include "ActionJson.h"
#include "td/utils/base64.h"

#include <map>
#include <utility>

namespace mch::tasks {
namespace {
void append_json(std::string &items, std::string_view value) {
  if (value.empty()) return;
  if (!items.empty() && items != "[") items.push_back(',');
  items += value;
}

PreparedTrace serialize(const TraceClassificationResult &result) {
  const auto &trace = result.trace;
  const auto ctx = row_context(trace);
  PreparedTrace rows{ctx.trace_id, static_cast<Seqno>(trace.mc_seqno_end)};
  auto add = [&](const Action &action) {
    append_json(rows.actions, action_row_json(action, ctx));
    if (action.accounts.empty()) return;
    auto links = action_account_rows_json(action, ctx);
    if (links.size() <= 2) throw std::runtime_error("missing_account_links");
    append_json(rows.accounts, std::string_view(links).substr(1, links.size() - 2));
  };

  if (result.skipped_payload_actions || !result.failure_reason.empty() || is_failure_outcome(result.outcome))
    throw std::runtime_error("classification_error trace=" + ctx.trace_id + " " +
                             (result.skipped_payload_actions ? "payload" : bounded_reason(result.failure_reason)));
  if (result.outcome == TraceOutcome::skipped_lone_tick_tock) {
    if (trace.nodes_ != 1) throw std::runtime_error("invalid_tick_tock");
    return rows;  // Empty replacement removes stale actions.
  }
  if (result.outcome == TraceOutcome::skipped_capped) {
    const auto &summary = result.capped_summary;
    if (!summary || summary->tx_count != trace.nodes_ || summary->accounts.empty())
      throw std::runtime_error("incomplete_capped_trace");
    Action action;
    action.action_id = ctx.trace_id;
    action.type = "unknown";
    action.start_lt = trace.start_lt;
    action.start_utime = trace.start_utime;
    action.end_lt = ctx.trace_end_lt;
    action.end_utime = ctx.trace_end_utime;
    action.mc_seqno_end = trace.mc_seqno_end;
    action.success = summary->success;
    action.accounts = summary->accounts;
    add(action);
  } else {
    if (result.outcome != TraceOutcome::classified || result.rows.empty())
      throw std::runtime_error("incomplete_classification");
    for (const auto &action : result.rows) add(action);
  }
  return rows;
}
}  // namespace

PreparedTarget prepare_replacement(Target &target, const BlockClassification &block) {
  if (target.trace && (target.inventory.size() != 1 ||
      td::base64_encode(target.inventory.front().trace_id.as_slice()) != *target.trace))
    throw std::runtime_error("scope_mismatch");

  // A block repair can include broken warmup tails at the scan
  // boundary. Only an exact, one-to-one match authorizes a replacement.
  std::map<td::Bits256, const TraceInventory *> expected;
  for (const auto &row : target.inventory) {
    if (row.mc_seqno_end != target.end || !expected.emplace(row.trace_id, &row).second)
      throw std::runtime_error("invalid_inventory");
  }
  PreparedTarget prepared{&target};
  prepared.traces.reserve(expected.size());
  for (const auto &result : block.traces) {
    const auto &trace = result.trace;
    auto it = expected.find(trace.trace_id);
    if (it == expected.end()) {
      if (target.trace || result.outcome != TraceOutcome::skipped_broken)
        throw std::runtime_error("unexpected_trace");
      continue;
    }
    const auto *row = std::exchange(it->second, nullptr);
    if (!row || trace.mc_seqno_end != target.end || trace.mc_seqno_start != row->mc_seqno_start ||
        trace.nodes_ != row->nodes)
      throw std::runtime_error("incomplete_classification");
    const auto &rows = prepared.traces.emplace_back(serialize(result));
    prepared.bytes += rows.actions.size() + rows.accounts.size();
  }
  if (prepared.traces.size() != expected.size()) throw std::runtime_error("incomplete_classification");
  return prepared;
}

namespace {
// All SQL below uses typed rows, including NULLs, payloads and nested fields.
// Scope is a list of pairs, never a Cartesian product of IDs and block numbers.
struct RowBatch {
  std::vector<std::string> ids;
  std::vector<std::uint32_t> ends;
  std::string actions{"["}, accounts{"["};

  void add(const PreparedTrace &trace) {
    ids.push_back(trace.id);
    ends.push_back(trace.end);
    append_json(actions, trace.actions);
    append_json(accounts, trace.accounts);
  }
  void finish() {
    actions.push_back(']');
    accounts.push_back(']');
  }
};

constexpr auto kSelected =
    "unnest($1::tonhash[], $2::integer[]) WITH ORDINALITY AS s(trace_id,trace_mc_seqno_end,ord)";

// Keep explicit predicates for partition pruning and index scans in both queries.
constexpr auto kScope =
    "a.trace_mc_seqno_end=ANY($2::integer[]) AND a.trace_id=ANY($1::tonhash[])";

// Only internal table names are passed here. Report one result per input
// pair even if the expected set is empty (e.g. a lone tick-tock).
// Equal counts per pair and no missing rows (including duplicates) imply equality.
std::string compare_sql(const std::string &table) {
  return "WITH selected AS MATERIALIZED (SELECT * FROM " + std::string(kSelected) + "), "
         "wanted AS MATERIALIZED (SELECT * FROM jsonb_populate_recordset(NULL::" + table + ",$3::jsonb)), "
         "actual AS MATERIALIZED (SELECT a.* FROM " + table + " a JOIN selected s USING(trace_id,trace_mc_seqno_end) "
         "WHERE " + kScope + "), "
         "missing AS (TABLE wanted EXCEPT ALL TABLE actual), "
         "totals AS (SELECT trace_id,trace_mc_seqno_end,count(*) n FROM wanted GROUP BY 1,2), "
         "old AS (SELECT trace_id,trace_mc_seqno_end,count(*) old_n FROM actual GROUP BY 1,2) "
         "SELECT n IS DISTINCT FROM old_n OR m.trace_id IS NOT NULL,coalesce(old_n,0) "
         "FROM selected s "
         "LEFT JOIN totals USING(trace_id,trace_mc_seqno_end) LEFT JOIN old USING(trace_id,trace_mc_seqno_end) "
         "LEFT JOIN (SELECT DISTINCT trace_id,trace_mc_seqno_end FROM missing) m USING(trace_id,trace_mc_seqno_end) "
         "ORDER BY s.ord";
}

std::string delete_sql(const std::string &table) {
  return "DELETE FROM " + table + " a USING " + kSelected +
         " WHERE a.trace_id=s.trace_id AND a.trace_mc_seqno_end=s.trace_mc_seqno_end "
         "AND " + kScope;
}

std::string insert_sql(const std::string &table) {
  return "WITH wanted AS MATERIALIZED (SELECT * FROM jsonb_populate_recordset(NULL::" + table + ",$1::jsonb)), "
         "inserted AS (INSERT INTO " + table + " TABLE wanted RETURNING *) "
         "SELECT count(*)=jsonb_array_length($1::jsonb) AND NOT EXISTS (TABLE wanted EXCEPT ALL TABLE inserted) "
         "FROM inserted";
}
}  // namespace

std::size_t Database::replace(pqxx::dbtransaction &txn, std::span<const PreparedTarget> batch) {
  static const auto compare_actions = compare_sql("actions"), compare_links = compare_sql("action_accounts");
  static const auto delete_actions = delete_sql("actions"), delete_links = delete_sql("action_accounts");
  static const auto insert_actions = insert_sql("actions"), insert_links = insert_sql("action_accounts");
  RowBatch all;
  for (const auto &item : batch)
    for (const auto &trace : item.traces) all.add(trace);
  if (all.ids.empty()) return 0;
  all.finish();
  const auto actions = txn.exec(compare_actions, pqxx::params{all.ids, all.ends, all.actions});
  const auto links = txn.exec(compare_links, pqxx::params{all.ids, all.ends, all.accounts});
  if (actions.size() != all.ids.size() || links.size() != all.ids.size())
    throw ReplacementError("comparison_scope_mismatch");

  RowBatch changed;
  std::uint64_t old_actions = 0, old_links = 0;
  std::size_t i = 0;
  for (const auto &item : batch) {
    for (const auto &trace : item.traces) {
      const auto [actions_changed, previous_rows] = actions[i].as<bool, std::uint64_t>();
      const auto [links_changed, previous_links] = links[i].as<bool, std::uint64_t>();
      if (actions_changed || links_changed) {
        old_actions += previous_rows;
        old_links += previous_links;
        changed.add(trace);
      }
      ++i;
    }
  }
  if (changed.ids.empty()) return 0;
  changed.finish();
  if (txn.exec(delete_links, pqxx::params{changed.ids, changed.ends}).affected_rows() != old_links ||
      txn.exec(delete_actions, pqxx::params{changed.ids, changed.ends}).affected_rows() != old_actions)
    throw ReplacementError("incomplete_delete");
  if (!txn.query_value<bool>(insert_actions, pqxx::params{changed.actions}))
    throw ReplacementError("action_write_mismatch");
  if (!txn.query_value<bool>(insert_links, pqxx::params{changed.accounts}))
    throw ReplacementError("account_write_mismatch");
  return changed.ids.size();
}

}  // namespace mch::tasks
