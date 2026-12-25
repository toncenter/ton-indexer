#include "ReclassifyPostgres.h"

#include "td/utils/base64.h"

#include <map>
#include <utility>

namespace mch::tasks {
namespace {
PreparedTrace serialize(const TraceClassificationResult &result, ActionOids oids) {
  const auto &trace = result.trace;
  PreparedTrace rows{td::base64_encode(trace.trace_id.as_slice()), static_cast<Seqno>(trace.mc_seqno_end)};
  if (result.skipped_payload_actions || !result.failure_reason.empty() || is_failure_outcome(result.outcome))
    throw std::runtime_error("classification_error trace=" + rows.id + " " +
                             (result.skipped_payload_actions ? "payload" : bounded_reason(result.failure_reason)));
  if (result.outcome == TraceOutcome::skipped_lone_tick_tock) {
    if (trace.nodes_ != 1) throw std::runtime_error("invalid_tick_tock");
    return rows;  // Empty replacement removes stale actions.
  }
  if (result.outcome == TraceOutcome::skipped_capped) {
    const auto &summary = result.capped_summary;
    if (!summary || summary->tx_count != trace.nodes_ || summary->accounts.empty())
      throw std::runtime_error("incomplete_capped_trace");
    rows.data = encode_capped(trace, *summary, oids);
  } else {
    if (result.outcome != TraceOutcome::classified || result.rows.empty())
      throw std::runtime_error("incomplete_classification");
    rows.data = encode_actions(trace, result.rows, oids);
  }
  return rows;
}
}  // namespace

PreparedTarget Database::prepare_replacement(Target &target, const BlockClassification &block) const {
  const auto oids = (target.route == Route::cold ? *cold_ : primary_).oids;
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
    const auto &rows = prepared.traces.emplace_back(serialize(result, oids));
    prepared.bytes += rows.data.size();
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

  void add(const PreparedTrace &trace) {
    ids.push_back(trace.id);
    ends.push_back(trace.end);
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
         "wanted AS MATERIALIZED (TABLE pg_temp.stage_" + table + "), "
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
  return "WITH wanted AS MATERIALIZED (SELECT a.* FROM pg_temp.stage_" + table + " a JOIN " + kSelected +
         " USING(trace_id,trace_mc_seqno_end)), "
         "inserted AS (INSERT INTO " + table + " TABLE wanted RETURNING *) "
         "SELECT count(*)=(SELECT count(*) FROM wanted) AND NOT EXISTS (TABLE wanted EXCEPT ALL TABLE inserted) "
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
  const auto actions = txn.exec(compare_actions, pqxx::params{all.ids, all.ends});
  const auto links = txn.exec(compare_links, pqxx::params{all.ids, all.ends});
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
  if (txn.exec(delete_links, pqxx::params{changed.ids, changed.ends}).affected_rows() != old_links ||
      txn.exec(delete_actions, pqxx::params{changed.ids, changed.ends}).affected_rows() != old_actions)
    throw ReplacementError("incomplete_delete");
  if (!txn.query_value<bool>(insert_actions, pqxx::params{changed.ids, changed.ends}))
    throw ReplacementError("action_write_mismatch");
  if (!txn.query_value<bool>(insert_links, pqxx::params{changed.ids, changed.ends}))
    throw ReplacementError("account_write_mismatch");
  return changed.ids.size();
}

}  // namespace mch::tasks
