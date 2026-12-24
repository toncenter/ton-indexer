#include "PartitionManagerPostgres.h"
#include "Storage.h"

#include "td/utils/logging.h"

#include <pqxx/pqxx>

#include <algorithm>
#include <array>
#include <limits>
#include <map>
#include <span>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

namespace {

struct TableSpec {
  std::string_view name;
  std::string_view partition_key;
  bool align_range_end = false;
};

struct PartitionRange {
  std::uint64_t start;
  std::uint64_t end;
};

struct PartitionToDrop {
  std::string name;
  PartitionRange range;
};

constexpr std::size_t kMaxDropRanges = 16;
constexpr int partition_manager_lock_namespace = 0x544f4e;  // "TON"
constexpr int partition_manager_lock_id = 0x50415254;        // "PART"

constexpr std::array<TableSpec, 16> history_tables{{
    {"blocks", "mc_block_seqno"},
    {"shard_state", "mc_seqno"},
    {"transactions", "mc_block_seqno"},
    {"messages", "mc_seqno"},
    {"message_contents_hot", "mc_seqno"},
    {"jetton_transfers", "mc_seqno"},
    {"jetton_burns", "mc_seqno"},
    {"nft_transfers", "mc_seqno"},
    {"nominator_pool_events", "mc_seqno"},
    {"nominator_pool_validator_events", "mc_seqno"},
    {"validator_events", "mc_seqno"},
    {"jetton_wallet_states", "mc_seqno", true},
    {"nft_item_states", "mc_seqno", true},
    {"traces", "mc_seqno_end"},
    {"actions", "trace_mc_seqno_end"},
    {"action_accounts", "trace_mc_seqno_end"},
}};

bool is_hot(pqxx::work& txn) {
  const auto role = storage::read_role(txn);
  if (role == storage::Role::State) {
    throw std::runtime_error("History partition management requires a history database");
  }
  return role == storage::Role::Hot;
}

std::string qualified_name(std::string_view name) {
  return "public." + std::string{name};
}

std::string partition_name(std::string_view table_name, std::uint64_t start, std::uint64_t end) {
  return std::string{table_name} + "_p_" + std::to_string(start) + "_" + std::to_string(end);
}

std::string default_partition_name(std::string_view table_name) {
  return std::string{table_name} + "_default";
}

std::optional<std::pair<std::uint64_t, std::uint64_t>> parse_partition_name(
    std::string_view table_name, const std::string& partition_name) {
  const auto prefix = std::string{table_name} + "_p_";
  if (partition_name.rfind(prefix, 0) != 0) {
    return std::nullopt;
  }

  const auto range = partition_name.substr(prefix.size());
  const auto split = range.find('_');
  if (split == std::string::npos || split == 0 || split + 1 >= range.size()) {
    return std::nullopt;
  }

  try {
    std::size_t start_parsed = 0;
    std::size_t end_parsed = 0;
    const auto start_raw = range.substr(0, split);
    const auto end_raw = range.substr(split + 1);
    auto start = std::stoull(start_raw, &start_parsed);
    auto end = std::stoull(end_raw, &end_parsed);
    if (start_parsed != start_raw.size() || end_parsed != end_raw.size()) {
      return std::nullopt;
    }
    if (end <= start) {
      return std::nullopt;
    }
    return std::make_pair(start, end);
  } catch (...) {
    return std::nullopt;
  }
}

std::vector<PartitionRange> get_existing_partition_ranges(const std::unordered_set<std::string>& existing,
                                                          std::string_view table_name) {
  std::vector<PartitionRange> ranges;
  for (const auto& name : existing) {
    auto range = parse_partition_name(table_name, name);
    if (!range.has_value()) {
      continue;
    }
    ranges.push_back({range->first, range->second});
  }
  std::sort(ranges.begin(), ranges.end(), [](const auto& lhs, const auto& rhs) {
    return std::tie(lhs.start, lhs.end) < std::tie(rhs.start, rhs.end);
  });
  return ranges;
}

std::uint64_t skip_existing_covered_ranges(const std::vector<PartitionRange>& existing_ranges,
                                           std::uint64_t start) {
  auto next_start = start;
  for (const auto& range : existing_ranges) {
    if (range.end <= next_start) {
      continue;
    }
    if (range.start > next_start) {
      break;
    }
    next_start = range.end;
  }
  return next_start;
}

std::optional<PartitionRange> find_overlapping_range(const std::vector<PartitionRange>& existing_ranges,
                                                     std::uint64_t start, std::uint64_t end) {
  for (const auto& range : existing_ranges) {
    if (range.end <= start) {
      continue;
    }
    if (range.start >= end) {
      break;
    }
    return range;
  }
  return std::nullopt;
}

bool default_partition_has_rows_in_range(pqxx::work& txn, const TableSpec& table,
                                         const std::unordered_set<std::string>& existing,
                                         std::uint64_t start, std::uint64_t end) {
  const auto default_name = default_partition_name(table.name);
  if (existing.count(default_name) == 0) {
    return false;
  }

  std::stringstream query;
  query << "SELECT EXISTS (SELECT 1 FROM " << qualified_name(default_name)
        << " WHERE " << table.partition_key << " >= $1"
        << " AND " << table.partition_key << " < $2 LIMIT 1)";
  auto rows = txn.exec(query.str(), pqxx::params{start, end});
  return rows[0][0].as<bool>();
}

using PartitionNames = std::map<std::string, std::unordered_set<std::string>>;

// A single catalog snapshot per lock acquisition, including tables with no children.
PartitionNames get_existing_partitions(pqxx::work& txn, std::span<const TableSpec> tables) {
  PartitionNames result;
  std::vector<std::string> names;
  for (const auto& table : tables) {
    names.emplace_back(table.name);
    result.try_emplace(names.back());
  }
  auto rows = txn.exec(R"SQL(
    SELECT parent.relname, child.relname
    FROM pg_inherits
      JOIN pg_class parent ON parent.oid = pg_inherits.inhparent
      JOIN pg_class child ON child.oid = pg_inherits.inhrelid
    WHERE parent.relnamespace = 'public'::regnamespace
      AND child.relnamespace = 'public'::regnamespace
      AND parent.relname = ANY($1::name[])
  )SQL", pqxx::params{names});
  for (const auto& row : rows) result.at(row[0].as<std::string>()).insert(row[1].as<std::string>());
  return result;
}

void acquire_partition_manager_lock(pqxx::work& txn) {
  auto result = txn.exec(
      "SELECT pg_advisory_xact_lock($1::integer, $2::integer)",
      pqxx::params{partition_manager_lock_namespace, partition_manager_lock_id});
  if (result.empty()) {
    throw std::runtime_error("Failed to acquire Postgres partition manager advisory lock");
  }
}

bool try_acquire_partition_manager_lock(pqxx::work& txn) {
  auto [locked] = txn.exec(
      "SELECT pg_try_advisory_xact_lock($1::integer, $2::integer)",
      pqxx::params{partition_manager_lock_namespace, partition_manager_lock_id}).one_row().as<bool>();
  return locked;
}

}  // namespace

bool PartitionManagerPostgres::try_lock_classification_partitions(pqxx::transaction_base &txn) {
  return txn.query_value<bool>("SELECT pg_try_advisory_xact_lock_shared($1::integer, $2::integer)",
                               pqxx::params{partition_manager_lock_namespace, partition_manager_lock_id});
}

std::pair<std::uint32_t, std::uint32_t> PartitionManagerPostgres::classification_bounds(
    pqxx::transaction_base &txn, bool require_numbered) {
  // A default partition on hot must never absorb an expired block.
  const auto rows = txn.exec(R"SQL(
    SELECT p.relname, c.relname, pg_get_expr(c.relpartbound, c.oid)
    FROM pg_inherits i JOIN pg_class p ON i.inhparent = p.oid JOIN pg_class c ON i.inhrelid = c.oid
    WHERE p.relnamespace = 'public'::regnamespace
      AND p.relname IN ('traces','actions','action_accounts')
  )SQL");
  using Bounds = std::pair<std::uint32_t, std::uint32_t>;
  std::optional<Bounds> common;
  for (const auto *table : {"traces", "actions", "action_accounts"}) {
    bool has_default = false;
    std::vector<std::pair<std::uint64_t, std::uint64_t>> ranges;
    for (const auto &row : rows) {
      if (row[0].as<std::string>() != table) continue;
      const auto expr = row[2].as<std::string>();
      if (expr == "DEFAULT") {
        has_default = true;
        continue;
      }
      const auto range = parse_partition_name(table, row[1].as<std::string>());
      if (!range || expr != "FOR VALUES FROM (" + std::to_string(range->first) + ") TO (" +
                             std::to_string(range->second) + ")")
        throw std::runtime_error("unrecognized classification partition");
      ranges.push_back(*range);
    }
    Bounds bounds{1, UINT32_MAX};
    if (ranges.empty()) {
      if (!has_default || require_numbered) throw std::runtime_error("missing classification partitions");
    } else {
      std::sort(ranges.begin(), ranges.end());
      for (std::size_t i = 1; i < ranges.size(); ++i)
        if (ranges[i-1].second != ranges[i].first) throw std::runtime_error("classification partition gap");
      if (ranges.back().second > UINT32_MAX) throw std::runtime_error("invalid classification partition");
      bounds = {ranges.front().first, ranges.back().second - 1};
    }
    if (common && *common != bounds) throw std::runtime_error("classification partition coverage differs");
    common = bounds;
  }
  return *common;
}

void PartitionManagerPostgres::ensure_partitions(pqxx::connection& c, std::uint32_t min_seqno,
                                                 std::uint32_t max_seqno) const {
  if (!config_.enabled) {
    return;
  }
  if (config_.partition_size_mc_seqnos == 0) {
    throw std::runtime_error("Postgres partition size must be greater than zero");
  }

  const std::uint64_t partition_size = config_.partition_size_mc_seqnos;
  const std::uint64_t first_start = (static_cast<std::uint64_t>(min_seqno) / partition_size) * partition_size;
  const std::uint64_t last_batch_start = (static_cast<std::uint64_t>(max_seqno) / partition_size) * partition_size;
  const auto max_safe_start =
      ((std::numeric_limits<std::uint64_t>::max() - partition_size) / partition_size) * partition_size;
  const auto available_future_partitions = (max_safe_start - last_batch_start) / partition_size;
  const auto future_partitions = std::min<std::uint64_t>(config_.precreate_count, available_future_partitions);
  const std::uint64_t last_start = last_batch_start + partition_size * future_partitions;

  // Live batches normally need no DDL. Check coverage alongside active
  // reclassifications, while excluding retention. Never upgrade a shared
  // lock in place: concurrent creators could deadlock on each other.
  {
    pqxx::work probe(c);
    if (try_lock_classification_partitions(probe)) {
      const bool hot = is_hot(probe);
      const auto partitions = get_existing_partitions(probe, history_tables);
      if (std::ranges::all_of(partitions, [&](const auto& entry) {
            if (!hot && entry.first == "message_contents_hot") return true;
            auto ranges = get_existing_partition_ranges(entry.second, entry.first);
            return skip_existing_covered_ranges(ranges, first_start) >= last_start + partition_size;
          })) {
        probe.commit();
        return;
      }
    }
  }

  // Another manager could have changed the layout since the probe.
  pqxx::work txn(c);
  acquire_partition_manager_lock(txn);

  std::stringstream query;
  std::size_t created_count = 0;
  std::size_t skipped_count = 0;
  const bool hot = is_hot(txn);
  const auto partitions = get_existing_partitions(txn, history_tables);
  for (const auto& table : history_tables) {
    if (!hot && table.name == "message_contents_hot") continue;
    const auto& existing = partitions.at(std::string(table.name));
    auto existing_ranges = get_existing_partition_ranges(existing, table.name);
    auto start = skip_existing_covered_ranges(existing_ranges, first_start);
    const auto target_end = last_start + partition_size;
    if (start > first_start) {
      skipped_count += (std::min(start, target_end) - first_start + partition_size - 1) / partition_size;
    }
    while (start < target_end) {
      if (std::numeric_limits<std::uint64_t>::max() - start < partition_size) {
        break;
      }
      // A converted 1.3.2 heap ends at max(mc_seqno)+1, possibly mid-window.
      // Fill the rest of that window, even if the next full one already exists.
      const auto end = start + partition_size - (table.align_range_end ? start % partition_size : 0);
      const auto name = partition_name(table.name, start, end);
      if (existing.count(name) != 0) {
        start = end;
        continue;
      }
      auto overlapping_range = find_overlapping_range(existing_ranges, start, end);
      if (overlapping_range.has_value()) {
        start = overlapping_range->end;
        ++skipped_count;
        continue;
      }
      if (default_partition_has_rows_in_range(txn, table, existing, start, end)) {
        std::stringstream error;
        error << "Cannot create Postgres history partition " << name << " for " << table.name
              << " seqno range [" << start << ", " << end << "): " << default_partition_name(table.name)
              << " contains rows in that range. Migrate or detach the default partition before enabling "
                 "--pg-manage-partitions.";
        throw std::runtime_error(error.str());
      }
      query << "CREATE TABLE IF NOT EXISTS " << qualified_name(name)
            << " PARTITION OF " << qualified_name(table.name)
            << " FOR VALUES FROM (" << start << ") TO (" << end << ");\n";
      ++created_count;
      start = end;
    }
  }

  if (created_count > 0) {
    const auto last_end = last_start + partition_size;
    LOG(INFO) << "Creating " << created_count << " Postgres history partitions for seqno range ["
              << first_start << ", " << last_end << ")";
    txn.exec(query.str()).no_rows();
  }
  if (skipped_count > 0) {
    LOG(INFO) << "Skipped " << skipped_count << " already covered Postgres history partition ranges";
  }
  txn.commit();
}

namespace {

// Startup maintenance may run under the partition lock while the writer lease is idle.
std::uint64_t maintenance_frontier(pqxx::work& txn, const std::string& worker) {
  auto progress = txn.exec(R"SQL(
    SELECT finalized_mc_seqno FROM _ton_indexer_progress JOIN _ton_indexer_leader USING (id)
    WHERE id = 1 AND (leader_worker_id = $1 OR last_heartbeat < clock_timestamp() - interval '20 seconds')
  )SQL", pqxx::params{worker});
  return progress.empty() ? 0 : progress[0][0].as<std::uint64_t>();
}

bool publish_split(pqxx::work& txn, std::uint64_t boundary) {
  auto previous = txn.exec("SELECT seqno FROM _ton_hot_cold_split WHERE id = 1");
  if (!previous.empty() && previous[0][0].as<std::uint64_t>() >= boundary) return true;

  // Preserve maxima from partitions that have already been dropped.
  auto rows = txn.exec(R"SQL(
    INSERT INTO _ton_hot_cold_split AS s (id, lt, seqno, utime)
    SELECT 1, max(end_lt), $1::bigint, max(gen_utime)
    FROM blocks WHERE mc_block_seqno < $1
    HAVING max(end_lt) IS NOT NULL AND max(gen_utime) IS NOT NULL
    ON CONFLICT (id) DO UPDATE SET
      lt = greatest(s.lt, excluded.lt), seqno = excluded.seqno, utime = greatest(s.utime, excluded.utime)
    RETURNING seqno
  )SQL", pqxx::params{boundary});
  if (rows.empty()) return false;
  LOG(INFO) << "Publishing hot/cold split at MC " << boundary;
  return true;
}

void drop_old_partitions(pqxx::work& txn, std::uint64_t drop_before) {
  std::stringstream query;
  std::size_t dropped_count = 0;
  const auto partitions = get_existing_partitions(txn, history_tables);
  for (const auto& table : history_tables) {
    const auto& existing = partitions.at(std::string(table.name));
    std::vector<PartitionToDrop> partitions_to_drop;
    for (const auto& name : existing) {
      auto range = parse_partition_name(table.name, name);
      if (!range.has_value()) {
        continue;
      }
      if (range->second > drop_before) {
        continue;
      }
      partitions_to_drop.push_back({
          .name = name,
          .range = {.start = range->first, .end = range->second},
      });
    }
    std::sort(partitions_to_drop.begin(), partitions_to_drop.end(), [](const auto& lhs, const auto& rhs) {
      return std::tie(lhs.range.start, lhs.range.end, lhs.name) < std::tie(rhs.range.start, rhs.range.end, rhs.name);
    });
    for (const auto& partition : partitions_to_drop) {
      query << "DROP TABLE IF EXISTS " << qualified_name(partition.name) << ";\n";
      ++dropped_count;
    }
  }

  if (dropped_count > 0) {
    LOG(WARNING) << "Dropping " << dropped_count << " old Postgres history partitions before seqno " << drop_before;
    txn.exec(query.str()).no_rows();
  }
}

}  // namespace

bool PartitionManagerPostgres::maintain(pqxx::connection& c, const std::string& worker) const {
  if (!config_.enabled || !config_.retention_mc_seqnos) return true;

  pqxx::work txn(c);
  txn.exec("SET LOCAL lock_timeout = '250ms'").no_rows();
  if (!is_hot(txn)) return true;
  if (!try_acquire_partition_manager_lock(txn)) return false;
  const auto finalized = maintenance_frontier(txn, worker);
  if (finalized <= config_.retention_mc_seqnos) return true;

  const auto cursor = finalized - config_.retention_mc_seqnos;
  const auto ranges = get_existing_partition_ranges(get_existing_partitions(txn, history_tables).at("traces"), "traces");
  if (ranges.empty()) return true;

  // A restart or a closed history gap can retire several partitions in one pass.
  auto base = ranges.front().start;
  for (const auto& range : ranges) {
    if (range.end > cursor + config_.before_drop_split_guard) break;
    base = range.end;
  }
  const auto split = std::min(base + config_.trace_split_safe_guard, finalized + 1);
  if (!publish_split(txn, split)) return true;
  txn.commit();

  if (split <= config_.trace_split_safe_guard) return true;
  const auto cutoff = std::min(cursor, split - config_.trace_split_safe_guard);
  if (ranges.front().end > cutoff) return true;

  // Readers must be able to see the new split before DROP takes any table locks.
  pqxx::work drop(c);
  drop.exec("SET LOCAL lock_timeout = '250ms'").no_rows();
  if (!try_acquire_partition_manager_lock(drop)) return false;
  if (maintenance_frontier(drop, worker) < finalized) return true;
  const bool more = ranges.size() > kMaxDropRanges && ranges[kMaxDropRanges].end <= cutoff;
  drop_old_partitions(drop, more ? ranges[kMaxDropRanges - 1].end : cutoff);
  drop.commit();
  return !more;
}
