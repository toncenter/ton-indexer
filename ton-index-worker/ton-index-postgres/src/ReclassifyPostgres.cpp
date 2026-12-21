#include "ReclassifyPostgres.h"

#include "PartitionManagerPostgres.h"
#include "version.h"

#include <algorithm>
#include <map>
#include <unordered_map>

namespace mch::tasks {
namespace {
using Bounds = std::pair<Seqno, Seqno>;

void configure(pqxx::connection &c) {
  pqxx::nontransaction session(c);
  session.exec("SET search_path = pg_catalog, public");
  session.exec("SET statement_timeout = '30s'");
  session.exec("SET lock_timeout = '2s'");
  // A cold commit must survive a crash once its task has been removed on hot.
  if (session.query_value<std::string>("SHOW synchronous_commit") == "off")
    session.exec("SET synchronous_commit = on");
  const auto [a, b, d] = session.query1<int, int, int>("SELECT major,minor,patch FROM ton_db_version");
  if (!(Version{a, b, d} == latest_version))
    throw std::invalid_argument("schema version must be " + latest_version.str());
  if (session.query_value<bool>("SELECT pg_is_in_recovery()"))
    throw std::invalid_argument("expected primary PostgreSQL");
}

TraceInventory inventory(const pqxx::row &row) {
  auto id = decode_trace_id(row[0].as<std::string>());
  // Keep bad rows visible to valid() and to the locked inventory recheck.
  // Dropping one would make an incomplete selection look complete.
  if (!id) return {td::Bits256::zero(), 0, 0, 0};
  auto positive = [&](int i) -> Seqno {
    const auto value = row[i].as<std::int64_t>(0);
    return value > 0 && value <= UINT32_MAX ? static_cast<Seqno>(value) : 0;
  };
  return {*id, positive(1), positive(2), positive(3)};
}

bool valid(const TraceInventory &t) {
  return t.mc_seqno_start && t.mc_seqno_start <= t.mc_seqno_end && t.mc_seqno_end < INT32_MAX && t.nodes;
}

using Metadata = std::unordered_map<std::string, std::vector<TraceInventory>>;
Metadata lookup(pqxx::transaction_base &tx, const std::vector<std::string> &ids) {
  Metadata found;
  for (const auto &row : tx.exec("SELECT trace_id,mc_seqno_start,mc_seqno_end,nodes_ FROM traces "
                                 "WHERE trace_id = ANY($1::tonhash[]) AND state = 'complete'",
                                 pqxx::params{ids}))
    found[row[0].as<std::string>()].push_back(inventory(row));
  return found;
}

struct Block {
  std::string hash;
  bool marked{}, pending{};
  std::vector<TraceInventory> traces;
};

std::map<Seqno, Block> read_blocks(pqxx::transaction_base &tx, const std::vector<Seqno> &ids, bool include_traces,
                                   int network) {
  std::map<Seqno, Block> blocks;
  for (const auto &row :
       tx.exec("SELECT b.seqno,b.root_hash,b.global_id,m.mc_seqno IS NOT NULL, "
               "EXISTS (SELECT 1 FROM _classifier_block_issues i WHERE i.mc_seqno=b.seqno "
               "AND reason='live_write_pending' AND created_at > (statement_timestamp() AT TIME ZONE 'UTC') - "
               "($2::bigint * interval '1 second')) "
               "FROM blocks b LEFT JOIN _blocks_classified m ON m.mc_seqno=b.seqno "
               "WHERE b.workchain=-1 AND b.mc_block_seqno=ANY($1::int[]) AND b.seqno=b.mc_block_seqno",
               pqxx::params{ids, kPendingBlockMaxAge.count()})) {
    if (row[1].is_null() || row[2].is_null()) continue;
    if (row[2].as<int>() != network) throw std::invalid_argument("PostgreSQL network mismatch");
    if (!blocks.emplace(row[0].as<Seqno>(), Block{row[1].as<std::string>(), row[3].as<bool>(), row[4].as<bool>()})
             .second)
      throw std::runtime_error("ambiguous MC block");
  }
  if (include_traces) {
    for (const auto &row : tx.exec("SELECT trace_id,mc_seqno_start,mc_seqno_end,nodes_ FROM traces "
                                   "WHERE mc_seqno_end = ANY($1::int[]) AND state='complete' "
                                   "ORDER BY mc_seqno_end,trace_id",
                                   pqxx::params{ids})) {
      auto it = blocks.find(row[2].as<Seqno>());
      if (it != blocks.end()) it->second.traces.push_back(inventory(row));
    }
  }
  return blocks;
}

Seqno frontier(pqxx::transaction_base &tx, bool archive, const Config &config) {
  if (archive) return UINT32_MAX;  // read_blocks still requires the actual imported block.
  auto rows = tx.exec("SELECT finalized_mc_seqno FROM _ton_indexer_progress WHERE id=1");
  if (rows.empty() && config.no_leader)
    return tx.query_value<Seqno>("SELECT coalesce(max(seqno),0) FROM blocks WHERE workchain=-1");
  if (rows.size() != 1 || rows[0][0].is_null()) throw std::runtime_error("missing live frontier");
  auto end = rows[0][0].as<Seqno>();
  return end - std::min(end, config.live_margin);
}

void eligible(const Target &t, const Block &b, Bounds bounds, Seqno finalized, bool archive) {
  if (t.end < bounds.first || t.end > bounds.second) throw Deferred("no_partition");
  if (t.end > finalized) throw Deferred("inside_live_window");
  if (!archive && !b.marked) {
    if (b.pending) throw Deferred("live_write_pending", Deferred::Scope::block);
    if (t.trace) throw Deferred("missing_block_marker");
  }
}
}  // namespace

Database::Database(const Config &config) : config_(config), primary_(config.primary) {
  configure(primary_);
  if (!config.cold.empty()) {
    cold_ = std::make_unique<pqxx::connection>(config.cold);
    configure(*cold_);
  }
}

// Resolve a block selection in short transactions before publishing the queue.
std::vector<TraceInventory> Database::expand(std::vector<Seqno> ends) {
  std::vector<TraceInventory> rows;
  auto load = [&](pqxx::connection &db) {
    pqxx::read_transaction tx(db);
    auto blocks = read_blocks(tx, ends, true, config_.testnet ? -3 : -239);
    std::erase_if(ends, [&](Seqno k) { return blocks.contains(k); });
    for (const auto &[k, block] : blocks) {
      for (const auto &row : block.traces) {
        if (!valid(row)) throw std::runtime_error("invalid trace inventory in block " + std::to_string(k));
        rows.push_back(row);
      }
    }
  };
  load(primary_);
  if (!ends.empty() && cold_) load(*cold_);
  if (!ends.empty()) throw std::runtime_error("missing block " + std::to_string(ends.front()));
  return rows;
}

void Database::resolve(std::span<Target> targets) {
  // Query cold only for IDs absent on hot. The destination inventory is
  // checked again under the write lock regardless of where we found it.
  std::vector<std::string> ids;
  for (const auto &t : targets)
    if (t.trace && t.reason.empty()) ids.push_back(*t.trace);
  if (ids.empty()) return;
  auto load = [&](pqxx::connection &db, bool cold) {
    pqxx::read_transaction tx(db);
    auto found = lookup(tx, ids);
    ids.clear();
    for (auto &t : targets) {
      if (!t.trace || !t.reason.empty() || t.end) continue;
      auto it = found.find(*t.trace);
      if (it == found.end()) {
        if (!cold && cold_) ids.push_back(*t.trace);
        else t.reason = "missing_metadata";
      } else if (it->second.size() != 1) {
        t.reason = "ambiguous_trace";
      } else if (!valid(it->second.front())) {
        t.reason = "invalid_metadata";
      } else {
        t.route = cold ? Route::cold : Route::hot;
        t.end = it->second.front().mc_seqno_end;
        t.inventory = std::move(it->second);
      }
    }
  };
  load(primary_, false);
  if (!ids.empty()) load(*cold_, true);
}

void Database::inspect(std::span<Target> targets) {
  if (targets.empty()) return;
  // A hot partition can start before the very first imported block.
  // Route repairs by block presence and traces by their resolved metadata.
  inspect_route(targets, Route::hot, primary_);
  if (cold_) inspect_route(targets, Route::cold, *cold_);
}

void Database::inspect_route(std::span<Target> targets, Route route, pqxx::connection &db) {
  std::vector<Seqno> ids;
  for (const auto &t : targets)
    if (t.reason.empty() && t.route == route) ids.push_back(t.end);
  if (ids.empty()) return;

  const bool archive = route == Route::cold;
  pqxx::read_transaction tx(db);
  const auto bounds = PartitionManagerPostgres::classification_bounds(tx, cold_ && route == Route::hot);
  const auto finalized = frontier(tx, archive, config_);
  auto blocks = read_blocks(tx, ids, !targets.front().trace, config_.testnet ? -3 : -239);
  for (auto &t : targets) {
    if (!t.reason.empty() || t.route != route) continue;
    auto it = blocks.find(t.end);
    if (it == blocks.end()) {
      if (cold_ && !archive && !t.trace) t.route = Route::cold;
      else t.reason = "missing_block";
      continue;
    }
    auto &block = it->second;
    t.root_hash = block.hash;
    if (!t.trace) t.inventory = std::move(block.traces);
    if (!std::all_of(t.inventory.begin(), t.inventory.end(), valid)) {
      t.reason = "invalid_inventory";
      continue;
    }
    try {
      eligible(t, block, bounds, finalized, archive);
    } catch (const Deferred &e) {
      t.reason = e.what();
    }
  }
}

std::size_t Database::write(std::span<const PreparedTarget> batch, const std::string &claim) {
  const Target &first = *batch.front().target;
  const auto route = first.route;
  std::vector<Seqno> ends;
  std::vector<std::string> ids;
  for (const auto &item : batch) {
    const auto &t = *item.target;
    if (t.route != route || bool(t.trace) != bool(first.trace))
      throw std::logic_error("inconsistent write batch");
    ends.push_back(t.end);
    if (t.trace) ids.push_back(*t.trace);
  }
  std::sort(ends.begin(), ends.end());
  ends.erase(std::unique(ends.begin(), ends.end()), ends.end());
  const bool archive = route == Route::cold;
  if (archive) {
    // A missing trace in a block still owned by hot is not permission to
    // edit the subscriber. Release hot relation locks before the cold write.
    pqxx::read_transaction hot(primary_);
    if (!hot.exec("SELECT 1 FROM blocks WHERE workchain=-1 AND mc_block_seqno=ANY($1::int[]) LIMIT 1",
                  pqxx::params{ends}).empty()) throw Deferred("hot_block_present");
  }
  auto transaction = begin_reclassification(route == Route::cold ? *cold_ : primary_, ends, archive);
  const auto bounds = PartitionManagerPostgres::classification_bounds(*transaction, cold_ && route == Route::hot);
  if (ends.front() < bounds.first || ends.back() > bounds.second) throw Deferred("route_changed");
  auto &tx = *transaction;
  const auto finalized = frontier(tx, archive, config_);
  auto blocks = read_blocks(tx, ends, !first.trace, config_.testnet ? -3 : -239);
  auto metadata = ids.empty() ? Metadata{} : lookup(tx, ids);
  for (const auto &item : batch) {
    const auto &t = *item.target;
    const auto block = blocks.find(t.end);
    if (block == blocks.end() || block->second.hash != t.root_hash) throw Deferred("block_changed");
    eligible(t, block->second, bounds, finalized, archive);
    const auto &actual = t.trace ? metadata[*t.trace] : block->second.traces;
    if (t.inventory != actual) throw Deferred("inventory_changed");
  }
  auto changed = replace(tx, batch);
  std::vector<std::int32_t> tasks;
  for (const auto &item : batch) {
    const auto &t = *item.target;
    if (!t.trace) {
      tx.exec("DELETE FROM _classifier_block_issues WHERE mc_seqno=$1", pqxx::params{t.end});
      tx.exec("INSERT INTO _blocks_classified(mc_seqno) VALUES($1) ON CONFLICT DO NOTHING", pqxx::params{t.end});
    }
    tasks.insert(tasks.end(), t.task_ids.begin(), t.task_ids.end());
  }
  auto acknowledge = [&](pqxx::work &queue) {
    auto deleted = queue.exec("DELETE FROM _classifier_tasks WHERE id=ANY($1) AND claimed_at=$2",
                              pqxx::params{tasks, claim});
    if (deleted.affected_rows() != tasks.size()) throw Deferred("claim_lost");
  };
  if (archive) {
    // Validate ownership before committing cold. If the second commit fails,
    // a later claim compares the already written rows and skips them.
    pqxx::work queue(primary_);
    acknowledge(queue);
    tx.commit();
    queue.commit();
  } else {
    acknowledge(tx);
    tx.commit();
  }
  return changed;
}
}  // namespace mch::tasks
