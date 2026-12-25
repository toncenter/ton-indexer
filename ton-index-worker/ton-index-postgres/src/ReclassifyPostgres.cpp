#include "ReclassifyPostgres.h"

#include "PartitionManagerPostgres.h"
#include "Storage.h"
#include "ClassifierWriter.h"

#include <random>
#include <thread>

#include <algorithm>
#include <cstdlib>
#include <map>
#include <unordered_map>

namespace mch::tasks {
namespace {
using Bounds = std::pair<Seqno, Seqno>;

pqxx::connection connect(const std::string &conninfo, PGconn *&raw) {
  pg::Connection conn(PQconnectdb(conninfo.c_str()), PQfinish);
  if (!conn || PQstatus(conn.get()) != CONNECTION_OK)
    throw pqxx::broken_connection(conn ? PQerrorMessage(conn.get()) : "PostgreSQL connection failed");
  raw = conn.get();
  return pqxx::connection::seize_raw_connection(conn.release());
}

void copy_rows(PGconn *conn, const ActionCopy &cmd) {
  auto check = [&](PGresult *result, ExecStatusType status) {
    if (!result || PQstatus(conn) != CONNECTION_OK) throw pqxx::broken_connection(PQerrorMessage(conn));
    if (PQresultStatus(result) != status)
      throw pqxx::sql_error(PQresultErrorMessage(result), cmd.sql, PQresultErrorField(result, PG_DIAG_SQLSTATE));
  };
  pg::Result start(PQexec(conn, cmd.sql.c_str()), PQclear);
  check(start.get(), PGRES_COPY_IN);
  for (const auto &chunk : *cmd.chunks) {
    if (PQputCopyData(conn, chunk.data(), static_cast<int>(chunk.size())) != 1)
      throw pqxx::broken_connection(PQerrorMessage(conn));
  }
  if (PQputCopyEnd(conn, nullptr) != 1) throw pqxx::broken_connection(PQerrorMessage(conn));
  pg::Result result(PQgetResult(conn), PQclear);
  while (auto *next = PQgetResult(conn)) result.reset(next);
  check(result.get(), PGRES_COMMAND_OK);
  if (std::strtoull(PQcmdTuples(result.get()), nullptr, 10) != cmd.count)
    throw ReplacementError("incomplete_staging_copy");
}

storage::Role configure(pqxx::connection &c, ActionOids &oids) {
  {
    pqxx::nontransaction session(c);
    session.exec("SET search_path = pg_catalog, public");
    session.exec("SET lock_timeout = '2s'");
    // A cold commit must survive a crash once its task has been removed on hot.
    if (session.query_value<std::string>("SHOW synchronous_commit") == "off")
      session.exec("SET synchronous_commit = on");
  }
  pqxx::work tx(c);
  if (tx.query_value<bool>("SELECT pg_is_in_recovery()"))
    throw std::invalid_argument("expected primary PostgreSQL");
  const auto role = storage::read_role(tx);
  if (role == storage::Role::State) throw std::invalid_argument("expected a history database");
  auto [hash, address] = tx.query1<std::uint32_t, std::uint32_t>(ActionOids::query);
  oids = {hash, address};
  tx.exec("CREATE TEMP TABLE stage_actions (LIKE actions) ON COMMIT DELETE ROWS");
  tx.exec("CREATE TEMP TABLE stage_action_accounts (LIKE action_accounts) ON COMMIT DELETE ROWS");
  tx.commit();
  return role;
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
  for (const auto &row : tx.exec("SELECT trace_id,mc_seqno_start,mc_seqno_end,tx_count FROM traces "
                                 "WHERE trace_id = ANY($1::tonhash[])",
                                 pqxx::params{ids}))
    found[row[0].as<std::string>()].push_back(inventory(row));
  return found;
}

struct Block {
  std::string hash;
  std::vector<TraceInventory> traces;
};

std::map<Seqno, Block> read_blocks(pqxx::transaction_base &tx, const std::vector<Seqno> &ids, bool include_traces,
                                   int network) {
  std::map<Seqno, Block> blocks;
  for (const auto &row :
       tx.exec("SELECT b.seqno,b.root_hash,b.global_id FROM blocks b "
               "WHERE b.workchain=-1 AND b.mc_block_seqno=ANY($1::int[]) AND b.seqno=b.mc_block_seqno",
               pqxx::params{ids})) {
    if (row[1].is_null() || row[2].is_null()) continue;
    if (row[2].as<int>() != network) throw std::invalid_argument("PostgreSQL network mismatch");
    if (!blocks.emplace(row[0].as<Seqno>(), Block{row[1].as<std::string>()})
             .second)
      throw std::runtime_error("ambiguous MC block");
  }
  if (include_traces) {
    for (const auto &row : tx.exec("SELECT trace_id,mc_seqno_start,mc_seqno_end,tx_count FROM traces "
                                   "WHERE mc_seqno_end = ANY($1::int[]) "
                                   "ORDER BY mc_seqno_end,trace_id",
                                   pqxx::params{ids})) {
      auto it = blocks.find(row[2].as<Seqno>());
      if (it != blocks.end()) it->second.traces.push_back(inventory(row));
    }
  }
  return blocks;
}

Seqno frontier(pqxx::transaction_base &tx, const Config &config) {
  auto rows = tx.exec("SELECT finalized_mc_seqno FROM _ton_indexer_progress WHERE id=1");
  if (rows.empty() && config.no_leader)
    return tx.query_value<Seqno>("SELECT coalesce(max(seqno),0) FROM blocks WHERE workchain=-1");
  if (rows.size() != 1 || rows[0][0].is_null()) throw std::runtime_error("missing live frontier");
  auto end = rows[0][0].as<Seqno>();
  return end - std::min(end, config.live_margin);
}

void eligible(const Target &t, Bounds bounds, Seqno finalized) {
  if (t.end < bounds.first || t.end > bounds.second) throw Deferred("no_partition");
  if (t.end > finalized) throw Deferred("inside_live_window");
}

std::unique_ptr<pqxx::work> begin_reclassification(pqxx::connection &db, const std::vector<std::uint32_t> &seqnos) {
  using namespace std::chrono_literals;
  constexpr auto kTryLockBlocks = "SELECT k FROM unnest($1::int8[]) AS k WHERE NOT pg_try_advisory_xact_lock(k)";
  using Scope = Deferred::Scope;
  std::vector<std::int64_t> keys;
  for (auto k : seqnos) keys.push_back(kClassifyLockBase + k);
  std::sort(keys.begin(), keys.end());
  keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  for (;;) {
    auto txn = std::make_unique<pqxx::work>(db);
    const bool partitions = PartitionManagerPostgres::try_lock_classification_partitions(*txn);
    if (partitions && txn->exec(kTryLockBlocks, pqxx::params{keys}).empty()) return txn;
    // Split a mixed batch immediately. A busy block must not stall unrelated ones.
    if (partitions && keys.size() > 1) throw Deferred("block_busy", Scope::block);

    // Never sleep with a shared partition lock while the live writer needs exclusive access.
    txn->abort();
    static thread_local std::minstd_rand rng{std::random_device{}()};
    const auto pause = std::chrono::milliseconds(std::uniform_int_distribution<int>(50, 100)(rng));
    if (std::chrono::steady_clock::now() + pause > deadline) {
      if (!partitions) throw Deferred("partitions_busy", Scope::batch);
      throw Deferred("block_busy", Scope::block);
    }
    std::this_thread::sleep_for(pause);
  }
}

}  // namespace

Database::Session::Session(const std::string &conninfo) : db(connect(conninfo, raw)) {}

Database::Database(const Config &config) : config_(config), primary_(config.primary) {
  auto role = configure(primary_.db, primary_.oids);
  if (!config.cold.empty()) {
    cold_ = std::make_unique<Session>(config.cold);
    if (role != storage::Role::Hot || configure(cold_->db, cold_->oids) != storage::Role::Cold)
      throw std::invalid_argument("--pg-cold requires hot and cold history databases");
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
  load(primary_.db);
  if (!ends.empty() && cold_) load(cold_->db);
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
  load(primary_.db, false);
  if (!ids.empty()) load(cold_->db, true);
}

void Database::inspect(std::span<Target> targets) {
  if (targets.empty()) return;
  // A hot partition can start before the very first imported block.
  // Route repairs by block presence and traces by their resolved metadata.
  inspect_route(targets, Route::hot, primary_.db);
  if (cold_) inspect_route(targets, Route::cold, cold_->db);
}

void Database::inspect_route(std::span<Target> targets, Route route, pqxx::connection &db) {
  std::vector<Seqno> ids;
  for (const auto &t : targets)
    if (t.reason.empty() && t.route == route) ids.push_back(t.end);
  if (ids.empty()) return;

  const bool archive = route == Route::cold;
  pqxx::read_transaction tx(db);
  const auto bounds = PartitionManagerPostgres::classification_bounds(tx, cold_ && route == Route::hot);
  const auto finalized = frontier(tx, config_);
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
      eligible(t, bounds, finalized);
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
    // edit the archive. Release hot relation locks before the cold write.
    pqxx::read_transaction hot(primary_.db);
    if (!hot.exec("SELECT 1 FROM blocks WHERE workchain=-1 AND mc_block_seqno=ANY($1::int[]) LIMIT 1",
                  pqxx::params{ends}).empty()) throw Deferred("hot_block_present");
  }
  ActionBatch rows;
  for (const auto &item : batch)
    for (const auto &trace : item.traces) rows.append(trace.data);
  auto copies = rows.take(true);
  auto &session = archive ? *cold_ : primary_;
  auto transaction = begin_reclassification(session.db, ends);
  const auto bounds = PartitionManagerPostgres::classification_bounds(*transaction, cold_ && route == Route::hot);
  if (ends.front() < bounds.first || ends.back() > bounds.second) throw Deferred("route_changed");
  auto &tx = *transaction;
  const auto finalized = frontier(tx, config_);
  auto blocks = read_blocks(tx, ends, !first.trace, config_.testnet ? -3 : -239);
  auto metadata = ids.empty() ? Metadata{} : lookup(tx, ids);
  for (const auto &item : batch) {
    const auto &t = *item.target;
    const auto block = blocks.find(t.end);
    if (block == blocks.end() || block->second.hash != t.root_hash) throw Deferred("block_changed");
    eligible(t, bounds, finalized);
    const auto &actual = t.trace ? metadata[*t.trace] : block->second.traces;
    if (t.inventory != actual) throw Deferred("inventory_changed");
  }
  for (const auto &copy : copies) copy_rows(session.raw, copy);
  auto changed = replace(tx, batch);
  std::vector<std::int32_t> tasks;
  for (const auto &item : batch) {
    const auto &t = *item.target;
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
    pqxx::work queue(primary_.db);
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
