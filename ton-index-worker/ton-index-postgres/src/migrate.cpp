#include <algorithm>
#include <atomic>
#include <functional>
#include <future>
#include <iostream>
#include <regex>
#include <stdexcept>
#include <string>
#include <vector>

#include "td/utils/OptionParser.h"
#include "td/utils/Timer.h"
#include "td/utils/misc.h"
#include "td/utils/port/signals.h"
#include "Pgton.h"
#include "Schema.h"
#include "version.h"

namespace {

struct Options {
  std::string connection;
  std::string role = "standalone";
  size_t index_jobs = 1;
  bool gramstat = false;
  bool indexes = true;
  bool dry_run = false;
};

constexpr char session_settings[] = "SET search_path = public; SET client_min_messages = warning";

// Validate the version before reading columns introduced in 1.4 or executing any DDL.
bool needs_bootstrap(pqxx::work& txn, const Options& options) {
  if (!txn.query_value<bool>("SELECT to_regclass('public.ton_db_version') IS NOT NULL")) {
    if (txn.query_value<bool>("SELECT EXISTS (SELECT FROM pg_class WHERE relnamespace = 'public'::regnamespace "
                 "AND relkind IN ('r', 'p', 'm', 'v', 'f'))")) {
      throw std::runtime_error("Unversioned nonempty database. Start with an empty database.");
    }
    return true;
  }
  auto [major, minor, patch] = txn.query1<int, int, int>(
      "SELECT major, minor, patch FROM ton_db_version WHERE id = 1");
  const Version current{major, minor, patch};
  if (major != latest_version.major || minor != latest_version.minor) {
    throw std::runtime_error("Cannot migrate " + current.str() + " to " + latest_version.str() +
                             ". Reindex into a fresh database.");
  }
  if (current != latest_version) {
    throw std::runtime_error("Unsupported patch version " + current.str());
  }
  if (txn.query_value<std::string>("SELECT role FROM ton_db_version WHERE id = 1") != options.role) {
    throw std::runtime_error("Database role does not match --role " + options.role);
  }
  return false;
}

struct Index {
  std::string name;
  std::string table;
  std::string sql;
};

// The embedded *_indexes.sql files contain only plain, semicolon-terminated CREATE INDEX statements.
void append_indexes(std::vector<Index>& indexes, td::Slice sql) {
  static const std::regex header(R"(^create\s+(?:unique\s+)?index\s+if\s+not\s+exists\s+(\w+)\s+on\s+([\w.]+)\b)",
                                 std::regex::icase);
  sql = td::trim(sql);
  while (!sql.empty()) {
    const bool comment = td::begins_with(sql, "--");
    auto [statement, rest] = td::split(sql, comment ? '\n' : ';');
    sql = td::trim(rest);
    if (comment || statement.empty()) continue;
    std::cmatch match;
    if (!std::regex_search(statement.begin(), statement.end(), match, header)) {
      throw std::runtime_error("Unexpected index DDL: " + statement.str());
    }
    indexes.push_back({match[1], match[2], statement.str()});
  }
}

std::vector<Index> pending_indexes(pqxx::work& txn, const std::vector<Index>& indexes) {
  std::vector<std::string> names, tables;
  for (const auto& index : indexes) {
    names.push_back(index.name);
    tables.push_back(index.table);
  }
  // Start the largest heaps first. One job builds the parent index and all its partitions.
  const auto plan = txn.exec(R"SQL(
    WITH jobs AS (
      SELECT name, tbl::regclass AS rel, n
      FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS j(name, tbl, n)
    ), sizes AS (
      SELECT rel, sum(pg_relation_size(coalesce(inhrelid, rel))) AS bytes
      FROM (SELECT DISTINCT rel FROM jobs) t LEFT JOIN pg_inherits ON inhparent = rel
      GROUP BY rel
    )
    SELECT n - 1, c.oid IS NOT NULL, coalesce(i.indisvalid AND i.indisready, false)
    FROM jobs JOIN sizes USING (rel) JOIN pg_class t ON t.oid = rel
    LEFT JOIN pg_class c ON c.relnamespace = t.relnamespace AND c.relname = jobs.name
    LEFT JOIN pg_index i ON i.indexrelid = c.oid AND i.indrelid = rel
    ORDER BY bytes DESC, n
  )SQL", pqxx::params{names, tables});
  std::vector<Index> pending;
  for (const auto& row : plan) {
    const auto& index = indexes.at(row[0].as<size_t>());
    if (!row[1].as<bool>()) {
      pending.push_back(index);
    } else if (!row[2].as<bool>()) {
      throw std::runtime_error("Invalid or conflicting index: " + index.name);
    }
  }
  return pending;
}

void build_indexes(pqxx::connection& connection, const Options& options, const std::vector<Index>& indexes) {
  const auto jobs = std::min(options.index_jobs, indexes.size());
  if (!jobs) return;
  td::Timer total;
  LOG(INFO) << "Building " << indexes.size() << " indexes with " << jobs << " jobs";
  std::atomic_size_t next{0}, completed{0};
  auto worker = [&](pqxx::connection& db) {
    pqxx::nontransaction session(db);
    for (;;) {
      const auto pos = next++;
      if (pos >= indexes.size()) return;
      const auto& index = indexes[pos];
      td::Timer timer;
      try {
        // Autocommit keeps each parent index and its partitions atomic.
        session.exec(index.sql).no_rows();
      } catch (const std::exception& e) {
        next = indexes.size();
        LOG(ERROR) << "Failed to build index " << index.name << ": " << e.what();
        return;
      }
      const auto count = ++completed;
      LOG(INFO) << "[" << count << "/" << indexes.size() << "] " << index.name << " in " << timer;
    }
  };

  std::vector<pqxx::connection> connections;
  connections.reserve(jobs - 1);
  for (size_t i = 1; i < jobs; ++i) {
    auto& db = connections.emplace_back(options.connection);
    pqxx::nontransaction session(db);
    session.exec(session_settings);
    // A server-side build can outlive a killed migrator. Let the next run wait for it.
    session.exec("SELECT pg_advisory_lock_shared(5525326, 141)");
  }
  std::vector<std::future<void>> workers;
  for (auto& db : connections) workers.push_back(std::async(std::launch::async, worker, std::ref(db)));
  worker(connection);
  for (auto& task : workers) task.get();
  LOG(INFO) << "Built " << completed.load() << " of " << indexes.size() << " indexes in " << total;
  if (completed != indexes.size()) throw std::runtime_error("Index build incomplete. Rerun the migrator to resume.");
}

void migrate(const Options& options) {
  pqxx::connection connection(options.connection);
  pqxx::work txn(connection);
  txn.exec(session_settings);
  if (!txn.query_value<bool>("SELECT pg_try_advisory_lock(5525326, 140)")) {
    LOG(INFO) << "Waiting for the previous migration to release its lock";
    txn.exec("SELECT pg_advisory_lock(5525326, 140)");
  }
  if (!txn.query_value<bool>("SELECT pg_try_advisory_xact_lock(5525326, 141)")) {
    LOG(INFO) << "Waiting for PostgreSQL to finish index builds from the previous migration";
    txn.exec("SELECT pg_advisory_xact_lock(5525326, 141)");
  }
  const auto apply = [&](const std::string& sql) {
    if (options.dry_run) {
      std::cout << sql << '\n';
    } else {
      txn.exec(sql).no_rows();
    }
  };
  const bool state = options.role == "state" || options.role == "standalone";
  const bool history = options.role != "state";
  const bool bootstrap = needs_bootstrap(txn, options);
  const bool installed = txn.query_value<bool>("SELECT EXISTS (SELECT FROM pg_extension WHERE extname = 'pgton')");
  const bool create_pgton = bootstrap && !installed;
  if (create_pgton) {
    if (txn.query_value<bool>("SELECT EXISTS (SELECT FROM pg_type WHERE typnamespace = 'public'::regnamespace "
                              "AND typname IN ('tonhash', 'tonaddr', 'tonbytes'))")) {
      throw std::runtime_error("Found TON types without pgton. Reindex into a fresh database.");
    }
    if (!txn.query_value<bool>("SELECT EXISTS (SELECT FROM pg_available_extension_versions "
                               "WHERE name = 'pgton' AND version = $1)", pqxx::params{storage::pgton_version})) {
      throw std::runtime_error(std::string("Install pgton ") + storage::pgton_version + " on the PostgreSQL server.");
    }
    apply("CREATE EXTENSION pgton WITH SCHEMA public VERSION " + txn.quote(storage::pgton_version) + ";");
  }
  if (!create_pgton || !options.dry_run) storage::require_pgton(txn);
  if (bootstrap) {
    apply(schema::common);
    if (state) apply(schema::state);
    if (history) {
      apply(schema::history);
      apply(options.role == "hot" ? schema::hot : schema::cold);
      apply(schema::token_states);
      apply(schema::validator_round_results);
    }
    apply("CREATE TABLE ton_db_version (id integer PRIMARY KEY CHECK (id = 1), "
          "major integer NOT NULL, minor integer NOT NULL, patch integer NOT NULL, "
          "role text NOT NULL CHECK (role IN ('standalone','hot','cold','state')));\n"
          "INSERT INTO ton_db_version (id, major, minor, patch, role) VALUES (1, " + std::to_string(latest_version.major) + ", " +
          std::to_string(latest_version.minor) + ", " + std::to_string(latest_version.patch) + ", " +
          txn.quote(options.role) + ");");
  }
  // Gramstat can be enabled on an existing history database.
  if (options.gramstat) apply(schema::gramstat);
  if (!options.indexes) {
    txn.commit();
    return;
  }
  std::vector<Index> indexes;
  const auto add = [&](const std::string& sql) {
    if (options.dry_run) apply(sql);
    else append_indexes(indexes, sql);
  };
  if (state) add(schema::state_indexes);
  if (history) add(schema::history_indexes);
  if (options.gramstat) add(schema::gramstat_indexes);
  if (options.dry_run) return;
  auto pending = pending_indexes(txn, indexes);
  txn.commit();
  LOG(INFO) << "Skipping " << indexes.size() - pending.size() << " existing indexes";
  build_indexes(connection, options, pending);
}
}  // namespace

int main(int argc, char* argv[]) {
  SET_VERBOSITY_LEVEL(verbosity_INFO);
  td::set_default_failure_signal_handler().ensure();
  Options options;
  td::OptionParser parser;
  parser.set_description("Initialize an empty TON index database or update its patch version");
  parser.add_option('\0', "help", "Print help", [&]() {
    td::StringBuilder sb;
    sb << parser;
    std::cout << sb.as_cslice().c_str();
    std::exit(0);
  });
  parser.add_option('\0', "pg", "PostgreSQL connection string (defaults to libpq environment)",
                    [&](td::Slice value) { options.connection = value.str(); });
  parser.add_option('\0', "role", "Database role: standalone (default), hot, cold or state",
                    [&](td::Slice value) { options.role = value.str(); });
  parser.add_option('\0', "gramstat", "Create optional Gramstat tables and indexes in a history database",
                    [&] { options.gramstat = true; });
  parser.add_option('\0', "no-create-indexes", "Defer secondary indexes",
                    [&] { options.indexes = false; });
  parser.add_checked_option('\0', "index-jobs", "Maximum simultaneous CREATE INDEX commands (default 1)", [&](td::Slice value) {
    TRY_RESULT(jobs, td::to_integer_safe<td::uint32>(value));
    if (jobs == 0) return td::Status::Error("--index-jobs must be positive");
    options.index_jobs = jobs;
    return td::Status::OK();
  });
  parser.add_option('\0', "dry-run", "Validate the target and print SQL without applying it",
                    [&] { options.dry_run = true; });
  auto status = parser.run(argc, argv);
  if (status.is_error()) {
    LOG(ERROR) << status.move_as_error();
    return 2;
  }
  if (options.role != "standalone" && options.role != "state" && options.role != "hot" && options.role != "cold") {
    LOG(ERROR) << "Specify --role standalone, hot, cold or state";
    return 2;
  }
  if (options.gramstat && options.role == "state") {
    LOG(ERROR) << "--gramstat requires a history database";
    return 2;
  }
  try {
    migrate(options);
    LOG(INFO) << options.role << " schema " << latest_version.str() << (options.dry_run ? " (dry run)" : " ready");
    return 0;
  } catch (const std::exception& e) {
    LOG(ERROR) << "Migration failed: " << e.what();
    return 1;
  }
}
