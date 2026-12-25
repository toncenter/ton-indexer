#include <iostream>
#include <stdexcept>
#include <string>

#include "td/utils/OptionParser.h"
#include "td/utils/port/signals.h"
#include "Pgton.h"
#include "Schema.h"
#include "version.h"

namespace {

struct Options {
  std::string connection;
  std::string role = "standalone";
  bool gramstat = false;
  bool indexes = true;
  bool dry_run = false;
};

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

void migrate(const Options& options) {
  pqxx::connection connection(options.connection);
  pqxx::work txn(connection);
  txn.exec("SET LOCAL search_path = public");
  txn.exec("SET LOCAL client_min_messages = warning");
  txn.exec("SELECT pg_advisory_xact_lock(5525326, 140)");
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
  if (options.indexes) {
    if (state) apply(schema::state_indexes);
    if (history) apply(schema::history_indexes);
    if (options.gramstat) apply(schema::gramstat_indexes);
  }
  txn.commit();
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
