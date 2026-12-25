#pragma once

#include "Pgton.h"
#include "version.h"

#include <optional>
#include <stdexcept>
#include <string>

namespace storage {

enum class Role { Standalone, Hot, Cold, State };
enum class Bodies { ByHash, ByBlock };
enum class StateTarget { None, Local, External };

struct Layout {
  Role history;
  StateTarget state;

  Bodies bodies() const { return history == Role::Hot ? Bodies::ByBlock : Bodies::ByHash; }
};

inline Role read_role(pqxx::dbtransaction& txn) {
  auto [major, minor, patch, role] = txn.query1<int, int, int, std::string>(
      "SELECT major, minor, patch, role FROM ton_db_version WHERE id = 1");
  if (Version{major, minor, patch} != latest_version) {
    throw std::runtime_error("PostgreSQL schema version must be " + latest_version.str());
  }
  require_pgton(txn);
  if (role == "standalone") return Role::Standalone;
  if (role == "hot") return Role::Hot;
  if (role == "cold") return Role::Cold;
  if (role == "state") return Role::State;
  throw std::runtime_error("Unknown PostgreSQL database role");
}

inline Role read_role(const std::string& dsn, bool require_gramstat = false) {
  pqxx::connection db(dsn);
  pqxx::read_transaction txn(db);
  const auto role = read_role(txn);
  if (require_gramstat && role != Role::State &&
      !txn.query_value<bool>("SELECT to_regclass('gramstat.account_deltas') IS NOT NULL "
                             "AND to_regclass('gramstat.deployments') IS NOT NULL")) {
    throw std::runtime_error("Missing Gramstat tables. Run ton-index-postgres-migrate with --gramstat for this database.");
  }
  return role;
}

// Only the connection setup needs to know the deployment topology.
inline Layout resolve(Role history, std::optional<Role> state, bool archive) {
  if (history == Role::State) throw std::runtime_error("--pg must point to a history database");
  if (archive) {
    if (history == Role::Hot || state) {
      throw std::runtime_error("Bounded archive indexing requires cold or standalone without --state-pg");
    }
    return {history, StateTarget::None};
  }
  if (state && *state != Role::State) throw std::runtime_error("--state-pg requires a state database");
  if (history == Role::Standalone) {
    if (state) throw std::runtime_error("standalone already contains state, omit --state-pg");
    return {history, StateTarget::Local};
  }
  if (history == Role::Hot && !state) throw std::runtime_error("hot requires --state-pg");
  return {history, state ? StateTarget::External : StateTarget::None};
}

}  // namespace storage
