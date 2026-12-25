#pragma once

#include "ActionCopy.h"
#include <libpq-fe.h>
#include "ClassifierFailure.h"
#include "ClassifyCore.h"
#include <pqxx/pqxx>
#include "Reclassify.h"

#include <memory>
#include <span>

namespace mch::tasks {

struct Deferred : std::runtime_error {
  enum class Scope { target, block, batch };
  Scope scope;
  explicit Deferred(const std::string &reason, Scope scope = Scope::target)
      : std::runtime_error(reason), scope(scope) {}
};

// Do not split/retry ambiguous statements, shutdowns, or missing privileges.
inline bool fatal_sql(const pqxx::sql_error &e) {
  const auto state = e.sqlstate();
  return state.starts_with("08") || state.starts_with("57P") || state == "40003" || state == "42501";
}

// Only target-specific verification failures can be retried on a smaller batch.
struct ReplacementError : std::runtime_error {
  using std::runtime_error::runtime_error;
};
// Own every serialized value: replay results may be destroyed before the writer starts.
struct PreparedTrace {
  std::string id;
  std::uint32_t end{};
  ActionRows data;
};
struct PreparedTarget {
  Target *target;  // Stable until the actor flushes the planning batch.
  std::vector<PreparedTrace> traces;
  std::size_t bytes{};
};

class Database {
 public:
  explicit Database(const Config &config);
  pqxx::work queue_transaction() { return pqxx::work(primary_.db); }
  std::vector<TraceInventory> expand(std::vector<Seqno> ends);
  void resolve(std::span<Target> targets);
  void inspect(std::span<Target> targets);
  PreparedTarget prepare_replacement(Target &target, const BlockClassification &block) const;
  std::size_t write(std::span<const PreparedTarget> batch, const std::string &claim);

 private:
  Config config_;
  struct Session {
    explicit Session(const std::string &conninfo);
    PGconn *raw;  // Owned by db. libpqxx stream_to only supports text COPY.
    pqxx::connection db;
    ActionOids oids;
  };
  Session primary_;
  std::unique_ptr<Session> cold_;
  void inspect_route(std::span<Target> targets, Route route, pqxx::connection &db);
  static std::size_t replace(pqxx::dbtransaction &tx, std::span<const PreparedTarget> batch);
};

}  // namespace mch::tasks
