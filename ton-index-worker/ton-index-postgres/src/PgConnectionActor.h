#pragma once

#include <libpq-fe.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "td/actor/actor.h"
#include "td/utils/Observer.h"
#include "td/utils/port/detail/PollableFd.h"

namespace pg {

using Connection = std::unique_ptr<PGconn, decltype(&PQfinish)>;
using Result = std::unique_ptr<PGresult, decltype(&PQclear)>;
using Chunks = std::vector<std::string>;

// Keep prepared COPY data on the producer so it can be reused after reconciliation.
struct Request {
  enum class Kind { Query, Begin, Commit, Rollback, Copy };
  Kind kind = Kind::Query;
  std::string sql;
  std::vector<std::optional<std::string>> params;
  std::shared_ptr<const Chunks> chunks;
  std::uint64_t transaction = 0;
  std::optional<double> timeout = 30;  // nullopt disables the request deadline.
};

struct Reply {
  Result result{nullptr, PQclear};
  // Opaque lease local to this actor. Pass it back until Commit or Rollback.
  std::uint64_t transaction = 0;
  std::size_t write_waits = 0;
  bool new_connection = false;
};

enum Error {
  Busy = 17001,
  InvalidRequest,
  ConnectionLost,
  Timeout,
  SqlError,
  CommitUnknown,
  OutcomeUnknown,  // Statement outcome is unknown, including a server-reported SQLSTATE 40003.
};

// Five-character server code for a definite SQL error, empty for other failures.
std::string sqlstate(const td::Status& status);

class Connector;

// Create with with_poll(). One request at a time, no queueing or automatic replay.
// Use the dedicated request kinds for transaction control and COPY FROM STDIN.
class PgConnectionActor final : public td::actor::Actor, private td::ObserverBase {
 public:
  explicit PgConnectionActor(std::string conninfo, double connect_timeout = 5, double transaction_idle_timeout = 60);
  void execute(Request request, td::Promise<Reply> promise);

 private:
  friend class Connector;
  enum class Phase { Connecting, Query, Copy, FinishingCopy };
  struct Operation {
    Request request;
    td::Promise<Reply> promise;
    Reply reply;
    Phase phase = Phase::Connecting;
    std::size_t chunk = 0;
    std::size_t offset = 0;
    bool may_have_committed = false;
    td::Timestamp deadline;
  };

  void start_up() override;
  void tear_down() override;
  void notify() override;
  void loop() override;
  void alarm() override;
  void connect_step(Connection connection, PostgresPollingStatusType status);
  bool subscribe(td::PollFlags flags);
  void unsubscribe();
  void send_query();
  void drive();
  void read_results();
  void complete();
  void finish(td::Result<Reply> result);
  void fail(td::Status error);
  void disconnect();

  const std::string conninfo_;
  const double connect_timeout_;
  const double transaction_idle_timeout_;
  td::actor::ActorId<PgConnectionActor> self_;
  Connection connection_{nullptr, PQfinish};
  td::PollableFdInfo socket_;
  std::optional<Operation> op_;
  bool connector_running_ = false;
  std::uint64_t next_transaction_ = 0;
  std::uint64_t transaction_ = 0;
};
}  // namespace pg
