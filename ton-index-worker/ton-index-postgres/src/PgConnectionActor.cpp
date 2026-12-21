#include "PgConnectionActor.h"

#include <fcntl.h>
#include <poll.h>

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <string_view>

namespace pg {

std::string sqlstate(const td::Status& status) {
  if (status.is_ok() || status.code() != SqlError) return {};
  auto message = status.message();
  if (message.size() < 14 || message.substr(0, 9) != "SQLSTATE ") return {};
  return message.substr(9, 5).str();
}
using Kind = Request::Kind;

// libpq can resolve the next host inside PQconnectPoll as well as during
// PQconnectStart. Run each handshake step on a CPU actor. The poll worker
// owns the subscription, deadline and all subsequent query I/O.
class Connector final : public td::actor::Actor {
 public:
  Connector(td::actor::ActorId<PgConnectionActor> target, std::string conninfo)
      : target_(target), conninfo_(std::move(conninfo)) {}
  Connector(td::actor::ActorId<PgConnectionActor> target, Connection connection)
      : target_(target), connection_(std::move(connection)) {}

 private:
  void start_up() override {
    auto status = PGRES_POLLING_WRITING;
    if (connection_) {
      status = PQconnectPoll(connection_.get());
    } else {
      connection_.reset(PQconnectStart(conninfo_.c_str()));
    }
    td::actor::send_closure(target_, &PgConnectionActor::connect_step, std::move(connection_), status);
    stop();
  }

  td::actor::ActorId<PgConnectionActor> target_;
  std::string conninfo_;
  Connection connection_{nullptr, PQfinish};
};

PgConnectionActor::PgConnectionActor(std::string conninfo, double connect_timeout, double transaction_idle_timeout)
    : conninfo_(std::move(conninfo)), connect_timeout_(connect_timeout),
      transaction_idle_timeout_(transaction_idle_timeout) {}

void PgConnectionActor::start_up() {
  self_ = actor_id(this);
}

void PgConnectionActor::execute(Request request, td::Promise<Reply> promise) {
  if (!std::isfinite(connect_timeout_) || connect_timeout_ <= 0 ||
      !std::isfinite(transaction_idle_timeout_) || transaction_idle_timeout_ <= 0) {
    return promise.set_error(td::Status::Error(InvalidRequest, "Invalid PostgreSQL actor timeout"));
  }
  if (transaction_ && !op_ && get_alarm_timestamp().is_in_past()) {
    disconnect();
  }
  if (request.transaction && request.transaction != transaction_) {
    return promise.set_error(td::Status::Error(InvalidRequest, "PostgreSQL transaction lease is no longer valid"));
  }
  if (op_ || connector_running_ || (transaction_ && (!request.transaction || request.kind == Kind::Begin))) {
    return promise.set_error(td::Status::Error(Busy, "PostgreSQL connection busy"));
  }
  const bool control = request.kind != Kind::Query && request.kind != Kind::Copy;
  if ((request.kind == Kind::Copy) != bool(request.chunks) ||
      (control && (!request.params.empty() || !request.sql.empty())) ||
      ((request.kind == Kind::Commit || request.kind == Kind::Rollback) && !transaction_) ||
      (request.timeout && (!std::isfinite(*request.timeout) || *request.timeout <= 0)) ||
      request.params.size() > 65535 || request.sql.find('\0') != std::string::npos) {
    return promise.set_error(td::Status::Error(InvalidRequest, "Invalid PostgreSQL request"));
  }
  for (const auto& param : request.params) {
    if (param && param->find('\0') != std::string::npos) {
      return promise.set_error(td::Status::Error(InvalidRequest, "NUL in PostgreSQL text parameter"));
    }
  }
  auto deadline = request.timeout ? td::Timestamp::in(*request.timeout) : td::Timestamp::never();
  op_.emplace(Operation{.request = std::move(request), .promise = std::move(promise), .deadline = deadline});
  alarm_timestamp() = deadline;
  if (connection_) {
    return send_query();
  }
  connector_running_ = true;
  alarm_timestamp().relax(td::Timestamp::in(connect_timeout_));
  td::actor::create_actor<Connector>("PgConnector", self_, conninfo_).release();
}

bool PgConnectionActor::subscribe(td::PollFlags flags) {
  // libpq owns PQsocket and may replace it during PQconnectPoll, even reusing
  // the same descriptor number. TD owns only this duplicate.
  int fd = fcntl(PQsocket(connection_.get()), F_DUPFD_CLOEXEC, 0);
  if (fd < 0) {
    fail(td::Status::Error(ConnectionLost, "Cannot watch PostgreSQL socket"));
    return false;
  }
  socket_.set_native_fd(td::NativeFd(fd));
  td::actor::SchedulerContext::get().get_poll().subscribe(socket_.extract_pollable_fd(this), flags);
  return true;
}

void PgConnectionActor::unsubscribe() {
  if (!socket_.empty()) {
    td::actor::SchedulerContext::get().get_poll().unsubscribe(socket_.get_pollable_fd_ref());
    socket_.clear_flags(socket_.sync_with_poll());
    socket_.set_native_fd({});
  }
}

void PgConnectionActor::connect_step(Connection connection, PostgresPollingStatusType status) {
  connector_running_ = false;
  if (!op_) {
    return;  // Timed out while libpq was on the CPU worker. Safe to accept another attempt now.
  }
  if (get_alarm_timestamp().is_in_past()) {
    return alarm();
  }
  if (!connection || PQstatus(connection.get()) == CONNECTION_BAD) {
    std::string message = connection ? PQerrorMessage(connection.get()) : "PQconnectStart failed";
    return fail(td::Status::Error(ConnectionLost, message));
  }
  connection_ = std::move(connection);
  auto* conn = connection_.get();
  switch (status) {
    case PGRES_POLLING_READING:
      subscribe(td::PollFlags::Read());
      return;
    case PGRES_POLLING_WRITING:
      subscribe(td::PollFlags::Write());
      return;
    case PGRES_POLLING_OK:
      if (PQsetnonblocking(conn, 1) != 0) {
        return fail(td::Status::Error(ConnectionLost, std::string(PQerrorMessage(conn))));
      }
      if (subscribe(td::PollFlags::ReadWrite())) {
        op_->reply.new_connection = true;
        alarm_timestamp() = op_->deadline;
        send_query();
      }
      return;
    default:
      fail(td::Status::Error(ConnectionLost, std::string(PQerrorMessage(conn))));
  }
}

void PgConnectionActor::notify() {
  td::actor::send_closure_later(self_, &PgConnectionActor::loop);
}

void PgConnectionActor::loop() {
  if (auto deadline = get_alarm_timestamp(); deadline && deadline.is_in_past()) {
    return alarm();
  }
  if (socket_.empty()) {
    return;
  }
  const auto flags = socket_.sync_with_poll();
  socket_.clear_flags(flags);
  if (op_ && op_->phase == Phase::Connecting) {
    if (!flags.empty()) {
      unsubscribe();
      connector_running_ = true;
      td::actor::create_actor<Connector>("PgConnectPoll", self_, std::move(connection_)).release();
    }
    return;
  }
  // TD reports edges. libpq may read only part of a ready socket. Give it
  // another turn after each positive readiness check, including a final
  // nonblocking read for data already buffered by the transport.
  pollfd input{PQsocket(connection_.get()), POLLIN, 0};
  int ready = poll(&input, 1, 0);
  if (ready < 0 && errno != EINTR) {
    return fail(td::Status::Error(ConnectionLost, "Cannot poll PostgreSQL socket"));
  }
  if (!PQconsumeInput(connection_.get())) {
    return fail(td::Status::Error(ConnectionLost, std::string(PQerrorMessage(connection_.get()))));
  }
  if (op_) {
    drive();
  }
  if (connection_) {
    // This SQL/COPY actor has no notification consumer. Release queued
    // messages both during queries and while the connection is idle.
    while (auto* notification = PQnotifies(connection_.get())) {
      PQfreemem(notification);
    }
    if (ready != 0) {
      yield();
    }
  }
}

void PgConnectionActor::send_query() {
  auto& request = op_->request;
  const char* sql = request.sql.c_str();
  switch (request.kind) {
    case Kind::Begin: sql = "BEGIN"; break;
    case Kind::Commit: sql = "COMMIT"; break;
    case Kind::Rollback: sql = "ROLLBACK"; break;
    default: break;
  }
  std::vector<const char*> params;
  params.reserve(request.params.size());
  for (const auto& value : request.params) {
    params.push_back(value ? value->c_str() : nullptr);
  }
  op_->phase = Phase::Query;
  // A single SQL statement can write even when its command starts with SELECT.
  op_->may_have_committed = request.kind == Kind::Commit ||
      (!transaction_ && (request.kind == Kind::Query || request.kind == Kind::Copy));
  if (!PQsendQueryParams(connection_.get(), sql, static_cast<int>(params.size()), nullptr,
                         params.data(), nullptr, nullptr, 0)) {
    return fail(td::Status::Error(ConnectionLost, std::string(PQerrorMessage(connection_.get()))));
  }
  drive();
}

void PgConnectionActor::drive() {
  auto* conn = connection_.get();
  // Limit both bytes and calls, including empty chunks. Never resubmit bytes
  // accepted by PQputCopyData, even when the subsequent PQflush would block.
  std::size_t budget = 256 * 1024;
  unsigned calls = 32;
  while (true) {
    const int pending = PQflush(conn);
    if (pending < 0) {
      return fail(td::Status::Error(ConnectionLost, std::string(PQerrorMessage(conn))));
    }
    if (pending > 0) {
      ++op_->reply.write_waits;
      return;
    }
    if (op_->phase != Phase::Copy) {
      return read_results();
    }
    if (budget == 0 || calls-- == 0) {
      return yield();
    }
    auto& op = *op_;
    const auto& chunks = *op.request.chunks;
    const bool end = op.chunk == chunks.size();
    std::size_t n = 0;
    int accepted;
    if (end) {
      accepted = PQputCopyEnd(conn, nullptr);
      op.may_have_committed = !transaction_ && accepted != 0;
    } else {
      const auto& chunk = chunks[op.chunk];
      n = std::min({chunk.size() - op.offset, budget, std::size_t{65536}});
      accepted = n == 0 ? 1 : PQputCopyData(conn, chunk.data() + op.offset, static_cast<int>(n));
    }
    if (accepted < 0) {
      return fail(td::Status::Error(ConnectionLost, std::string(PQerrorMessage(conn))));
    }
    if (!accepted) {
      ++op.reply.write_waits;
      continue;  // flush, then retry this exact chunk or end marker
    }
    if (end) {
      op.phase = Phase::FinishingCopy;
    } else {
      budget -= n;
      op.offset += n;
      if (op.offset == chunks[op.chunk].size()) {
        ++op.chunk;
        op.offset = 0;
      }
    }
  }
}

void PgConnectionActor::read_results() {
  auto* conn = connection_.get();
  while (!PQisBusy(conn)) {
    Result result(PQgetResult(conn), PQclear);
    if (!result) {
      return complete();
    }
    const auto status = PQresultStatus(result.get());
    if (status == PGRES_COPY_IN) {
      op_->may_have_committed = false;  // Disconnect aborts COPY until its end marker is sent.
      if (op_->request.kind == Kind::Copy && op_->phase == Phase::Query) {
        op_->phase = Phase::Copy;
        return drive();
      }
      return fail(td::Status::Error(InvalidRequest, "COPY FROM STDIN requires a Copy request"));
    }
    if (status == PGRES_COPY_OUT || status == PGRES_COPY_BOTH || op_->reply.result) {
      return fail(td::Status::Error(InvalidRequest, "Unexpected PostgreSQL result sequence"));
    }
    op_->reply.result = std::move(result);
  }
}

void PgConnectionActor::complete() {
  PGresult* result = op_->reply.result.get();
  auto* conn = connection_.get();
  if (!result || PQstatus(conn) != CONNECTION_OK) {
    return fail(td::Status::Error(ConnectionLost, "PostgreSQL response incomplete"));
  }
  const auto kind = op_->request.kind;
  const auto status = PQresultStatus(result);
  const auto state = PQtransactionStatus(conn);
  if (status != PGRES_COMMAND_OK && status != PGRES_TUPLES_OK) {
    if (status == PGRES_BAD_RESPONSE || (status == PGRES_FATAL_ERROR && !PQresultErrorField(result, PG_DIAG_SQLSTATE))) {
      return fail(td::Status::Error(ConnectionLost, std::string(PQresultErrorMessage(result))));
    }
    if (kind == Kind::Commit && state == PQTRANS_IDLE) {
      transaction_ = 0;  // e.g. a deferred constraint failed during COMMIT
    }
    // Preserve the server code for callers that must distinguish rejected
    // input from transaction failures independently of the server locale.
    const char* code = PQresultErrorField(result, PG_DIAG_SQLSTATE);
    auto error = td::Status::Error(SqlError, std::string("SQLSTATE ") + (code ? code : "XXXXX") +
                                           ": " + PQresultErrorMessage(result));
    // Keep a drained connection if the server and our lease agree. The
    // transaction owner can still roll back a failed statement.
    if (state != (transaction_ ? PQTRANS_INERROR : PQTRANS_IDLE)) {
      disconnect();
    }
    return finish(std::move(error));
  }

  if (kind == Kind::Begin) {
    transaction_ = ++next_transaction_;
  } else if (kind == Kind::Commit || kind == Kind::Rollback) {
    transaction_ = 0;
    op_->may_have_committed = false;
    if (kind == Kind::Commit && std::string_view(PQcmdStatus(result)) != "COMMIT") {
      return fail(td::Status::Error(SqlError, "PostgreSQL rolled back the transaction"));
    }
  }
  if (state != (transaction_ ? PQTRANS_INTRANS : PQTRANS_IDLE) ||
      (kind == Kind::Copy && op_->phase != Phase::FinishingCopy)) {
    return fail(td::Status::Error(InvalidRequest, "Unexpected transaction or COPY state"));
  }
  op_->reply.transaction = transaction_;
  finish(std::move(op_->reply));
}

void PgConnectionActor::finish(td::Result<Reply> result) {
  if (result.is_error()) {
    // An ErrorResponse can arrive before ReadyForQuery. Preserve a reported
    // unknown outcome even if the connection drops while draining the reply.
    auto* response = op_->reply.result.get();
    const char* sqlstate = response ? PQresultErrorField(response, PG_DIAG_SQLSTATE) : nullptr;
    bool server_unknown = sqlstate && std::string_view(sqlstate) == "40003";
    if (server_unknown || (op_->may_have_committed && result.error().code() != SqlError)) {
      auto code = op_->request.kind == Kind::Commit ? CommitUnknown : OutcomeUnknown;
      auto detail = server_unknown ? "SQLSTATE 40003: " + std::string(PQresultErrorMessage(response))
                                   : result.error().message().str();
      result = td::Status::Error(code, "PostgreSQL outcome unknown. Reconcile before retrying. " + detail);
    }
  }
  auto promise = std::move(op_->promise);
  op_.reset();
  alarm_timestamp() = transaction_ ? td::Timestamp::in(transaction_idle_timeout_) : td::Timestamp::never();
  promise.set_result(std::move(result));
}

void PgConnectionActor::disconnect() {
  unsubscribe();
  connection_.reset();
  transaction_ = 0;
  alarm_timestamp() = td::Timestamp::never();
}

void PgConnectionActor::fail(td::Status error) {
  disconnect();
  if (op_) {
    finish(std::move(error));
  }
}

void PgConnectionActor::alarm() {
  if (op_) {
    fail(td::Status::Error(Timeout, "PostgreSQL deadline expired"));
  } else if (transaction_) {
    disconnect();  // Closing the session rolls back the abandoned lease.
  }
}

void PgConnectionActor::tear_down() {
  fail(td::Status::Error(ConnectionLost, "PostgreSQL actor stopped"));
}
}  // namespace pg
