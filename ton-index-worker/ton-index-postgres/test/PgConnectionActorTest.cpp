#include "PgConnectionActor.h"

#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>

#include "td/actor/coro.h"

namespace {
using namespace td::actor;
using Id = ActorId<pg::PgConnectionActor>;
using Kind = pg::Request::Kind;

ActorOwn<pg::PgConnectionActor> open_connection(double timeout = 5) {
  return create_actor<pg::PgConnectionActor>(ActorOptions().with_name("Postgres").with_poll(), "", timeout);
}

Task<pg::Reply> send(Id db, pg::Request request) {
  co_return co_await ask(db, &pg::PgConnectionActor::execute, std::move(request));
}

Task<pg::Reply> query(Id db, std::string sql, std::uint64_t tx = 0, double timeout = 10) {
  co_return co_await send(db, {.sql = std::move(sql), .transaction = tx, .timeout = timeout});
}

Task<std::string> scalar(Id db, std::string sql, std::uint64_t tx = 0) {
  auto reply = co_await query(db, std::move(sql), tx);
  CO_TRY_BOOL(PQntuples(reply.result.get()) == 1 && PQnfields(reply.result.get()) == 1);
  co_return std::string(PQgetvalue(reply.result.get(), 0, 0));
}

template <typename TaskType>
Task<td::Unit> expect_error(TaskType task, int code) {
  auto result = co_await std::move(task).wrap();
  if (result.is_ok()) {
    co_return td::Status::Error("Expected an error");
  }
  if (result.error().code() != code) {
    co_return result.move_as_error();
  }
  co_return td::Unit{};
}

Task<td::Unit> exercise(Id db, Id other) {
  auto pid = co_await scalar(db, "SELECT pg_backend_pid()");
  CO_TRY_BOOL(pid != co_await scalar(other, "SELECT pg_backend_pid()"));
  pg::Request bound{.sql = "SELECT $1::text || coalesce($2::text, 'null')",
                    .params = {"quoted' value ", std::nullopt}};
  auto text = co_await send(db, std::move(bound));
  CO_TRY_BOOL(std::string_view(PQgetvalue(text.result.get(), 0, 0)) == "quoted' value null");
  co_await query(db, "CREATE TEMP TABLE items(id integer PRIMARY KEY, value text)");
  auto tx = (co_await send(db, {.kind = Kind::Begin})).transaction;
  CO_TRY_BOOL(tx != 0);
  co_await expect_error(query(db, "SELECT 1"), pg::Busy);
  co_await expect_error(query(db, "SELECT 1", tx + 1), pg::Busy);
  co_await query(db, "INSERT INTO items VALUES(1,'test')", tx);
  co_await send(db, {.kind = Kind::Rollback, .transaction = tx});
  CO_TRY_BOOL(co_await scalar(db, "SELECT count(*) FROM items") == "0");
  co_await expect_error(query(db, "SELECT 1", tx), pg::Busy);

  tx = (co_await send(db, {.kind = Kind::Begin})).transaction;
  auto bad = std::make_shared<pg::Chunks>();
  bad->push_back("1\tfirst\n1\tduplicate\n");
  co_await expect_error(send(db, {.kind = Kind::Copy, .sql = "COPY items FROM STDIN", .chunks = bad,
                                  .transaction = tx}), pg::SqlError);
  co_await send(db, {.kind = Kind::Rollback, .transaction = tx});
  CO_TRY_BOOL(pid == co_await scalar(db, "SELECT pg_backend_pid()"));

  // A definite, deferred COMMIT error must not be reported as a lost reply.
  co_await query(db, "CREATE TEMP TABLE deferred_keys(id int UNIQUE DEFERRABLE INITIALLY DEFERRED)");
  tx = (co_await send(db, {.kind = Kind::Begin})).transaction;
  co_await query(db, "INSERT INTO deferred_keys VALUES(1),(1)", tx);
  co_await expect_error(send(db, {.kind = Kind::Commit, .transaction = tx}), pg::SqlError);
  CO_TRY_BOOL(co_await scalar(db, "SELECT count(*) FROM deferred_keys") == "0");
  CO_TRY_BOOL(pid == co_await scalar(db, "SELECT pg_backend_pid()"));

  // A real slow consumer. A blocking client here would stall the other connection.
  co_await query(db, "CREATE FUNCTION pg_temp.slow() RETURNS trigger LANGUAGE plpgsql AS "
                     "'BEGIN PERFORM pg_sleep(0.8); RETURN NEW; END'");
  co_await query(db, "CREATE TRIGGER slow BEFORE INSERT ON items FOR EACH ROW "
                     "WHEN (NEW.id=0) EXECUTE FUNCTION pg_temp.slow()");
  auto data = std::make_shared<pg::Chunks>();
  data->emplace_back();
  const std::string payload(512, 'x');
  for (int i = 0; i < 65536; ++i) {
    if (i % 1024 == 0) {
      data->emplace_back();
    }
    data->back() += std::to_string(i) + "\t" + payload + "\n";
  }
  tx = (co_await send(db, {.kind = Kind::Begin})).transaction;
  auto copying = send(db, {.kind = Kind::Copy, .sql = "COPY items FROM STDIN", .chunks = data,
                           .transaction = tx}).start();
  co_await coro_sleep(td::Timestamp::in(0.15));
  co_await expect_error(query(db, "SELECT 1", tx), pg::Busy);
  co_await query(other, "SELECT 1", 0, 0.4);
  auto copied = co_await std::move(copying);
  CO_TRY_BOOL(copied.write_waits > 0);
  CO_TRY_BOOL(std::string_view(PQcmdTuples(copied.result.get())) == "65536");
  co_await send(db, {.kind = Kind::Commit, .transaction = tx});
  CO_TRY_BOOL(co_await scalar(db, "SELECT count(*) FROM items WHERE id BETWEEN 0 AND 65535 "
                                 "AND value=repeat('x',512)") == "65536");
  CO_TRY_BOOL(pid == co_await scalar(db, "SELECT pg_backend_pid()"));
  std::cout << "65536 rows, " << copied.write_waits << " write waits, rollback and parallel query OK" << std::endl;

  auto sleeping = query(db, "SELECT pg_sleep(10)").start();
  co_await coro_sleep(td::Timestamp::in(0.1));
  co_await query(other, "SELECT pg_terminate_backend(" + pid + ")");
  co_await expect_error(std::move(sleeping), pg::ConnectionLost);
  CO_TRY_BOOL(pid != co_await scalar(db, "SELECT pg_backend_pid()"));
  co_await expect_error(query(db, "SELECT pg_sleep(1)", 0, 0.1), pg::Timeout);
  co_await query(db, "CREATE TEMP TABLE slow_copy(id int, value text)");
  co_await query(db, "CREATE FUNCTION pg_temp.pause() RETURNS trigger LANGUAGE plpgsql AS "
                     "'BEGIN PERFORM pg_sleep(1); RETURN NEW; END'");
  co_await query(db, "CREATE TRIGGER slow BEFORE INSERT ON slow_copy FOR EACH STATEMENT "
                     "EXECUTE FUNCTION pg_temp.pause()");
  co_await expect_error(send(db, {.kind = Kind::Copy, .sql = "COPY slow_copy FROM STDIN",
                                  .chunks = data, .timeout = 0.1}), pg::Timeout);
  CO_TRY_BOOL(co_await scalar(db, "SELECT 42") == "42");
  std::cout << "disconnect, timeout and reconnect OK" << std::endl;
  co_return td::Unit{};
}

// The test proxy closes its side after the server has committed and before
// forwarding CommandComplete. A fresh connection must see exactly one row.
Task<td::Unit> lost_commit(Id db) {
  auto tx = (co_await send(db, {.kind = Kind::Begin})).transaction;
  co_await query(db, "CREATE TABLE pg_actor_commit_probe (id int PRIMARY KEY)", tx);
  co_await query(db, "INSERT INTO pg_actor_commit_probe VALUES (1)", tx);
  co_await expect_error(send(db, {.kind = Kind::Commit, .transaction = tx}), pg::CommitUnknown);
  CO_TRY_BOOL(co_await scalar(db, "SELECT count(*) FROM pg_actor_commit_probe") == "1");
  co_await query(db, "DROP TABLE pg_actor_commit_probe");
  std::cout << "committed row visible after lost COMMIT reply, CommitUnknown OK" << std::endl;
  co_return td::Unit{};
}

Task<td::Unit> switchover(Id db) {
  std::string primary = "SELECT inet_server_addr()::text WHERE NOT pg_is_in_recovery()";
  auto before = co_await scalar(db, primary);
  std::cout << "SWITCH_READY" << std::endl;
  auto interrupted = co_await query(db, "SELECT pg_sleep(90)", 0, 100).wrap();
  CO_TRY_BOOL(interrupted.is_error() && interrupted.error().code() == pg::ConnectionLost);
  for (int i = 0; i < 60; ++i) {
    auto after = co_await scalar(db, primary).wrap();
    if (after.is_ok() && after.ok() != before) {
      co_await query(db, "CREATE TEMP TABLE writable(i int)");
      std::cout << "primary changed, reconnected and writable" << std::endl;
      co_return td::Unit{};
    }
    co_await coro_sleep(td::Timestamp::in(0.5));
  }
  co_return td::Status::Error("Primary did not change");
}

class Suite final : public Actor {
 public:
  Suite(std::string mode, int& status) : mode_(std::move(mode)), status_(status) {}

 private:
  void start_up() override {
    run().start_immediate().detach();
  }
  Task<td::Unit> test() {
    auto db = open_connection(mode_ == "connect-timeout" ? 0.15 : 5);
    if (mode_ == "connect-timeout") {
      co_await expect_error(query(db.get(), "SELECT 1"), pg::Timeout);
      std::cout << "connection timeout OK" << std::endl;
    } else if (mode_ == "lost-commit") {
      co_await lost_commit(db.get());
    } else if (mode_ == "switchover") {
      co_await switchover(db.get());
    } else if (mode_ == "exercise") {
      auto other = open_connection();
      co_await exercise(db.get(), other.get());
    } else {
      co_return td::Status::Error("Expected exercise, lost-commit, connect-timeout or switchover");
    }
    co_return td::Unit{};
  }
  Task<td::Unit> run() {
    auto outcome = co_await test().wrap();
    if (outcome.is_error()) {
      LOG(ERROR) << outcome.move_as_error();
    } else {
      status_ = 0;
    }
    co_await yield_on_current();
    SchedulerContext::get().stop();
    co_return td::Unit{};
  }

  std::string mode_;
  int& status_;
};
}  // namespace

int main(int argc, char** argv) {
  if (argc != 2) {
    return 2;
  }
  int status = 1;
  td::actor::Scheduler scheduler({2});
  scheduler.run_in_context([&] { td::actor::create_actor<Suite>("Suite", argv[1], status).release(); });
  scheduler.run();
  return status;
}
