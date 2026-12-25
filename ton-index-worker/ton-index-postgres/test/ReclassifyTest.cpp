// Integration driver. Only the TON node is replaced, PostgreSQL and the writer are real.
#include "PartitionManagerPostgres.h"
#include "ReclassifyPostgres.h"
#include "ClassificationTaskRunner.h"
#include "td/utils/base64.h"

#include <cstdlib>
#include <iostream>

using namespace mch;
using namespace mch::tasks;

RunReport replay(std::span<const Target> targets) {
  RunReport report;
  auto mode = std::getenv("TEST_REPLAY");
  const std::string fixture = mode ? mode : "";
  for (auto &t : targets) {
    std::cerr << "replay " << t.key() << " " << t.start() << " " << t.end << "\n";
    BlockClassification block;
    for (auto &row : t.inventory) {
      schema::Trace trace{};
      trace.trace_id = row.trace_id;
      trace.root_account = block::StdAddress::parse("0:" + std::string(64, 'B')).move_as_ok();
      trace.mc_seqno_start = row.mc_seqno_start;
      trace.mc_seqno_end = row.mc_seqno_end;
      trace.nodes_ = row.nodes;
      Action a;
      a.action_id = td::base64_encode(row.trace_id.as_slice());
      a.type = "unknown";
      a.accounts = {"0:" + std::string(64, 'A')};
      if (fixture == "invalid-address" && &t == targets.data()) a.accounts = {"0:00"};
      if (fixture == "no-accounts") a.accounts.clear();
      block.traces.push_back({trace, TraceOutcome::classified, {a}, {}});
    }
    if (!block.traces.empty()) {
      auto &last = block.traces.back();
      if (fixture == "fallback" || fixture == t.key()) last.outcome = TraceOutcome::fallback;
      if (fixture == "tick") last.outcome = TraceOutcome::skipped_lone_tick_tock;
      if (fixture == "broken") last.outcome = TraceOutcome::skipped_broken;
      if (fixture == "partial") last.skipped_payload_actions = 1;
      if (fixture == "capped") {
        last.outcome = TraceOutcome::skipped_capped;
        last.capped_summary = CappedTraceSummary{2, true, last.rows.front().accounts};
        last.rows.clear();
      }
      if (fixture == "wrong_start") ++last.trace.mc_seqno_start;
      if (fixture == "wrong_end") ++last.trace.mc_seqno_end;
      if (fixture == "wrong_nodes") ++last.trace.nodes_;
      if (fixture == "duplicate") block.traces.push_back(last);
      if (fixture == "duplicate-action") last.rows.push_back(last.rows.front());
      if (fixture == "missing") block.traces.pop_back();
      if (fixture == "extra") {
        auto extra = last;
        extra.trace.trace_id.set_zero();
        block.traces.push_back(std::move(extra));
      }
    }
    if (fixture == "retention") {
      std::cout << "replayed" << std::endl;
      std::string signal;
      if (!std::getline(std::cin, signal) || signal != "continue") throw std::runtime_error("aborted by test");
    }
    auto &traces = report.blocks[t.end].traces;
    for (auto &row : block.traces) traces.push_back(std::move(row));
  }
  return report;
}

void test_replay_groups() {
  auto target = [&](Seqno start, Seqno end) {
    Target t;
    t.end = end;
    t.trace = "test";
    t.inventory.push_back({{}, start, end, 1});
    return t;
  };
  auto batch = std::vector{target(10, 12), target(11, 11), target(13, 14), target(16, 16)};
  CHECK(replay_group_size(batch, 0) == 3);  // overlap, adjacency, gap
  CHECK(replay_group_size(batch, 27) == 3);
  CHECK(replay_group_size(batch, 28) == 2);
  CHECK(replay_group_size(batch, 30) == 0);
  batch[1].route = Route::cold;
  CHECK(replay_group_size(batch, 0) == 1);
  batch.assign(33, target(10, 10));
  CHECK(replay_group_size(batch, 0) == 32);
  batch.assign(2, target(10, 42));
  CHECK(replay_group_size(batch, 1) == 0);
  CHECK(replay_group_size(batch, 0) == 1);
  batch = {Target{.end = 10}, Target{.end = 11}, Target{.end = 13}};
  CHECK(replay_group_size(batch, 1) == 0);
  CHECK(replay_group_size(batch, 0) == 2);
}

int main(int argc, char **argv) {
  if (!std::getenv("MCH_TEST_FIXTURE")) return 77;
  try {
    if (argc == 2 && std::string_view(argv[1]) == "--test-replay-groups") {
      test_replay_groups();
      return 0;
    }
    Config config{.primary = argv[1]};
    if (argc > 2) config.cold = argv[2];
    if (std::getenv("TEST_ENSURE_PARTITIONS")) {
      pqxx::connection db(config.primary);
      pqxx::nontransaction(db).exec("SET lock_timeout = '500ms'");
      PartitionManagerPostgres manager({.enabled = true, .partition_size_mc_seqnos = 100, .precreate_count = 1});
      manager.ensure_partitions(db, 205, 205);
      return 0;
    }
    int status = 0;
    td::actor::Scheduler scheduler({td::actor::Scheduler::NodeInfo{2, 1}});
    scheduler.run_in_context([&] {
      auto done = td::PromiseCreator::lambda([&](td::Result<td::Unit> result) {
        if (result.is_error()) {
          std::cerr << result.error().message().str() << std::endl;
          status = 1;
        }
        td::actor::SchedulerContext::get().stop();
      });
      td::actor::create_actor<ClassificationTaskRunner>(
          "mch-tasks", std::move(config), td::actor::ActorId<DbScanner>{}, td::actor::ActorId<ParseManager>{},
          ClassifyPolicy{}, nullptr, !std::getenv("TEST_DAEMON"), 0.1, std::move(done), replay).release();
    });
    scheduler.run();
    return status;
  } catch (const std::exception &e) {
    std::cerr << e.what() << std::endl;
    return 1;
  }
}
