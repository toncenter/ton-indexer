#include "FailoverWatchdog.h"
#include "InsertManagerPostgres.h"

#include "td/utils/base64.h"
#include "vm/cells/CellBuilder.h"

#include <filesystem>

namespace {
using namespace td::actor;

ParsedBlockPtr fixture(std::uint32_t seqno) {
  auto parsed = std::make_shared<ParsedBlock>();
  parsed->jetton_wallet_states_.emplace();
  parsed->nft_item_states_.emplace();
  const td::Bits256 hash = vm::CellBuilder{}.store_long(seqno, 32).finalize()->get_hash().bits();
  auto& mc = parsed->blocks_.emplace_back();
  mc.workchain = -1;
  mc.seqno = seqno;
  mc.mc_block_seqno = seqno;
  mc.global_id = -239;
  mc.end_lt = seqno * 10;
  mc.gen_utime = 1700000000 + seqno;
  mc.root_hash = mc.file_hash = mc.rand_seed = mc.created_by = td::base64_encode(hash.as_slice());
  mc.global_balance = td::make_refint(seqno);
  auto& account = parsed->account_states_.emplace_back();
  account.account = block::StdAddress(0, hash);
  account.account_status = "uninit";
  account.balance.grams = td::make_refint(seqno);
  account.hash = hash;
  account.last_trans_hash = hash;
  account.last_trans_lt = seqno;
  account.timestamp = mc.gen_utime;
  parsed->account_interfaces_[account.account] = {};
  return parsed;
}

class Test final : public Actor {
 public:
  Test(std::string dsn, std::string state, int first, int last, std::string mode)
      : dsn_(std::move(dsn)), state_(std::move(state)), first_(first), last_(last), mode_(std::move(mode)) {}

 private:
  std::string dsn_, state_;
  int first_, last_;
  std::string mode_;

  void start_up() override { run().start_immediate().detach(); }

  Task<td::Unit> run() {
    using Manager = InsertManagerPostgres;
    Manager::Credential credential;
    credential.conn_str = dsn_;
    std::optional<std::string> state;
    if (state_ != "-") state = state_;
    const auto layout = storage::resolve(storage::read_role(dsn_),
        state ? std::optional{storage::read_role(*state)} : std::nullopt, false);
    if (layout.state == storage::StateTarget::Local) state = dsn_;
    auto baseline = std::make_shared<FailoverBaseline>();
    PartitionManagerConfig config;
    if (mode_ == "rotate" || mode_ == "keep") {
      config = {.enabled = true, .partition_size_mc_seqnos = 5,
                .retention_mc_seqnos = mode_ == "rotate" ? 10u : 0u, .precreate_count = 1,
                .before_drop_split_guard = 2, .trace_split_safe_guard = 1};
    }
    auto manager = create_actor<Manager>("Manager", credential, config, layout,
        std::optional<Manager::ArchiveRange>{}, baseline, false, false, state, 0);
    send_closure(manager, &Manager::set_parallel_inserts_actors, 12);
    auto [pending, result] = StartedTask<InsertManagerInterface::ResumeState>::make_bridge();
    send_closure(manager, &Manager::get_resume_seqno, std::move(result), first_, 0);
    auto resume = co_await std::move(pending);
    LOG(INFO) << "First MC " << resume.next_seqno;
    auto response = std::make_shared<td::Promise<std::int32_t>>();
    // Exercise the returning writer's lease check before the watchdog notices a new epoch.
    auto watcher = create_actor<FailoverWatchdog>("Watchdog", dsn_, state,
        [response, shutdown = mode_ == "shutdown"](td::Promise<std::int32_t> p) {
          if (!shutdown) return p.set_value(0);
          *response = std::move(p);
          SchedulerContext::get().stop();
        }, baseline, FailoverWatchdog::Options{mode_ == "handoff" ? 120.0 : 0.15, 2});

    using Result = InsertManagerInterface::InsertResult;
    std::vector<StartedTask<Result>> jobs;
    auto send = [&](unsigned i) {
      jobs.push_back(ask(manager.get(), &Manager::insert, i, fixture(i), true, td::Promise<QueueState>{}));
    };
    const bool gap = mode_ == "gap";
    for (auto n = resume.next_seqno + gap; n <= last_; ++n) send(n);
    if (gap) {
      while (!std::filesystem::exists("release")) co_await coro_sleep(td::Timestamp::in(.05));
      send(resume.next_seqno);
    }
    for (auto& job : jobs) (co_await std::move(job).wrap()).ensure();
    if (mode_ == "handoff") {
      LOG(INFO) << "Waiting for next block";
      while (!std::filesystem::exists("release")) co_await coro_sleep(td::Timestamp::in(.05));
      send(last_ + 1);
      (co_await std::move(jobs.back()).wrap()).ensure();
    }
    if (mode_ == "hold" || mode_ == "shutdown" || config.enabled) {
      LOG(INFO) << "Ready for failover";
      co_await coro_sleep(td::Timestamp::in(90));
    }
    if (!jobs.empty()) {
      pqxx::connection db(dsn_);
      for (int i = 0; i < 100; ++i) {
        if (pqxx::read_transaction(db).query_value<int>(
            "SELECT finalized_mc_seqno FROM _ton_indexer_progress") >= last_) break;
        co_await coro_sleep(td::Timestamp::in(.05));
      }
    }
    SchedulerContext::get().stop();
    co_return td::Unit{};
  }
};
}  // namespace

int main(int argc, char** argv) {
  CHECK(argc == 6);
  td::actor::Scheduler scheduler({6});
  scheduler.run_in_context([&] {
    td::actor::create_actor<Test>("LiveTest", argv[1], argv[2], std::stoi(argv[3]), std::stoi(argv[4]), argv[5]).release();
  });
  scheduler.run();
}
