#include "ShardBatchScanner.h"
#include "vm/cp0.h"
#include "../../tondb-scanner/test/smc-fixture.h"

#include <atomic>

namespace {
using namespace td::actor;

// Exercise the actual range lookup, account parser, interface detectors and
// PostgreSQL writers. Private CTest runs use fewer empty ranges.
ShardStateDataPtr fixture(ton::ShardIdFull shard, bool corrupt) {
  auto state = std::make_shared<ShardStateData>();
  auto empty = vm::CellBuilder().finalize();
  auto code = test_method_dispatcher(123, vm::CellBuilder().store_long(0x70, 8).finalize());
  vm::AugmentedDictionary accounts{256, block::tlb::aug_ShardAccounts};
  for (char digit : std::string("013578acef")) {
    auto addr = block::StdAddress::parse(std::to_string(shard.workchain) + ":" + std::string(64, digit)).move_as_ok();
    if (!ton::shard_contains(shard.shard, addr.addr)) continue;
    const auto key = addr.addr;
    if (corrupt && digit == '5') addr.addr = td::Bits256::zero();
    auto account = test_active_account(addr, code, empty);
    auto value = vm::CellBuilder().store_ref(account).store_zeroes(256 + 64).finalize();
    CHECK(accounts.set(key, vm::load_cell_slice_ref(value)));
  }
  auto& record = state->sstate_;
  record.gen_utime = 1700000000;
  record.shard_id = vm::load_cell_slice_ref(vm::CellBuilder().store_long(ton::shard_prefix_length(shard), 8)
      .store_long(shard.workchain, 32).store_long(shard.shard & (shard.shard - 1), 64).finalize());
  record.accounts = accounts.get_wrapped_dict_root();
  state->config_ = test_smc_config(record.gen_utime);
  return state;
}
}  // namespace

int full_scan_test(const std::string& mode) {
  CHECK(vm::init_op_cp0());
  pqxx::connection db;
  std::vector<ScanRanges> shards;
  const unsigned bits = std::getenv("TEST_FULL_SCAN_WIDTH") ? 16 : 4;
  shards.emplace_back(ton::ShardIdFull{-1, ton::shardIdAll});
  shards.emplace_back(ton::ShardIdFull{0, 0x4000000000000000ULL}, bits);
  shards.emplace_back(ton::ShardIdFull{0, 0xc000000000000000ULL}, bits);
  try {
    lock_scanner(db, true);
    std::string root = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
    if (mode == "scan-other") root[0] = 'B';
    prepare_snapshot(db, 101, root, false, 0, shards);
  } catch (const std::exception& e) {
    LOG(ERROR) << e.what();
    return 2;
  }
  Scheduler scheduler({4});
  ActorOwn<PostgreSQLInsertManager> manager;
  std::atomic_bool done{false};
  scheduler.run_in_context([&] {
    Options options;
    options.seqno_ = 101;
    options.index_account_states_ = options.index_interfaces_ = true;
    options.reload_shard_state_every_batches_ = 0;
    options.max_parallel_batches_ = mode == "scan-corrupt" ? 1 : 4;
    options.watcher_ = td::create_shared_destructor([&] { done.store(true); });
    ScannerInsertConfig config;
    config.source_mc_seqno = options.seqno_;
    manager = create_actor<PostgreSQLInsertManager>("TestManager", config);
    options.insert_manager_ = manager.get();
    for (auto& range : shards) {
      auto state = fixture(range.shard, mode == "scan-corrupt" && range.shard.is_masterchain());
      create_actor<ShardStateScanner>("FixtureShard", ActorId<DbScanner>{}, 0, ReloadShardStateContextPtr{},
                                      std::move(state), options, std::move(range)).release();
    }
  });
  while (!done.load() && scheduler.run(0.05)) {}
  CHECK(done.load());
  scheduler.run_in_context([&] {
    manager.reset();
    SchedulerContext::get().stop();
  });
  scheduler.run();
  return 0;
}
