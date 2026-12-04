#include "td/utils/port/signals.h"
#include "td/utils/OptionParser.h"
#include "td/utils/format.h"
#include "td/utils/logging.h"
#include "td/utils/check.h"
#include "td/utils/port/path.h"
#include "td/utils/misc.h"
#include <atomic>

#include "crypto/vm/cp0.h"

#include "InsertManagerClickhouse.h"
#include "GramstatStorage.h"
#include "DataParser.h"
#include "DbScanner.h"
#include "TraceAssembler.h"
#include "IndexScheduler.h"
#include "smc-interfaces/DexPools.h"
#include "PoolCache.h"
#include "SnapshotWriter.h"


int main(int argc, char *argv[]) {
  SET_VERBOSITY_LEVEL(verbosity_INFO);
  td::set_default_failure_signal_handler().ensure();

  CHECK(vm::init_op_cp0());

  td::actor::ActorOwn<DbScanner> db_scanner_;
  td::actor::ActorOwn<ParseManager> parse_manager_;
  td::actor::ActorOwn<InsertManagerClickhouse> insert_manager_;
  td::actor::ActorOwn<IndexScheduler> index_scheduler_;

  // options
  td::uint32 threads = 7;
  td::uint32 io_workers = 1;
  td::int32 stats_timeout = 1;
  std::string db_root;
  std::string working_dir;
  td::uint64 celldb_cache_size = 0;
  td::uint32 last_known_seqno = 0;
  td::uint32 from_seqno = 0;
  td::uint32 to_seqno = 0;
  bool force_index = false;
  InsertManagerClickhouse::Credential credential;
  std::string dex_snapshots_database;
  bool testnet = false;
  bool gramstat = false;
  std::string gramstat_db = "gramstat";

  std::uint32_t max_active_tasks = 7;
  std::uint32_t max_insert_actors = 12;
  
  std::int32_t max_queue_size{-1};
  std::int32_t max_batch_size{-1};
  QueueState max_queue{10000, 100000, 100000, 100000};
  QueueState batch_size{2000, 2000, 10000, 10000};

  td::OptionParser p;
  p.set_description("Parse TON DB and insert data into Clickhouse");
  p.add_option('\0', "help", "prints_help", [&]() {
    char b[10240];
    td::StringBuilder sb(td::MutableSlice{b, 10000});
    sb << p;
    std::cout << sb.as_cslice().c_str();
    std::exit(2);
  });
  p.add_option('D', "db", "Path to TON DB folder", [&](td::Slice fname) { 
    db_root = fname.str();
  });
  p.add_option('W', "working-dir", "Path to index working dir for secondary rocksdb logs", [&](td::Slice fname) { 
    working_dir = fname.str();
  });
  p.add_checked_option('\0', "celldb-cache-size", "CellDB RocksDB block cache in bytes (0: upstream default)", [&](td::Slice value) {
    TRY_RESULT(size, td::to_integer_safe<td::uint64>(value));
    celldb_cache_size = size;
    return td::Status::OK();
  });
  p.add_option('\0', "ch", "Clickhouse connection string",  [&](td::Slice value) {
    credential.set_conn_str(value.str());
  });
  p.add_option('\0', "gramstat", "Collect Gramstat metrics (account deltas, deployments)", [&] {
    gramstat = true;
  });
  p.add_checked_option('\0', "gramstat-db", "ClickHouse database for Gramstat metrics (default: gramstat)", [&](td::Slice value) {
    if (!gramstat::valid_database_name(value.str())) {
      return td::Status::Error("--gramstat-db must match [A-Za-z_][A-Za-z0-9_]*");
    }
    gramstat_db = value.str();
    return td::Status::OK();
  });
  p.add_checked_option('\0', "dex-snapshots-database", "Database on the same server for DEX pool snapshots (e.g. dex_snapshots); "
                       "also turns on STON.fi pool detection", [&](td::Slice value) {
    for (char c : value) {
      if (!std::isalnum(static_cast<unsigned char>(c)) && c != '_') {
        return td::Status::Error("--dex-snapshots-database must be [A-Za-z0-9_]");
      }
    }
    dex_snapshots_database = value.str();
    return td::Status::OK();
  });
  p.add_checked_option('f', "from", "Masterchain seqno to start indexing from", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --from: not a number");
    }
    from_seqno = v;
    return td::Status::OK();
  });
  p.add_checked_option('\0', "to", "Masterchain seqno to end indexing", [&](td::Slice value) { 
    int v;
    try {
      v = std::stoi(value.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --to: not a number");
    }
    to_seqno = v;
    return td::Status::OK();
  });
  p.add_option('\0', "force", "Ignore existing seqnos and force reindex", [&]() {
    force_index = true;
    LOG(WARNING) << "Force reindexing enabled";
  });
  p.add_checked_option('\0', "max-active-tasks", "Max active reading tasks", [&](td::Slice fname) {
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-active-tasks: not a number");
    }
    max_active_tasks = v;
    return td::Status::OK();
  });

  // queue settings
  p.add_checked_option('\0', "max-queue-blocks", "Max blocks in insert queue", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-queue-blocks: not a number");
    }
    max_queue.mc_blocks_ = v;
    max_queue.blocks_ = v;
    return td::Status::OK();
  });
  p.add_checked_option('\0', "max-queue-txs", "Max transactions in insert queue", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-queue-txs: not a number");
    }
    max_queue.txs_ = v;
    return td::Status::OK();
  });
  p.add_checked_option('\0', "max-queue-msgs", "Max messages in insert queue", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-queue-msgs: not a number");
    }
    max_queue.msgs_ = v;
    return td::Status::OK();
  });

  // insert manager settings
  p.add_checked_option('\0', "max-insert-actors", "Number of parallel insert actors (default: 3)", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-insert-actors: not a number");
    }
    max_insert_actors = v;
    return td::Status::OK();
  });
  p.add_checked_option('\0', "max-batch-blocks", "Max blocks in batch", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-batch-blocks: not a number");
    }
    batch_size.mc_blocks_ = v;
    batch_size.blocks_ = v;
    return td::Status::OK();
  });
  p.add_checked_option('\0', "max-batch-txs", "Max transactions in batch", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-batch-txs: not a number");
    }
    batch_size.txs_ = v;
    return td::Status::OK();
  });
  p.add_checked_option('\0', "max-batch-msgs", "Max messages in batch", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-batch-msgs: not a number");
    }
    batch_size.msgs_ = v;
    return td::Status::OK();
  });

  p.add_checked_option('\0', "max-queue-size", "Max size of insert queue", [&](td::Slice fname) {
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-queue-size: not a number");
    }
    max_queue_size = v;
    return td::Status::OK();
  });
  p.add_checked_option('\0', "max-batch-size", "Max size of batch", [&](td::Slice fname) {
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --max-queue-size: not a number");
    }
    max_batch_size = v;
    return td::Status::OK();
  });

  // scheduler settings
  p.add_checked_option('t', "threads", "Scheduler threads (default: 7)", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --threads: not a number");
    }
    threads = v;
    return td::Status::OK();
  });
  p.add_checked_option('\0', "io-workers", "Scheduler IO workers (default: 1)", [&](td::Slice fname) {
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --io-workers: not a number");
    }
    io_workers = v;
    return td::Status::OK();
  });
  p.add_checked_option('\0', "stats-freq", "Pause between printing stats in seconds", [&](td::Slice fname) { 
    int v;
    try {
      v = std::stoi(fname.str());
    } catch (...) {
      return td::Status::Error(ton::ErrorCode::error, "bad value for --stats-freq: not a number");
    }
    stats_timeout = v;
    return td::Status::OK();
  });
  auto S = p.run(argc, argv);
  if (S.is_error()) {
    LOG(ERROR) << "failed to parse options: " << S.move_as_error();
    std::_Exit(2);
  }
  if (working_dir.size() == 0) {
    LOG(ERROR) << "Please specify working directory with -W or --working-dir";
    std::_Exit(2);
  }
  const bool bounded_archive_range = from_seqno > 0 && to_seqno > 0;
  const float db_catch_up_interval = bounded_archive_range ? 60.0f : 1.0f;
  td::mkpath(working_dir + "/").ensure();

  if (max_queue_size > 0) {
    max_queue.mc_blocks_ = max_queue_size;
    max_queue.blocks_ = max_queue_size;
    max_queue.txs_ = max_queue_size;
    max_queue.msgs_ = max_queue_size;
    max_queue.traces_ = max_queue_size;
  }

  if (max_batch_size > 0) {
    batch_size.mc_blocks_ = max_batch_size;
    batch_size.blocks_ = max_batch_size;
    batch_size.txs_ = max_batch_size;
    batch_size.msgs_ = max_batch_size;
    batch_size.traces_ = max_batch_size;
  }

  NftItemDetectorR::is_testnet = testnet;
  if (!dex_snapshots_database.empty()) {
    try {
      auto options = credential.get_clickhouse_options();
      options.SetDefaultDatabase("default");
      clickhouse::Client client(options);
      dex_snapshots::create_schema(client, dex_snapshots_database);
      dex_snapshots::restore_pool_cache(client, dex_snapshots_database);
    } catch (const std::exception& e) {
      LOG(FATAL) << "Failed to restore DEX pool identities: " << e.what();
    }
    enable_dex_snapshots();
  }

  auto finish_requested = std::make_shared<std::atomic_bool>(false);
  auto watcher = td::create_shared_destructor([finish_requested] {
    finish_requested->store(true);
  });

  td::actor::Scheduler scheduler({td::actor::Scheduler::NodeInfo{threads, io_workers}});
  scheduler.run_in_context([&] { insert_manager_ = td::actor::create_actor<InsertManagerClickhouse>("insertmanager", credential, dex_snapshots_database, gramstat, gramstat_db); });
  scheduler.run_in_context([&] { parse_manager_ = td::actor::create_actor<ParseManager>("parsemanager"); });
  scheduler.run_in_context([&] {
    db_scanner_ = td::actor::create_actor<DbScanner>("scanner", db_root, dbs_secondary,
                                                     working_dir + "/secondary_logs", db_catch_up_interval,
                                                     !bounded_archive_range, celldb_cache_size);
  });

  scheduler.run_in_context([&, watcher = std::move(watcher)] { index_scheduler_ = td::actor::create_actor<IndexScheduler>("indexscheduler", db_scanner_.get(), 
    insert_manager_.get(), parse_manager_.get(), working_dir, from_seqno, to_seqno, force_index, max_active_tasks, max_queue,
    stats_timeout, watcher, 50, std::string{}, gramstat);
  });
  scheduler.run_in_context([&] { 
    td::actor::send_closure(insert_manager_, &InsertManagerClickhouse::set_parallel_inserts_actors, max_insert_actors);
    td::actor::send_closure(insert_manager_, &InsertManagerClickhouse::set_insert_batch_size, batch_size);
    td::actor::send_closure(insert_manager_, &InsertManagerClickhouse::print_info);
  });
  scheduler.run_in_context([&] {
    td::actor::send_closure(index_scheduler_, &IndexScheduler::run);
  });
  
  while(!finish_requested->load() && scheduler.run(1)) {
    // do something
  }
  if (finish_requested->load()) {
    scheduler.run_in_context([&] {
      index_scheduler_.reset();
      insert_manager_.reset();
      parse_manager_.reset();
      db_scanner_.reset();
      td::actor::SchedulerContext::get().stop();
    });
    scheduler.run();
  }
  LOG(INFO) << "Done!";
  return 0;
}
