#include "InsertManagerPostgres.h"
#include "StateStartup.h"
#include "td/utils/Random.h"
#include "td/utils/base64.h"

#include <algorithm>
#include <limits.h>
#include <unistd.h>

std::string InsertManagerPostgres::Credential::get_connection_string() const {
  if (conn_str.length()) {
    return conn_str;
  }
  std::string result = (
    "hostaddr=" + host +
    " port=" + std::to_string(port) +
    (user.length() ? " user=" + user : "") +
    (password.length() ? " password=" + password : "") +
    (dbname.length() ? " dbname=" + dbname : "")
  );
  return result;
}


static std::string get_worker_id() {
#ifndef HOST_NAME_MAX
#define HOST_NAME_MAX 64
#endif

  char hostname[HOST_NAME_MAX + 1]{};
  if (gethostname(hostname, HOST_NAME_MAX) != 0) {
    throw std::runtime_error("Failed to get hostname");
  }
  std::string worker_id = std::string{hostname} + "_" + std::to_string(getpid()) + "_" +
                          std::to_string(td::Random::secure_uint64());
  return worker_id;
}

void InsertManagerPostgres::start_up() {
  const auto dsn = credential_.get_connection_string();
  if (archive_) {
    partition_config_.enabled = true;
    partition_config_.precreate_count = 0;
    ensure_partitions(archive_->first, archive_->last);
  } else {
    const auto worker = get_worker_id();
    lease_ = td::actor::create_actor<LeaderLease>("LeaderLease", dsn, worker);
    td::actor::ActorOwn<PartitionMaintenance> maintenance;
    if (layout_.history == storage::Role::Hot && partition_config_.enabled && partition_config_.retention_mc_seqnos) {
      maintenance = td::actor::create_actor<PartitionMaintenance>("PartitionMaintenance", dsn, partition_config_, worker);
    }
    progress_ = td::actor::create_actor<ProgressTracker>("ProgressTracker", dsn, std::move(maintenance));
    live_.emplace(LiveHistory{progress_.get(), worker, {}});
  }
  InsertManagerBase::start_up();
}

// DDL is administrative. Run it only on reaching an unprepared partition,
// before assigning a writer slot. Never do catalog work per live batch.
void InsertManagerPostgres::ensure_partitions(std::uint32_t first, std::uint32_t last) {
  if (!partition_config_.enabled) return;
  if (partitions_ && first >= partitions_->first && last < partitions_->second) return;
  const std::uint64_t size = partition_config_.partition_size_mc_seqnos;
  CHECK(size > 0);
  try {
    pqxx::connection db(credential_.get_connection_string());
    PartitionManagerPostgres manager(partition_config_);
    for (std::uint64_t start = first; start <= last;) {
      const auto end = std::min<std::uint64_t>(last, (start / size + 8) * size - 1);
      manager.ensure_partitions(db, start, end);
      start = end + 1;
    }
    partitions_ = {first / size * size, (last / size + 1 + partition_config_.precreate_count) * size};
  } catch (const std::exception& e) {
    LOG(FATAL) << "Cannot prepare history partitions: " << e.what();
  }
}

void InsertManagerPostgres::insert(std::uint32_t seqno, ParsedBlockPtr block, bool force,
                                   td::Promise<QueueState> queued, td::Promise<InsertResult> inserted) {
  if (!live_) {
    return InsertManagerBase::insert(seqno, std::move(block), force, std::move(queued), std::move(inserted));
  }
  submit({seqno, std::move(block), std::move(inserted)}, force, std::move(queued)).start_immediate().detach();
}

void InsertManagerPostgres::start_live_writers() {
  using namespace td::actor;
  try {
    auto first = static_cast<std::uint32_t>(resume_frontier_) + 1;
    if (resume_state_) {
      auto head = state::take_over(credential_.get_connection_string(), *state_dsn_, live_->leader, *resume_state_);
      first = std::min(first, head.watermark + 1);
      failover_baseline_->epoch = head.epoch;
      failover_baseline_->state_watermark.store(head.watermark);
      state::WriterOptions options{.dsn = *state_dsn_, .max_data_depth = max_data_depth_};
      state_ = create_actor<StateWriter>("StateWriter", std::move(options), std::move(head), failover_baseline_);
      live_->wait_for_state = [writer = state_.get()](std::uint32_t last) -> Task<td::Unit> {
        co_return co_await ask(writer, &StateWriter::wait_for_history, last, 15.0);
      };
    }
    // A predecessor may have committed above a gap since resume().
    read_existing(first, 0);
    if (failover_baseline_) failover_baseline_->finalized_mc_seqno.store(resume_frontier_);
  } catch (const std::exception& e) {
    LOG(ERROR) << "Cannot start live writers: " << e.what();
    std::_Exit(2);
  }
}

td::actor::Task<td::Unit> InsertManagerPostgres::submit(InsertTaskStruct task, bool force, td::Promise<QueueState> queued) {
  using td::actor::ask;
  (co_await ask(lease_.get(), &LeaderLease::begin_batch, resume_frontier_).wrap()).ensure();
  // One lease reference per block covers both writers, including state-only recovery.
  if (!existing_) start_live_writers();

  const auto seqno = task.mc_seqno_;
  auto done = td::make_promise(
      [lease = lease_.get(), inserted = std::move(task.promise_)](td::Result<InsertResult> result) mutable {
        td::actor::send_closure(lease, &LeaderLease::end_batch);
        inserted.set_result(std::move(result));
      });
  if (state_dsn_) {
    const auto it = existing_->find(seqno);
    if (it != existing_->end()) {
      const auto& blocks = task.parsed_block_->blocks_;
      auto mc = std::find_if(blocks.begin(), blocks.end(), [](const auto& b) { return b.workchain == -1; });
      if (mc == blocks.end() || mc->root_hash != it->second.root_hash) {
        LOG(FATAL) << "Conflicting masterchain block at " << seqno;
      }
    }
    for (;;) {
      auto accepted = co_await ask(state_.get(), &StateWriter::push, seqno, task.parsed_block_).wrap();
      accepted.ensure();
      if (accepted.ok()) break;
      (co_await ask(state_.get(), &StateWriter::wait_for_space, seqno).wrap()).ensure();
    }
    if (seqno <= resume_frontier_ || (it != existing_->end() && !it->second.needs_gramstat)) {
      (co_await ask(state_.get(), &StateWriter::wait_until_committed, seqno).wrap()).ensure();
      get_insert_queue_state(std::move(queued));
      done.set_value(InsertResult{true});
      co_return td::Unit{};
    }
  }
  InsertManagerBase::insert(seqno, std::move(task.parsed_block_), force, std::move(queued), std::move(done));
  co_return td::Unit{};
}

void InsertManagerPostgres::create_insert_actor(std::vector<InsertTaskStruct> tasks, td::Promise<InsertResult> done) {
  write_batch(std::move(tasks), std::move(done)).start_immediate().detach();
}

td::actor::Task<td::Unit> InsertManagerPostgres::write_batch(std::vector<InsertTaskStruct> tasks,
                                                            td::Promise<InsertResult> done) {
  if (live_ && partition_config_.enabled) {
    const auto [first, last] = std::minmax_element(tasks.begin(), tasks.end(),
        [](const auto& a, const auto& b) { return a.mc_seqno_ < b.mc_seqno_; });
    ensure_partitions(first->mc_seqno_, last->mc_seqno_);
  }
  if (idle_writers_.empty()) {
    idle_writers_.push_back(td::actor::create_actor<HistoryWriter>(
        "HistoryWriter", credential_.get_connection_string(), archive_ && archive_->force,
        collect_gramstat_, classifier_, layout_.bodies(), live_, existing_));
  }
  auto writer = std::move(idle_writers_.back());
  idle_writers_.pop_back();
  (co_await td::actor::ask(writer.get(), &HistoryWriter::write, std::move(tasks)).wrap()).ensure();
  idle_writers_.push_back(std::move(writer));
  done.set_value(InsertResult{});
  co_return td::Unit{};
}

std::vector<std::uint32_t> InsertManagerPostgres::read_existing(std::int32_t first, std::int32_t last) {
  pqxx::connection db(credential_.get_connection_string());
  pqxx::read_transaction txn(db);
  // Archive can skip complete blocks before classification. Live still needs their roots for replay.
  std::string sql = "SELECT seqno";
  if (live_ || collect_gramstat_) sql += ", root_hash::text";
  if (collect_gramstat_) sql += ", NOT EXISTS (SELECT FROM gramstat.account_deltas WHERE mc_seqno = blocks.seqno)";
  // Constrain both the partition key and the partial masterchain index.
  sql += " FROM blocks WHERE workchain = -1 AND seqno = mc_block_seqno AND mc_block_seqno >= $1 AND seqno >= $1";
  if (last > 0) sql += " AND mc_block_seqno <= " + std::to_string(last) + " AND seqno <= " + std::to_string(last);

  auto existing = std::make_shared<ExistingBlocks>();
  std::vector<std::uint32_t> complete;
  for (const auto& row : txn.exec(sql, pqxx::params{first})) {
    const auto seqno = row[0].as<std::uint32_t>();
    const bool needs_gramstat = collect_gramstat_ && row[2].as<bool>();
    if (live_ || needs_gramstat) {
      existing->emplace(seqno, ExistingBlock{row[1].as<std::string>(), needs_gramstat});
    } else {
      complete.push_back(seqno);
    }
  }
  existing_ = std::move(existing);
  return complete;
}

void InsertManagerPostgres::get_existing_seqnos(td::Promise<std::vector<std::uint32_t>> promise,
                                                std::int32_t from_seqno, std::int32_t to_seqno) {
  try {
    promise.set_result(read_existing(from_seqno, to_seqno));
  } catch (const std::exception& e) {
    promise.set_error(td::Status::Error(ErrorCode::DB_ERROR, PSLICE() << "Error selecting from PG: " << e.what()));
  }
}

void InsertManagerPostgres::ensure_resume_state_initialized(td::Promise<bool> promise, std::int32_t) {
  promise.set_error(td::Status::Error("Forced reindexing requires a bounded archive range"));
}

void InsertManagerPostgres::get_resume_seqno(td::Promise<ResumeState> promise, std::int32_t from, std::int32_t) {
  CHECK(live_);
  resume(std::move(promise), from).start_immediate().detach();
}

td::actor::Task<td::Unit> InsertManagerPostgres::resume(td::Promise<ResumeState> promise, std::int32_t from) {
  using namespace td::actor;
  bool new_history = false;
  const auto dsn = credential_.get_connection_string();
  (co_await ask(lease_.get(), &LeaderLease::wait_for_turn).wrap()).ensure();
  try {
    if (state_dsn_) {
      auto startup = state::initialize(dsn, *state_dsn_, from);
      new_history = startup.new_history;
      resume_state_ = std::move(startup.head);
    } else {
      pqxx::connection db(dsn);
      pqxx::work txn(db);
      if (txn.exec("SELECT 1 FROM _ton_indexer_progress WHERE id=1").empty()) {
        new_history = !txn.exec("INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) "
                                "SELECT 1,$1::integer WHERE NOT EXISTS (SELECT FROM blocks) "
                                "ON CONFLICT (id) DO NOTHING RETURNING id", pqxx::params{std::max(from, 1) - 1}).empty();
        if (!new_history && txn.exec("SELECT 1 FROM _ton_indexer_progress WHERE id=1").empty()) {
          throw std::runtime_error("Missing progress on populated history. Verify the archive before live startup");
        }
      }
      txn.commit();
    }
  } catch (const std::exception& e) {
    LOG(ERROR) << "Cannot initialize live writer: " << e.what();
    std::_Exit(2);
  }
  auto caught_up = co_await td::actor::ask(progress_.get(), &ProgressTracker::catch_up).wrap();
  caught_up.ensure();
  const auto finalized = caught_up.move_as_ok();
  resume_frontier_ = finalized;
  const auto history_next = static_cast<std::uint32_t>(finalized) + 1;
  const auto state_next = resume_state_ ? std::optional{resume_state_->watermark + 1} : std::nullopt;
  const auto next = std::min(history_next, state_next.value_or(history_next));
  if (resume_state_) LOG(INFO) << "State watermark=" << resume_state_->watermark << ", resuming at " << next;
  LOG(INFO) << "Resuming history at " << history_next << " (finalized_mc_seqno=" << finalized << ")";
  promise.set_value(ResumeState{next, new_history, history_next, state_next});
  co_return td::Unit{};
}

void InsertManagerPostgres::get_trace_inventory(std::uint32_t from_seqno, std::uint32_t to_seqno,
                                               td::Promise<std::vector<TraceInventoryRow>> promise) {
  try {
    pqxx::connection c(credential_.get_connection_string());
    promise.set_result(read_trace_inventory(c, from_seqno, to_seqno));
  } catch (const std::exception& e) {
    promise.set_error(td::Status::Error(ErrorCode::DB_ERROR, PSLICE() << "Error reading trace inventory: " << e.what()));
  }
}

void InsertManagerPostgres::get_partitioned_seqno_bounds(
    td::Promise<std::pair<std::uint32_t, std::uint32_t>> promise) {
  try {
    pqxx::connection c(credential_.get_connection_string());
    pqxx::read_transaction txn(c);
    promise.set_result(PartitionManagerPostgres::classification_bounds(txn, false));
  } catch (const std::exception& e) {
    promise.set_error(td::Status::Error(ErrorCode::DB_ERROR, PSLICE() << "Error reading actions partition bounds: " << e.what()));
  }
}

std::vector<InsertManagerInterface::TraceInventoryRow> InsertManagerPostgres::read_trace_inventory(
    pqxx::connection &c, std::uint32_t from_seqno, std::uint32_t to_seqno) {
  pqxx::read_transaction txn(c);
  const auto rows = txn.exec(
      "SELECT trace_id, mc_seqno_start, mc_seqno_end, tx_count FROM traces "
      "WHERE mc_seqno_end BETWEEN $1 AND $2",
      pqxx::params{from_seqno, to_seqno});
  std::vector<TraceInventoryRow> inventory;
  inventory.reserve(rows.size());
  for (const auto& row : rows) {
    auto decoded = td::base64_decode(row[0].as<std::string>());
    if (decoded.is_error() || decoded.ok().size() != 32) {
      throw std::runtime_error("Invalid trace_id in trace inventory");
    }
    TraceInventoryRow trace;
    trace.trace_id.as_slice().copy_from(td::Slice(decoded.ok()));
    trace.mc_seqno_start = row[1].as<std::uint32_t>();
    trace.mc_seqno_end = row[2].as<std::uint32_t>();
    trace.nodes = row[3].as<std::uint32_t>();
    inventory.push_back(std::move(trace));
  }
  return inventory;
}
