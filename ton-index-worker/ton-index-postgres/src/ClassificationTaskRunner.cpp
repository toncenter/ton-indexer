#include "ClassificationTaskRunner.h"

#include "EnginePrep.h"
#include "td/utils/base64.h"

#include <algorithm>
#include <tuple>

using namespace mch::tasks;

namespace {
void sort_targets(std::vector<Target> &targets) {
  std::ranges::sort(targets, {}, [](const Target &t) {
    return std::tuple{t.trace.has_value(), t.start(), t.end,
                      t.trace ? std::string_view(*t.trace) : std::string_view{}};
  });
}

// Lease duration is ten seconds per seqno in the maximum claim.
constexpr std::uint64_t kLeaseSecondsPerSeqno = 10;
constexpr auto kClaim = R"SQL(
WITH c AS (
  SELECT id, mc_seqno, trace_id FROM _classifier_tasks
  WHERE (start_after IS NULL OR start_after <= COALESCE($3::timestamp, now()::timestamp))
    AND (claimed_at IS NULL OR claimed_at < now() - $2::interval)
  ORDER BY mc_seqno, id LIMIT $1 FOR UPDATE SKIP LOCKED)
UPDATE _classifier_tasks t SET claimed_at = now() FROM c WHERE t.id = c.id
RETURNING t.id, t.mc_seqno, t.trace_id, t.claimed_at
)SQL";
constexpr unsigned kBackoffSeconds = 60, kMaxBackoffSeconds = 3600;
constexpr auto kDefer =
    "UPDATE _classifier_tasks SET claimed_at = NULL, start_after = now() + $2::interval WHERE id = ANY($1) AND claimed_at=$3";

unsigned backoff(unsigned attempt) {
  return std::min(kMaxBackoffSeconds, kBackoffSeconds << std::min(attempt, 6u));
}

}  // namespace

namespace mch::tasks {
std::size_t replay_group_size(std::span<const Target> batch, Seqno active_blocks) {
  constexpr Seqno budget = 32;
  if (batch.empty() || active_blocks >= budget) return 0;
  const auto &first = batch.front();
  const auto start = first.start();
  const auto available = budget - active_blocks;
  // A long trace or a group of whole blocks needs the scanner to itself.
  if (active_blocks && (!first.trace || first.end - start >= available)) return 0;
  auto last = first.end;
  std::size_t count = 1;
  for (; count < batch.size() && count < 32; ++count) {
    const auto &next = batch[count];
    if (next.route != first.route || bool(next.trace) != bool(first.trace)) break;
    if (first.trace) {
      // Sorted by start. Never fill gaps between unrelated traces.
      if (next.start() > last + 1 || std::max(last, next.end) - start >= available) break;
    } else if (next.end != last + 1) {
      break;
    }
    last = std::max(last, next.end);
  }
  return count;
}

}  // namespace mch::tasks

ClassificationTaskRunner::ClassificationTaskRunner(
    Config config, td::actor::ActorId<DbScanner> scanner,
    td::actor::ActorId<ParseManager> parser, mch::ClassifyPolicy policy,
    std::shared_ptr<const mch::MchEnginePrep> prep, bool once, double poll_seconds,
    td::Promise<td::Unit> done, ReplayFixture fixture)
    : config_(std::move(config)), scanner_(scanner), parser_(parser),
      policy_(policy), prep_(std::move(prep)), once_(once), poll_seconds_(poll_seconds),
      done_(std::move(done)), fixture_(std::move(fixture)) {}

void ClassificationTaskRunner::start_up() {
  alarm_timestamp() = td::Timestamp::now();
}

void ClassificationTaskRunner::claim() {
  if (!db_) db_.emplace(config_);
  auto txn = db_->queue_transaction();
  // Once mode drains ready work without reclaiming its own deferred rows.
  if (once_ && cutoff_.empty()) cutoff_ = txn.query_value<std::string>("SELECT now()::timestamp");
  const auto rows = txn.exec(kClaim, pqxx::params{
      policy_.run_max_seqnos, std::to_string(policy_.run_max_seqnos * kLeaseSecondsPerSeqno) + " seconds",
      once_ ? cutoff_.c_str() : nullptr});
  targets_.clear();
  if (!rows.empty()) claim_time_ = rows.front()[3].as<std::string>();
  // A trace ID always wins, even on old queue rows containing both columns.
  // Coalesce duplicate rows so all their IDs are acknowledged in one commit.
  std::map<std::string, std::size_t> seen;
  for (const auto &row : rows) {
    const auto id = row[0].as<std::int32_t>();
    if (row[1].is_null() && row[2].is_null()) {
      txn.exec("DELETE FROM _classifier_tasks WHERE id=$1", pqxx::params{id});
      ++malformed_;
      continue;
    }
    const bool trace = !row[2].is_null();
    const auto key = trace ? "trace:" + row[2].as<std::string>() : "block:" + row[1].as<std::string>();
    auto [it, inserted] = seen.emplace(key, targets_.size());
    if (inserted) {
      auto &target = targets_.emplace_back();
      if (trace) {
        target.trace = row[2].as<std::string>();
        if (!decode_trace_id(*target.trace)) target.reason = "invalid_trace";
      } else {
        auto k = row[1].as<std::int64_t>();
        if (k > 0 && k < INT32_MAX) target.end = k;
        else target.reason = "invalid_block";
      }
    }
    targets_[it->second].task_ids.push_back(id);
  }
  txn.commit();
  if (targets_.empty()) {
    if (!rows.empty()) {
      alarm_timestamp() = td::Timestamp::now();
    } else if (once_) {
      auto report = db_->queue_transaction();
      const auto [remaining, claimed, waiting] = report.query1<long long, long long, long long>(
          "SELECT count(*), count(*) FILTER (WHERE claimed_at IS NOT NULL), "
          "count(*) FILTER (WHERE start_after>now() AND claimed_at IS NULL) FROM _classifier_tasks");
      LOG(INFO) << "MCH tasks: runs=" << runs_ << " completed=" << acknowledged_
                << " deferred=" << deferred_ << " failed=" << failed_ << " malformed=" << malformed_
                << " changed_traces=" << changed_ << " unchanged_traces=" << unchanged_
                << " remaining=" << remaining << " claimed=" << claimed << " waiting=" << waiting;
      finish();
    } else {
      alarm_timestamp() = td::Timestamp::in(poll_seconds_);
    }
    return;
  }
  db_->resolve(targets_);
  sort_targets(targets_);
}

void ClassificationTaskRunner::alarm() try {
  claim();
  if (targets_.empty()) return;

  // Once mode reuses the archive window for the entire drain. A daemon
  // refreshes it between claims as the node catches up or prunes history.
  if (once_ && oldest_ && newest_) return prepare_batch();
  if (fixture_) {
    oldest_ = 1;
    newest_ = INT32_MAX - 1;
    return prepare_batch();
  }
  oldest_ = newest_ = 0;
  for (bool oldest : {true, false}) {
    auto reply = td::PromiseCreator::lambda([self = actor_id(this), oldest](td::Result<ton::BlockSeqno> result) {
      td::actor::send_closure(self, &ClassificationTaskRunner::bounds_received, oldest, std::move(result));
    });
    if (oldest) td::actor::send_closure(scanner_, &DbScanner::get_oldest_mc_seqno, std::move(reply));
    else td::actor::send_closure(scanner_, &DbScanner::get_last_mc_seqno, std::move(reply));
  }
} catch (const std::exception &e) {
  fail(e);
}

void ClassificationTaskRunner::bounds_received(bool oldest, td::Result<ton::BlockSeqno> result) try {
  if (result.is_error()) throw std::runtime_error("cannot get node archive bounds");
  (oldest ? oldest_ : newest_) = std::max(1u, result.ok());
  if (oldest_ && newest_) prepare_batch();
} catch (const std::exception &e) {
  fail(e);
}

void ClassificationTaskRunner::prepare_batch() {
  Batch batch(targets_);
  // A claim can mix repairs and individual traces. Only repairs need the full inventory.
  auto traces = std::ranges::find_if(batch, [](const Target &t) { return t.trace.has_value(); });
  db_->inspect(batch.first(traces - batch.begin()));
  db_->inspect(batch.subspan(traces - batch.begin()));
  auto ready = std::remove_if(batch.begin(), batch.end(), [&](Target &t) {
    if (!t.reason.empty()) reject(t, t.reason);
    else if (t.start() < oldest_ || t.end > newest_) reject(t, "history_unavailable");
    else return false;
    return true;
  });
  batch = batch.first(ready - batch.begin());
  if (batch.empty()) {
    alarm_timestamp() = td::Timestamp::now();
    return;
  }
  pending_.push_back(batch);
  if (fixture_) return schedule_replays();
  checks_ = batch.size();
  for (auto &t : batch) {
    auto reply = td::PromiseCreator::lambda([self = actor_id(this), target = &t](
        td::Result<ton::validator::ConstBlockHandle> handle) {
      td::actor::send_closure(self, &ClassificationTaskRunner::block_checked, target, std::move(handle));
    });
    td::actor::send_closure(scanner_, &DbScanner::get_mc_block_handle, t.end, std::move(reply));
  }
}

void ClassificationTaskRunner::block_checked(Target *target, td::Result<ton::validator::ConstBlockHandle> handle) try {
  if (handle.is_error() || td::base64_encode(handle.ok()->id().root_hash.as_slice()) != target->root_hash)
    target->reason = "archive_block_mismatch";
  if (--checks_) return;
  auto &batch = pending_.front();
  auto end = std::remove_if(batch.begin(), batch.end(), [&](const Target &t) {
    if (t.reason.empty()) return false;
    reject(t, t.reason, true);
    return true;
  });
  batch = batch.first(end - batch.begin());
  if (batch.empty()) {
    pending_.pop_front();
    return finish_batch();
  }
  schedule_replays();
} catch (const std::exception &e) {
  fail(e);
}

void ClassificationTaskRunner::schedule_replays() {
  for (std::size_t slot = 0; slot < active_.size() && !pending_.empty(); ++slot) {
    if (!active_[slot].targets.empty()) continue;
    auto &next = pending_.front();
    auto count = replay_group_size(next, active_blocks_);
    if (!count) break;
    auto group = next.first(count);
    next = next.subspan(count);
    if (next.empty()) pending_.pop_front();
    start_replay(slot, group);
  }
}

void ClassificationTaskRunner::finish_batch() {
  flush();
  alarm_timestamp() = td::Timestamp::now();
}

void ClassificationTaskRunner::start_replay(std::size_t slot, Batch group) {
  auto [lo, hi] = std::ranges::minmax_element(group, {}, &Target::end);
  // Preflight checked the live window, archive and partition coverage.
  // Include leading empty blocks as well as each trace's warmup interval.
  mch::ReplayRun run;
  run.mode = mch::RunMode::task;
  run.policy = policy_;
  run.no_insert_below = UINT32_MAX;
  run.scan_from = run.classify_from = lo->end;
  run.scan_to = run.classify_to = hi->end;
  for (const auto &t : group) {
    run.scan_from = std::min(run.scan_from, t.start());
    run.expected.insert(run.expected.end(), t.inventory.begin(), t.inventory.end());
  }
  run.selected_only = group.front().trace.has_value();
  auto &active = active_[slot];
  active.targets = group;
  active.blocks = run.scan_to - run.scan_from + 1;
  active_blocks_ += active.blocks;
  ++runs_;
  auto reply = td::PromiseCreator::lambda([self = actor_id(this), slot](td::Result<mch::RunReport> report) {
    td::actor::send_closure(self, &ClassificationTaskRunner::replay_finished, slot, std::move(report));
  });
  if (fixture_) {
    reply.set_value(fixture_(group));
    return;
  }
  auto dir = config_.work / ("task-" + std::to_string(slot));
  std::filesystem::create_directories(dir);
  run.state_dir = dir.string();
  active.scheduler = td::actor::create_actor<IndexScheduler>(
      "taskrun-" + std::to_string(lo->end) + "-" + std::to_string(hi->end),
      scanner_, td::actor::ActorId<InsertManagerInterface>{}, parser_, dir.string(), 0, 0, false, 32,
      QueueState{30000, 30000, 500000, 500000}, 10, nullptr, 0, std::string{}, false,
      std::optional<mch::ReplayRun>{std::move(run)}, prep_, std::move(reply));
  td::actor::send_closure(active.scheduler, &IndexScheduler::run);
}

void ClassificationTaskRunner::replay_finished(std::size_t slot, td::Result<mch::RunReport> result) try {
  auto &active = active_[slot];
  auto group = active.targets;
  active_blocks_ -= active.blocks;
  active = {};
  if (!db_) {
    // Drain in-flight callbacks before reusing the claim's storage after a disconnect.
    if (!active_blocks_) alarm_timestamp() = td::Timestamp::in(poll_seconds_);
    return;
  }
  if (result.is_error()) {
    // Retry a failed group once as individual tasks.
    if (group.size() == 1) reject(group.front(), "replay_error", true);
    else for (auto it = group.rbegin(); it != group.rend(); ++it) pending_.emplace_front(&*it, 1);
  } else {
    // Fill the freed slot before a synchronous SQL flush. Archive workers
    // can process the next group while this actor owns the database.
    if (group.front().trace) schedule_replays();
    auto &blocks = result.ok_ref().blocks;
    for (auto &t : group) {
      auto it = blocks.find(t.end);
      if (it == blocks.end()) {
        reject(t, "missing_replay_result", true);
      } else if (t.trace && group.size() > 1) {
        mch::BlockClassification selected;
        for (auto &row : it->second.traces)
          if (row.trace.trace_id == t.inventory.front().trace_id) selected.traces.push_back(std::move(row));
        collect(t, selected);
      } else {
        collect(t, it->second);
      }
    }
  }
  schedule_replays();
  if (!active_blocks_) finish_batch();
} catch (const std::exception &e) {
  fail(e);
}

void ClassificationTaskRunner::collect(Target &t, const mch::BlockClassification &block) {
  Prepared item;
  try {
    item = prepare_replacement(t, block);
  } catch (const std::runtime_error &e) {
    return reject(t, mch::bounded_reason(e.what()), true);
  }
  constexpr std::size_t max_bytes = 2u << 20;
  if (!writes_.empty() && (!t.trace || writes_.front().target->route != t.route || bytes_ + item.bytes > max_bytes))
    flush();
  bytes_ += item.bytes;
  writes_.push_back(std::move(item));
  if (!t.trace || writes_.size() == 16 || bytes_ >= max_bytes) flush();
}

void ClassificationTaskRunner::flush() {
  if (writes_.empty()) return;
  write_batch(writes_);
  writes_.clear();
  bytes_ = 0;
}

void ClassificationTaskRunner::write_batch(std::span<Prepared> batch) {
  std::optional<std::size_t> changed;
  try {
    changed = db_->write(batch, claim_time_);
  } catch (const Deferred &e) {
    if (e.scope == Deferred::Scope::batch) {
      for (auto &item : batch) reject(*item.target, e.what());
      return;
    }
    if (e.scope == Deferred::Scope::block) {
      // Retry distinct completion blocks separately, never per trace on a busy block.
      auto end = batch.front().target->end;
      auto split = std::stable_partition(batch.begin(), batch.end(),
                                         [&](const auto &item) { return item.target->end == end; });
      if (split == batch.end()) {
        for (auto &item : batch) reject(*item.target, e.what());
      } else {
        write_batch(batch.first(split - batch.begin()));
        write_batch(batch.subspan(split - batch.begin()));
      }
      return;
    }
    if (batch.size() == 1) return reject(*batch.front().target, e.what());
  } catch (const pqxx::sql_error &e) {
    if (fatal_sql(e)) throw;
    auto state = e.sqlstate();
    bool transient = state == "55P03" || state == "57014" || state == "40P01" || state == "40001";
    if (batch.size() == 1) return reject(*batch.front().target, "sql_" + std::string(state), !transient);
  } catch (const ReplacementError &e) {
    if (batch.size() == 1) return reject(*batch.front().target, mch::bounded_reason(e.what()), true);
  }
  // Only definite rollbacks reach this fallback.
  if (!changed) {
    for (auto &item : batch) write_batch({&item, 1});
    return;
  }
  std::size_t traces = 0;
  for (const auto &item : batch) {
    acknowledged_ += item.target->task_ids.size();
    traces += item.traces.size();
    for (auto id : item.target->task_ids) attempts_.erase(id);
  }
  changed_ += *changed;
  unchanged_ += traces - *changed;
}

void ClassificationTaskRunner::reject(const Target &target, const std::string &reason, bool failed) {
  LOG(WARNING) << "Deferring classification for " << target.key() << ": " << reason;
  auto txn = db_->queue_transaction();
  auto &attempt = attempts_[target.task_ids.front()];
  const auto delay = std::to_string(backoff(attempt)) + " seconds";
  auto affected = txn.exec(kDefer, pqxx::params{target.task_ids, delay, claim_time_}).affected_rows();
  txn.commit();
  attempt = std::min(attempt + 1, 6u);
  deferred_ += affected;
  if (failed) failed_ += affected;
}

void ClassificationTaskRunner::finish(td::Status error) {
  if (error.is_error()) done_.set_error(std::move(error));
  else done_.set_value(td::Unit());
  stop();
}

void ClassificationTaskRunner::fail(const std::exception &error) {
  if (!once_ && mch::is_connection_error(std::current_exception())) {
    // Keep uncertain claims leased. Only a new poll may pick them up after expiry.
    LOG(WARNING) << "Task connection lost: " << error.what();
    db_.reset();
    pending_.clear();
    writes_.clear();
    bytes_ = 0;
    if (!active_blocks_) alarm_timestamp() = td::Timestamp::in(poll_seconds_);
    return;
  }
  auto code = dynamic_cast<const std::invalid_argument *>(&error) ? 2 : 1;
  finish(td::Status::Error(code, td::Slice(error.what())));
}
