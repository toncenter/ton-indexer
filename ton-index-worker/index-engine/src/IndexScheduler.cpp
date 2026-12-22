#include "IndexScheduler.h"
#include "BlockInterfacesDetector.h"
#include "AccountDeltas.h"
#include "Deployments.h"
#include "AccountStateHistory.h"
#include "Statistics.h"
#include "common/delay.h"
#include "td/actor/MultiPromise.h"
#include "td/utils/StringBuilder.h"
#include "td/utils/Time.h"
#include "td/utils/base64.h"
#include "td/utils/filesystem.h"
#include "ton/ton-tl.hpp"
#include <chrono>
#include <exception>

namespace {

const schema::Block* find_masterchain_block(const ParsedBlock& parsed_block) {
    for (const auto& block : parsed_block.blocks_) {
        if (block.workchain == -1) {
            return &block;
        }
    }
    return parsed_block.blocks_.empty() ? nullptr : &parsed_block.blocks_.front();
}

std::int64_t processing_lag_ms(std::int32_t gen_utime) {
    const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
    const auto block_time_ms = static_cast<std::int64_t>(gen_utime) * 1000;
    return std::max<std::int64_t>(0, now_ms - block_time_ms);
}

}  // namespace

void IndexScheduler::start_up() {
    if (run_) {
        for (std::uint32_t i = 0; i < run_->policy.workers; ++i) {
            classify_workers_.push_back(td::actor::create_actor<mch::ClassifyWorker>(
                "classify_worker", prep_, run_->policy));
        }
    }
    trace_assembler_ = td::actor::create_actor<TraceAssembler>("trace_assembler", working_dir_ + "/trace_assembler", !run_);
}

std::string get_time_string(double seconds) {
    int days = int(seconds / (60 * 60 * 24));
    int hours = int(seconds / (60 * 60)) % 24;
    int mins = int(seconds / 60) % 60;
    int secs = int(seconds) % 60;

    td::StringBuilder builder;
    bool flag = false;
    if (days > 0) {
        builder << days << "d ";
        flag = true;
    }
    if (flag || (hours > 0)) {
        builder << hours << "h ";
        flag = true;
    }
    if (flag || (mins > 0)) {
        builder << mins << "m ";
        flag = true;
    }
    builder << secs << "s";
    return builder.as_cslice().str();
}

void IndexScheduler::alarm() {
    update_sync_state();
    const bool event_driven = is_in_sync_ && mc_applied_events_fresh();
    alarm_timestamp() = td::Timestamp::in(is_in_sync_ && !event_driven ? 0.1 : 1.0);

    td::Timestamp now = td::Timestamp::now();
    double dt = 0.0;
    if (last_alarm_timestamp_) {
        dt = now.at() - last_alarm_timestamp_.at();
    }
    last_alarm_timestamp_ = now;

    constexpr double alpha = 0.99; // Decay factor per second

    auto current_count = indexed_total_;

    if (last_indexed_seqno_count_ == 0) {
        last_indexed_seqno_count_ = current_count;
    }

    if (dt > 0) {
        auto delta_count = current_count - last_indexed_seqno_count_;
        double new_tps = static_cast<double>(delta_count) / dt;
        double alpha_dt = std::pow(alpha, dt);
        avg_tps_ = alpha_dt * avg_tps_ + (1 - alpha_dt) * new_tps;
    }

    last_indexed_seqno_count_ = current_count;

    if (next_print_stats_.is_in_past()) {
        print_stats();
        td::actor::send_closure(trace_assembler_, &TraceAssembler::set_gc_floor, static_cast<ton::BlockSeqno>(std::max(contiguous_indexed_seqno_, 0)));
        next_print_stats_ = td::Timestamp::in(stats_timeout_);
    }
    if ((!run_ || run_->mode != mch::RunMode::task) && next_statistics_flush_.is_in_past()) {
        ton::delay_action([working_dir = this->working_dir_, parents = parents_]() {
            auto stats = g_statistics.generate_report_and_reset() + parents->report();
            auto path = working_dir + "/" + "stats.txt";
            auto status = td::atomic_write_file(path, std::move(stats));
            if (status.is_error()) {
                LOG(ERROR) << "Failed to write statistics to " << path << ": " << status.error();
            }
        }, td::Timestamp::now());
        
        next_statistics_flush_ = td::Timestamp::in(60.0);
    }

    request_insert_queue_state();

    if (!event_driven) {
        auto P = td::PromiseCreator::lambda([SelfId = actor_id(this)](td::Result<ton::BlockSeqno> R){
            if (R.is_error()) {
                LOG(ERROR) << "Failed to update last seqno: " << R.move_as_error();
                return;
            }
            td::actor::send_closure(SelfId, &IndexScheduler::got_newest_mc_seqno, R.move_as_ok());
        });
        td::actor::send_closure(db_scanner_, &DbScanner::get_last_mc_seqno, std::move(P));
    }
    try_event_catch_up();
}

void IndexScheduler::request_insert_queue_state() {
    if (run_ && run_->mode == mch::RunMode::task) {
        schedule_next_seqnos();
        return;
    }
    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this)](td::Result<QueueState> R){
        if (R.is_error()) {
            LOG(ERROR) << "Failed to read insert queue state: " << R.move_as_error();
            return;  // the next alarm polls again
        }
        td::actor::send_closure(SelfId, &IndexScheduler::got_insert_queue_state, R.move_as_ok());
    });
    td::actor::send_closure(insert_manager_, &InsertManagerInterface::get_insert_queue_state, std::move(P));
}

const ton::BlockSeqno FIRST_INDEXABLE_MC_SEQNO = 1;

// Startup policy:
// - Bounded archive mode is selected by --from + --to. It does not use
//   _ton_indexer_progress: without --force it reads existing masterchain seqnos
//   from blocks and only writes missing ones; with --force it writes the whole
//   range. In both cases --prewarm only extends the read/TraceAssembler start,
//   not the insert range.
// - Normal mode uses _ton_indexer_progress as the durable source of truth.
//   If the row is missing, it is initialized from --from and indexing starts
//   exactly there. Once the row exists, --from is only a deployment default and
//   is ignored on restart.
// - Without ReplayRun, forced mode starts from CLI --from, but first ensures that the
//   progress row exists so the Postgres trigger can keep advancing it.
// - Masterchain seqno 0 is not readable from the node DB, so all starts are
//   clamped to FIRST_INDEXABLE_MC_SEQNO.
// - Live ReplayRun restores an assembler snapshot and warms the payload buffer from retained history.
// - Without ReplayRun, --prewarm controls how far TraceAssembler may move the start
//   point backwards. If no suitable state exists, the assembler is reset and
//   the same bounded fallback is used.
void IndexScheduler::run() {
    if (run_ && run_->mode == mch::RunMode::task) {
        start_from_seqno(run_->scan_from, true);
        return;
    }
    if (is_bounded_archive_range()) {
        LOG(INFO) << "Bounded archive indexing enabled: from=" << from_seqno_
                  << ", to=" << to_seqno_ << ", prewarm=" << prewarm_count_;
        if (force_index_) {
            LOG(WARNING) << "Force reindexing enabled for bounded archive range";
            const auto start_seqno = prewarm_start_seqno(static_cast<ton::BlockSeqno>(from_seqno_));
            if (run_) {
                run_->scan_from = start_seqno;
                run_->scan_to = static_cast<std::uint32_t>(to_seqno_);
                run_->no_insert_below = static_cast<std::uint32_t>(from_seqno_);
                run_->classify_from = static_cast<std::uint32_t>(from_seqno_);
                run_->classify_to = static_cast<std::uint32_t>(to_seqno_);
            }
            start_from_seqno(start_seqno, true);
            return;
        }

        auto P = td::PromiseCreator::lambda([SelfId = actor_id(this)](td::Result<std::vector<std::uint32_t>> R) {
            td::actor::send_closure(SelfId, &IndexScheduler::process_archive_existing_seqnos, std::move(R));
        });
        td::actor::send_closure(insert_manager_, &InsertManagerInterface::get_existing_seqnos, std::move(P), from_seqno_, to_seqno_);
        return;
    }

    if (force_index_ && !run_) {
        LOG(WARNING) << "Force reindexing enabled";
        const auto start_seqno = from_seqno_ > 0 ? static_cast<ton::BlockSeqno>(from_seqno_) : FIRST_INDEXABLE_MC_SEQNO;
        auto P = td::PromiseCreator::lambda(
            [SelfId = actor_id(this), start_seqno](td::Result<bool> R) {
                td::actor::send_closure(
                    SelfId, &IndexScheduler::process_force_resume_state_initialized, std::move(R), start_seqno);
            });
        td::actor::send_closure(
            insert_manager_, &InsertManagerInterface::ensure_resume_state_initialized, std::move(P), start_seqno);
        return;
    }

    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this)](td::Result<InsertManagerInterface::ResumeState> R) {
        td::actor::send_closure(SelfId, &IndexScheduler::process_resume_seqno, std::move(R));
    });
    td::actor::send_closure(insert_manager_, &InsertManagerInterface::get_resume_seqno, std::move(P), from_seqno_, to_seqno_);
}

void IndexScheduler::process_force_resume_state_initialized(td::Result<bool> R, ton::BlockSeqno start_seqno) {
    if (R.is_error()) {
        LOG(ERROR) << "Error initializing resume state for forced indexing: " << R.move_as_error();
        return;
    }
    if (R.move_as_ok()) {
        LOG(INFO) << "Initialized indexer progress before forced indexing";
    }
    start_from_seqno(start_seqno, true);
}

void IndexScheduler::process_resume_seqno(td::Result<InsertManagerInterface::ResumeState> R) {
    if (R.is_error()) {
        LOG(ERROR) << "Error reading resume seqno: " << R.move_as_error();
        return;
    }

    auto resume_state = R.move_as_ok();
    if (run_) {
        auto P = td::PromiseCreator::lambda(
            [SelfId = actor_id(this), resume_state](td::Result<ton::BlockSeqno> oldest) {
                td::actor::send_closure(SelfId, &IndexScheduler::process_replay_resume, resume_state, std::move(oldest));
            });
        td::actor::send_closure(db_scanner_, &DbScanner::get_oldest_mc_seqno, std::move(P));
        return;
    }
    auto next_seqno = resume_state.next_seqno;
    if (next_seqno < FIRST_INDEXABLE_MC_SEQNO) {
        LOG(WARNING) << "Resume seqno " << next_seqno << " is below first indexable masterchain seqno "
                     << FIRST_INDEXABLE_MC_SEQNO << "; starting from " << FIRST_INDEXABLE_MC_SEQNO;
        next_seqno = FIRST_INDEXABLE_MC_SEQNO;
    }
    LOG(INFO) << "Next seqno from indexer progress: " << next_seqno;

    if (resume_state.initialized_from_cli) {
        LOG(INFO) << "Initialized indexer progress from --from; starting exactly from " << next_seqno;
        start_from_seqno(next_seqno, true);
        return;
    }

    if (from_seqno_ > 0 && from_seqno_ != static_cast<std::int32_t>(next_seqno)) {
        LOG(INFO) << "Ignoring --from " << from_seqno_ << " because persisted indexer progress resumes from "
                  << next_seqno;
    }

    if (next_seqno == FIRST_INDEXABLE_MC_SEQNO) {
        start_from_seqno(next_seqno, true);
        return;
    }

    const auto fallback_seqno = prewarm_start_seqno(next_seqno);
    auto P = td::PromiseCreator::lambda(
        [SelfId = actor_id(this), next_seqno, fallback_seqno](td::Result<ton::BlockSeqno> R) {
        if (R.is_error()) {
            LOG(WARNING) << "TraceAssembler state not found for seqno " << (next_seqno - 1);
            td::actor::send_closure(SelfId, &IndexScheduler::start_from_seqno, fallback_seqno, true);
        } else {
            auto restored_seqno = R.move_as_ok();
            LOG(INFO) << "Restored TraceAssembler state for seqno " << restored_seqno;
            if (restored_seqno + 1 < fallback_seqno) {
                LOG(WARNING) << "TraceAssembler state " << restored_seqno << " is older than restart fallback "
                             << fallback_seqno << "; resetting state";
                td::actor::send_closure(SelfId, &IndexScheduler::start_from_seqno, fallback_seqno, true);
                return;
            }
            td::actor::send_closure(SelfId, &IndexScheduler::start_from_seqno, restored_seqno + 1, false);
        }
    });

    td::actor::send_closure(trace_assembler_, &TraceAssembler::restore_state, next_seqno - 1, std::move(P));
}

void IndexScheduler::process_replay_resume(InsertManagerInterface::ResumeState resume,
                                         td::Result<ton::BlockSeqno> oldest) {
    if (oldest.is_error()) {
        auto error = oldest.move_as_error();
        LOG(ERROR) << "Error reading oldest masterchain seqno: " << error;
        if (run_done_) run_done_.set_error(std::move(error));
        watcher_.reset();
        stop();
        return;
    }
    const auto A = std::max(oldest.move_as_ok(), FIRST_INDEXABLE_MC_SEQNO);
    const auto raw_N = std::max(resume.next_seqno, FIRST_INDEXABLE_MC_SEQNO);
    const auto raw_C1 = std::max(resume.pg_next_seqno, FIRST_INDEXABLE_MC_SEQNO);
    auto N = raw_N;
    auto C1 = raw_C1;
    std::optional<std::pair<std::uint32_t, std::uint32_t>> fallback_frontiers;
    if (resume.pending_write_seqno) {
        const auto P = *resume.pending_write_seqno;
        if (P < A) {
            LOG(WARNING) << "Pending classification seqno " << P << " is below oldest available " << A
                         << "; leaving for task repair";
        } else if (P < raw_C1) {
            N = std::min(raw_N, P);
            C1 = std::min(raw_C1, P);
            fallback_frontiers = std::make_pair(raw_N, raw_C1);
            LOG(WARNING) << "Pending classification at seqno " << P << " below Postgres resume seqno " << raw_C1
                         << "; rewinding by " << (raw_C1 - P) << " blocks";
        }
    }
    auto P = td::PromiseCreator::lambda(
        [SelfId = actor_id(this), N, C1, A, fallback_frontiers](td::Result<PendingSummary> summary) {
            td::actor::send_closure(SelfId, &IndexScheduler::process_replay_snapshot, N, C1, A,
                                    std::move(summary), fallback_frontiers);
        });
    td::actor::send_closure(trace_assembler_, &TraceAssembler::preload_state,
                            N - 1, run_->policy.trace_cap, A, std::move(P));
}

void IndexScheduler::process_replay_snapshot(
    std::uint32_t N, std::uint32_t C1, std::uint32_t A, td::Result<PendingSummary> r,
    std::optional<std::pair<std::uint32_t, std::uint32_t>> fallback_frontiers) {
    const auto retry_at_fallback = [&]() {
        const auto fb = *fallback_frontiers;
        auto retry = td::PromiseCreator::lambda(
            [SelfId = actor_id(this), fb, A](td::Result<PendingSummary> summary) {
                td::actor::send_closure(SelfId, &IndexScheduler::process_replay_snapshot,
                                        fb.first, fb.second, A, std::move(summary), std::nullopt);
            });
        td::actor::send_closure(trace_assembler_, &TraceAssembler::preload_state,
                                fb.first - 1, run_->policy.trace_cap, A, std::move(retry));
    };
    std::optional<mch::SnapshotInfo> snap;
    if (r.is_error()) {
        if (fallback_frontiers && N > FIRST_INDEXABLE_MC_SEQNO) {
            LOG(WARNING) << "No usable TraceAssembler snapshot below pending rewind seqno " << N
                         << "; resuming from " << fallback_frontiers->first << " and leaving pending blocks for task repair";
            retry_at_fallback();
            return;
        }
        ++restore_failures_;
        LOG(WARNING) << "No usable TraceAssembler snapshot below " << N << ": " << r.move_as_error()
                     << "; starting fresh, traces straddling " << N << " become broken roots";
    } else {
        auto s = r.move_as_ok();
        snapshot_seqno_ = s.seqno;
        snapshot_healthy_ = s.healthy;
        warmup_seeds_ = std::move(s.capped);
        snap = mch::SnapshotInfo{s.seqno,
            s.oldest_healthy == UINT32_MAX ? s.seqno + 1 : s.oldest_healthy};
        if (!mch::snapshot_usable(*snap, N, A) ||
            snap->oldest_healthy < FIRST_INDEXABLE_MC_SEQNO ||
            std::uint64_t{snap->oldest_healthy} > std::uint64_t{s.seqno} + 1) {
            td::actor::send_closure(trace_assembler_, &TraceAssembler::discard_preloaded);
            snapshot_seqno_ = 0;
            snapshot_healthy_ = 0;
            warmup_seeds_.clear();
            if (fallback_frontiers && N > FIRST_INDEXABLE_MC_SEQNO) {
                LOG(WARNING) << "TraceAssembler snapshot " << s.seqno << " unusable for pending rewind seqno " << N
                             << "; resuming from " << fallback_frontiers->first << " and leaving pending blocks for task repair";
                retry_at_fallback();
                return;
            }
            ++restore_failures_;
            LOG(WARNING) << "TraceAssembler snapshot " << s.seqno << " unusable (oldest_available=" << A
                         << " next_seqno=" << N << " oldest_healthy=" << snap->oldest_healthy
                         << "); starting fresh at " << N;
            snap.reset();
        } else if (snap->oldest_healthy <= snap->seqno) {
            warmup_pending_ids_ = std::move(s.pending_ids);
        }
    }
    const auto bounds = mch::live_bounds(N, C1, A, snap);
    run_->scan_from = bounds.scan_from;
    run_->no_insert_below = bounds.no_insert_below;
    run_->classify_from = bounds.classify_from;
    run_->scan_to = run_->classify_to = UINT32_MAX;
    warmup_scan_from_ = bounds.scan_from;
    warmup_until_ = (snap && bounds.scan_from <= snap->seqno) ? snap->seqno : 0;
    LOG(INFO) << "Replay bounds: scan_from=" << run_->scan_from
              << " no_insert_below=" << run_->no_insert_below
              << " classify_from=" << run_->classify_from
              << " oldest_available=" << A
              << " snapshot=" << (snap ? std::to_string(snap->seqno) : std::string("none"))
              << " healthy=" << snapshot_healthy_ << " seeds=" << warmup_seeds_.size()
              << " warmup=" << (warmup_until_ ? "on" : "off");
    start_from_seqno(run_->scan_from, true);
    if (!warmup_until_) {
        if (snap) {
            td::actor::send_closure(trace_assembler_, &TraceAssembler::install_preloaded);
            for (const auto &id : warmup_seeds_) payload_buffer_->seed(id, mch::TraceOutcome::skipped_capped);
            warmup_seeds_.clear();
        }
        td::actor::send_closure(trace_assembler_, &TraceAssembler::start_persisting,
            static_cast<ton::BlockSeqno>(std::max(contiguous_indexed_seqno_, 0)));
    }
}

void IndexScheduler::process_archive_existing_seqnos(td::Result<std::vector<std::uint32_t>> R) {
    if (R.is_error()) {
        LOG(ERROR) << "Error reading existing archive seqnos: " << R.move_as_error();
        return;
    }

    skip_insert_seqnos_.clear();
    auto existing_seqnos = R.move_as_ok();
    skip_insert_seqnos_.reserve(existing_seqnos.size());
    for (auto seqno : existing_seqnos) {
        if (seqno >= static_cast<std::uint32_t>(from_seqno_) && seqno <= static_cast<std::uint32_t>(to_seqno_)) {
            skip_insert_seqnos_.insert(seqno);
        }
    }

    std::uint32_t first_missing_seqno = 0;
    for (auto seqno = static_cast<std::uint32_t>(from_seqno_); seqno <= static_cast<std::uint32_t>(to_seqno_); ++seqno) {
        if (skip_insert_seqnos_.count(seqno) == 0) {
            first_missing_seqno = seqno;
            break;
        }
    }

    if (first_missing_seqno == 0) {
        LOG(INFO) << "Bounded archive range " << from_seqno_ << ".." << to_seqno_
                  << " is already fully present in Postgres";
        if (run_done_) run_done_.set_value(std::move(run_report_));
        watcher_.reset();
        stop();
        return;
    }

    const auto start_seqno = prewarm_start_seqno(first_missing_seqno);
    if (run_) {
        run_->scan_from = start_seqno;
        run_->scan_to = static_cast<std::uint32_t>(to_seqno_);
        run_->no_insert_below = first_missing_seqno;
        run_->classify_from = first_missing_seqno;
        run_->classify_to = static_cast<std::uint32_t>(to_seqno_);
    }
    LOG(INFO) << "First missing archive seqno: " << first_missing_seqno
              << "; starting read pipeline from " << start_seqno;
    start_from_seqno(start_seqno, true);
}

void IndexScheduler::start_from_seqno(ton::BlockSeqno seqno, bool reset_trace_assembler) {
    if (seqno < FIRST_INDEXABLE_MC_SEQNO) {
        seqno = FIRST_INDEXABLE_MC_SEQNO;
    }
    if (reset_trace_assembler) {
        td::actor::send_closure(trace_assembler_, &TraceAssembler::reset_state);
        if (run_) {
            payload_buffer_.emplace(run_->policy, run_->mode == mch::RunMode::task);
            classify_outcomes_.clear();
            block_results_.clear();
            ready_to_classify_.clear();
            run_report_ = {};
            suppressed_ = jobs_dispatched_ = jobs_done_ = slow_jobs_ = blocks_waited_ = 0;
        }
    }
    next_classify_seqno_ = seqno;
    read_from_seqno_ = static_cast<std::int32_t>(seqno);
    last_known_seqno_ = read_from_seqno_ - 1;
    contiguous_indexed_seqno_ = read_from_seqno_ - 1;
    LOG(INFO) << "Starting indexing from seqno: " << read_from_seqno_;

    td::actor::send_closure(trace_assembler_, &TraceAssembler::set_expected_seqno, seqno);
    if (!db_event_fifo_path_.empty() && db_event_listener_.empty()) {
        LOG(INFO) << "Starting DB events listener on " << db_event_fifo_path_;
        db_event_listener_ = td::actor::create_actor<DbEventListener>("DbEventListener", db_event_fifo_path_,
            [SelfId = actor_id(this)](ton::tl_object_ptr<ton::ton_api::db_Event> event) {
                td::actor::send_closure(SelfId, &IndexScheduler::got_db_event, std::move(event));
            });
    }
    alarm_timestamp() = td::Timestamp::now();
}

const double IN_SYNC_MAX_TIME_LAG = 20.0;
const double OUT_OF_SYNC_TIME_LAG = 60.0;
const double DB_EVENTS_FRESHNESS_WINDOW = 10.0;

bool IndexScheduler::mc_applied_events_fresh() const {
    return bool(last_mc_applied_event_at_) &&
           td::Timestamp::now().at() - last_mc_applied_event_at_.at() < DB_EVENTS_FRESHNESS_WINDOW;
}

void IndexScheduler::note_indexed_block_utime(std::int32_t block_gen_utime) {
    if (block_gen_utime > 0 && static_cast<std::uint32_t>(block_gen_utime) > last_indexed_block_utime_) {
        last_indexed_block_utime_ = static_cast<std::uint32_t>(block_gen_utime);
        update_sync_state();
    }
}

void IndexScheduler::update_sync_state() {
    if (last_indexed_block_utime_ == 0) {
        return;
    }
    const double lag = td::Clocks::system() - static_cast<double>(last_indexed_block_utime_);
    if (!is_in_sync_ && lag <= IN_SYNC_MAX_TIME_LAG) {
        is_in_sync_ = true;
        LOG(INFO) << "Indexer is in sync with TON node: block lag is " << td::StringBuilder::FixedDouble(lag, 1) << "s";
    } else if (is_in_sync_ && lag > OUT_OF_SYNC_TIME_LAG) {
        is_in_sync_ = false;
        LOG(WARNING) << "Indexing is out of sync with TON node: block lag is " << td::StringBuilder::FixedDouble(lag, 1) << "s";
    }
}

void IndexScheduler::got_db_event(ton::tl_object_ptr<ton::ton_api::db_Event> event) {
    ton::ton_api::downcast_call(*event, td::overloaded(
        [&](ton::ton_api::db_event_blockApplied &ev) {
            auto block_id = ton::create_block_id(ev.block_id_);
            if (!block_id.is_masterchain()) {
                return;
            }
            // Only masterchain-applied events may suppress polling fallback.
            last_mc_applied_event_at_ = td::Timestamp::now();
            g_statistics.record_count(DB_EVENT_MC_BLOCK_APPLIED);
            if (!is_in_sync_ || static_cast<std::int32_t>(block_id.seqno()) <= last_known_seqno_) {
                return;
            }
            if (!pending_event_seqno_ || *pending_event_seqno_ < block_id.seqno()) {
                pending_event_seqno_ = block_id.seqno();
            }
            try_event_catch_up();
        },
        [](auto &) {}));
}

void IndexScheduler::try_event_catch_up() {
    if (event_catch_up_active_ || !pending_event_seqno_ || !is_in_sync_) {
        return;
    }
    const auto seqno = *pending_event_seqno_;
    pending_event_seqno_.reset();
    if (static_cast<std::int32_t>(seqno) <= last_known_seqno_) {
        return;
    }
    event_catch_up_active_ = true;
    g_statistics.record_count(DB_EVENT_CATCH_UP);
    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this), seqno](td::Result<td::Unit> R) {
        td::actor::send_closure(SelfId, &IndexScheduler::event_catch_up_finished, seqno, std::move(R));
    });
    td::actor::send_closure(db_scanner_, &DbScanner::request_catch_up, std::move(P), ton::validator::CatchUpMode::Force);
}

void IndexScheduler::event_catch_up_finished(ton::BlockSeqno mc_seqno, td::Result<td::Unit> result) {
    event_catch_up_active_ = false;
    if (result.is_error()) {
        LOG(WARNING) << "Failed to catch up DB for event seqno " << mc_seqno << ": " << result.move_as_error();
        if (!pending_event_seqno_ || *pending_event_seqno_ < mc_seqno) {
            pending_event_seqno_ = mc_seqno;
        }
        return;
    }
    got_newest_mc_seqno(mc_seqno);
    request_insert_queue_state();
    try_event_catch_up();
}

void IndexScheduler::got_newest_mc_seqno(std::uint32_t newest_mc_seqno) {
    auto effective_newest_seqno = newest_mc_seqno;
    if (warmup_until_ && effective_newest_seqno > warmup_until_) {
        effective_newest_seqno = warmup_until_;
    }
    if (to_seqno_ > 0 && effective_newest_seqno > static_cast<std::uint32_t>(to_seqno_)) {
        effective_newest_seqno = static_cast<std::uint32_t>(to_seqno_);
    }
    if (to_seqno_ > 0 && last_known_seqno_ >= to_seqno_) {
        maybe_finish_run();
        return;
    }
    if (last_known_seqno_ >= static_cast<std::int32_t>(effective_newest_seqno)) {
        return;
    }

    int skipped_count = 0;
    for (auto seqno = last_known_seqno_ + 1; seqno <= static_cast<std::int32_t>(effective_newest_seqno); ++seqno) {
        const bool should_skip = indexed_seqnos_.count(seqno);
        const bool in_range = (read_from_seqno_ <= seqno) && (to_seqno_ == 0 || seqno <= to_seqno_);
        
        if (should_skip) {
            skipped_count++;
        } else if (in_range) {
            queued_seqnos_.push_back(seqno);
        }
    }
    if (skipped_count > 0) {
        LOG(INFO) << "Skipped " << skipped_count << " existing seqnos";
    }
    last_known_seqno_ = static_cast<std::int32_t>(effective_newest_seqno);
    // A task run has no insert queue to wait for: start the queued seqnos now, not on the next 1 s alarm.
    if (run_ && run_->mode == mch::RunMode::task) {
        schedule_next_seqnos();
    }
}

void IndexScheduler::schedule_seqno(std::uint32_t mc_seqno) {
    LOG(DEBUG) << "Scheduled seqno " << mc_seqno;

    processing_seqnos_.insert(mc_seqno);
    timers_[mc_seqno] = td::Timer();
    start_seqno_otel_trace(mc_seqno, is_in_sync_);
    start_seqno_otel_stage(mc_seqno, "fetch_seqno");
    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this), mc_seqno, is_in_sync = is_in_sync_](td::Result<schema::MasterchainBlockDataState> R) {
        if (R.is_error()) {
            auto error = R.move_as_error();
            if (!is_in_sync) {
                LOG(ERROR) << "Failed to fetch seqno " << mc_seqno << ": " << error;
            }
            td::actor::send_closure(SelfId, &IndexScheduler::handle_seqno_failure, mc_seqno,
                                    std::string("index_postgres.fetch_error"), std::move(error), is_in_sync);
            return;
        }
        td::actor::send_closure(SelfId, &IndexScheduler::seqno_fetched, mc_seqno, R.move_as_ok());
    });

    td::actor::send_closure(db_scanner_, &DbScanner::fetch_seqno, mc_seqno, std::move(P));
}

void IndexScheduler::reschedule_seqno(std::uint32_t mc_seqno, bool silent) {
    if (!silent) {
        LOG(WARNING) << "Rescheduling seqno " << mc_seqno;
    }
    processing_seqnos_.erase(mc_seqno);
    queued_seqnos_.push_front(mc_seqno);
}

void IndexScheduler::seqno_fetched(std::uint32_t mc_seqno, schema::MasterchainBlockDataState block_data_state) {
    LOG(DEBUG) << "Fetched seqno " << mc_seqno << ": blocks=" << block_data_state.shard_blocks_diff_.size() << " shards=" << block_data_state.shard_blocks_.size();
    finish_seqno_otel_stage(mc_seqno);
    start_seqno_otel_stage(mc_seqno, "parse_seqno");

    // Construct the promise only once a reader is available: destroying an
    // unused promise would enqueue a second retry of the same seqno.
    auto on_parsed = [SelfId = actor_id(this), mc_seqno](td::Result<ParsedBlockPtr> R) {
        if (R.is_error()) {
            auto error = R.move_as_error();
            LOG(ERROR) << "Failed to parse seqno " << mc_seqno << ": " << error;
            td::actor::send_closure(SelfId, &IndexScheduler::handle_seqno_failure, mc_seqno,
                                    std::string("index_postgres.parse_error"), std::move(error), false);
            return;
        }
        td::actor::send_closure(SelfId, &IndexScheduler::seqno_parsed, mc_seqno, R.move_as_ok());
    };

    td::actor::send_closure(db_scanner_, &DbScanner::get_cell_db_reader, 
        [SelfId = actor_id(this), parse_manager = parse_manager_, mc_seqno, block_data_state = std::move(block_data_state),
         on_parsed = std::move(on_parsed)](td::Result<std::shared_ptr<vm::CellDbReader>> cell_db_reader) mutable {
            if (cell_db_reader.is_error()) {
                auto error = cell_db_reader.move_as_error();
                LOG(ERROR) << "Failed to get cell DB reader for seqno " << mc_seqno << ": " << error;
                td::actor::send_closure(SelfId, &IndexScheduler::handle_seqno_failure, mc_seqno,
                                        std::string("index_postgres.cell_db_reader_error"), std::move(error), false);
                return;
            }
            td::actor::send_closure(parse_manager, &ParseManager::parse, mc_seqno, std::move(block_data_state),
                                    cell_db_reader.move_as_ok(), td::PromiseCreator::lambda(std::move(on_parsed)));
    });
}

void IndexScheduler::seqno_parsed(std::uint32_t mc_seqno, ParsedBlockPtr parsed_block) {
    LOG(DEBUG) << "Parsed seqno " << mc_seqno;
    apply_otel_processing_lag(mc_seqno, *parsed_block);
    finish_seqno_otel_stage(mc_seqno);
    start_seqno_otel_stage(mc_seqno, "assemble_traces");

    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this), mc_seqno](td::Result<ParsedBlockPtr> R) {
        if (R.is_error()) {
            auto error = R.move_as_error();
            LOG(ERROR) << "Failed to asseble traces for seqno " << mc_seqno << ": " << error;
            td::actor::send_closure(SelfId, &IndexScheduler::handle_seqno_failure, mc_seqno,
                                    std::string("index_postgres.trace_assembly_error"), std::move(error), false);
            return;
        }
        td::actor::send_closure(SelfId, &IndexScheduler::seqno_traces_assembled, mc_seqno, R.move_as_ok());
    });
    td::actor::send_closure(trace_assembler_, &TraceAssembler::assemble, mc_seqno, std::move(parsed_block), std::move(P));
}

void IndexScheduler::seqno_traces_assembled(std::uint32_t mc_seqno, ParsedBlockPtr parsed_block) {
    LOG(DEBUG) << "Assembled traces for seqno " << mc_seqno;
    finish_seqno_otel_stage(mc_seqno);
    // Publish the parent view exactly once, in assembly order. An interface
    // retry must still read this block's view even if later MCs have finished.
    auto parent_view = std::make_shared<const ParentAccountView>(parents_->observe(mc_seqno, *parsed_block));
    CHECK(assembled_seqnos_.emplace(mc_seqno, AssembledSeqno{std::move(parsed_block), std::move(parent_view)}).second);
    detect_interfaces(mc_seqno);
}

td::Promise<ParsedBlockPtr> IndexScheduler::detector_promise(std::uint32_t mc_seqno, AssembledStage stage,
                                                            AssembledStage next, const char* error_type) {
    return [SelfId = actor_id(this), mc_seqno, stage, next, error_type](td::Result<ParsedBlockPtr> result) {
        if (result.is_error()) {
            td::actor::send_closure(SelfId, &IndexScheduler::stage_failed, mc_seqno, stage,
                                    std::string(error_type), result.move_as_error());
        } else {
            td::actor::send_closure(SelfId, next, mc_seqno);
        }
    };
}

void IndexScheduler::detect_interfaces(std::uint32_t mc_seqno) {
    start_seqno_otel_stage(mc_seqno, "detect_interfaces");
    auto& task = assembled_seqnos_.at(mc_seqno);
    auto promise = detector_promise(mc_seqno, &IndexScheduler::detect_interfaces,
                                    &IndexScheduler::collect_token_history, "index_postgres.interface_error");
    std::optional<std::set<td::Bits256>> trace_ids;
    if (run_ && run_->selected_only) {
        // Populate the memo on every block of each selected trace, including
        // warmup before classify_from. Filtering by completion alone loses data.
        trace_ids.emplace();
        for (const auto& t : run_->expected) {
            if (t.mc_seqno_start <= mc_seqno && mc_seqno <= t.mc_seqno_end) trace_ids->insert(t.trace_id);
        }
    }
    td::actor::create_actor<BlockInterfaceProcessor>("BlockInterfaceProcessor", task.block, std::move(promise),
                                                    parents_, task.parent_view, std::move(trace_ids)).release();
}

void IndexScheduler::collect_token_history(std::uint32_t mc_seqno) {
    auto& task = assembled_seqnos_.at(mc_seqno);
    task.parent_view.reset();
    if (!run_ || (mc_seqno >= run_->no_insert_below && should_insert_seqno(mc_seqno))) {
        start_seqno_otel_stage(mc_seqno, "collect_token_history");
        auto& parsed_block = task.block;
        auto history = account_history::collect_states(mc_seqno, *parsed_block);
        if (history.is_error()) {
            stage_failed(mc_seqno, &IndexScheduler::collect_token_history, "indexer.token_history_error", history.move_as_error());
            return;
        }
        auto states = history.move_as_ok();
        parsed_block->jetton_wallet_states_ = std::move(states.jetton_wallets);
        parsed_block->nft_item_states_ = std::move(states.nft_items);
    }
    if (payload_buffer_) {
        ready_to_classify_.insert(mc_seqno);
        drain_classify_queue();
        return;
    }
    detect_actions(mc_seqno);
}

// Feed TracePayloadBuffer in strict masterchain order even though interface detection runs in parallel.
void IndexScheduler::drain_classify_queue() {
    while (!ready_to_classify_.empty() && *ready_to_classify_.begin() == next_classify_seqno_) {
        const auto seqno = next_classify_seqno_++;
        ready_to_classify_.erase(ready_to_classify_.begin());
        classify_seqno(seqno);
    }
}

void IndexScheduler::classify_seqno(std::uint32_t mc_seqno) try {
    auto parsed_block = assembled_seqnos_.at(mc_seqno).block;
    std::vector<mch::ClassifyInput> jobs;
    start_seqno_otel_stage(mc_seqno, "classify");
    auto inputs = payload_buffer_->add_block(mc_seqno, *parsed_block);
    const auto &c = payload_buffer_->counters();
    if (c.buffered_txs > run_->policy.max_buffered_txs) {
        const auto before = c.buffered_txs;
        const auto evicted = payload_buffer_->evict(before / 2);
        LOG(ERROR) << "Classification payload buffer cap exceeded seqno=" << mc_seqno
                   << " cap=" << run_->policy.max_buffered_txs
                   << " entries=" << c.entries << " buffered_txs=" << c.buffered_txs
                   << " buffered_memo=" << c.buffered_memo_accounts
                   << " peak_entries=" << c.peak_entries << " admitted=" << c.admitted
                   << " capped=" << c.capped << " evicted=" << c.evicted << " broken=" << c.broken
                   << " incomplete=" << c.incomplete << " missing_root=" << c.missing_root
                   << "; evicted=" << evicted << " buffered_txs " << before << " -> " << c.buffered_txs;
    }
    const bool skip_classify = run_->mode == mch::RunMode::live && !should_insert_seqno(mc_seqno);
    for (auto &input : inputs) {
        if (skip_classify || input.trace.mc_seqno_end < run_->classify_from ||
            input.trace.mc_seqno_end > run_->classify_to ||
            (run_->selected_only && !manual_targets_.contains({mc_seqno, input.trace.trace_id}))) {
            ++suppressed_;
            continue;
        }
        if (input.skipped) {
            ++classify_outcomes_[*input.skipped];
            mch::TraceClassificationResult skipped{std::move(input.trace), *input.skipped, {}, ""};
            skipped.capped_summary = std::move(input.capped_summary);
            block_results_[mc_seqno].traces.push_back(std::move(skipped));
        } else {
            jobs.push_back(std::move(input));
        }
    }
    if (jobs.empty()) {
        seqno_classified(mc_seqno, td::Unit());
        return;
    }
    ++blocks_waited_;
    td::MultiPromise barrier;
    auto guard = barrier.init_guard();
    guard.add_promise(td::PromiseCreator::lambda(
        [SelfId = actor_id(this), mc_seqno](td::Result<td::Unit> result) mutable {
            td::actor::send_closure(SelfId, &IndexScheduler::seqno_classified, mc_seqno, std::move(result));
        }));
    for (auto &input : jobs) {
        auto promise = td::PromiseCreator::lambda(
            [SelfId = actor_id(this), mc_seqno, original = input.trace, done = guard.get_promise()]
            (td::Result<mch::TraceClassificationResult> result) mutable {
                td::actor::send_closure(SelfId, &IndexScheduler::seqno_trace_classified,
                                        mc_seqno, std::move(original), std::move(result), std::move(done));
            });
        td::actor::send_closure(classify_workers_[jobs_dispatched_ % classify_workers_.size()].get(), &mch::ClassifyWorker::classify,
                                mch::ClassifyJob{std::move(input), parsed_block}, std::move(promise));
        ++jobs_dispatched_;
    }
} catch (const std::exception &e) {
    abort_classification(mc_seqno, td::Status::Error(td::Slice(e.what())));
} catch (...) {
    abort_classification(mc_seqno, td::Status::Error("Unknown classification dispatch exception"));
}

void IndexScheduler::seqno_trace_classified(std::uint32_t mc_seqno, schema::Trace original,
                                            td::Result<mch::TraceClassificationResult> result,
                                            td::Promise<td::Unit> promise) try {
    if (result.is_error()) {
        if (run_ && run_->mode == mch::RunMode::task) {
            abort_classification(mc_seqno, result.move_as_error());
            return;
        }
        ++worker_errors_;
        auto error = result.move_as_error();
        LOG(ERROR) << "Classification worker error seqno=" << mc_seqno
                   << " trace=" << td::base64_encode(original.trace_id.as_slice()) << ": " << error;
        result = mch::TraceClassificationResult{std::move(original), mch::TraceOutcome::skipped_incomplete,
                                      {}, error.message().str()};
    }
    auto trace = result.move_as_ok();
    ++jobs_done_;
    slow_jobs_ += trace.slow;
    classify_stats_ += trace.stats;
    ++classify_outcomes_[trace.outcome];
    block_results_[mc_seqno].traces.push_back(std::move(trace));
    promise.set_value(td::Unit());
} catch (const std::exception &e) {
    abort_classification(mc_seqno, td::Status::Error(td::Slice(e.what())));
} catch (...) {
    abort_classification(mc_seqno, td::Status::Error("Unknown classification result exception"));
}

void IndexScheduler::abort_classification(std::uint32_t mc_seqno, td::Status error) {
    LOG(ERROR) << "Classification aborted seqno=" << mc_seqno << ": " << error;
    if (run_done_) run_done_.set_error(std::move(error));
    watcher_.reset();
    stop();
}

void IndexScheduler::seqno_classified(std::uint32_t mc_seqno, td::Result<td::Unit> result) try {
    if (result.is_error()) {
        abort_classification(mc_seqno, result.move_as_error());
        return;
    }
    auto& parsed_block = assembled_seqnos_.at(mc_seqno).block;
    auto block = block_results_.extract(mc_seqno);
    if (run_ && run_->selected_only) {
        // Manual replay consumes only the MCH result. The subsequent event,
        // staking and validator detectors feed raw inserts, disabled in task mode.
        if (mc_seqno >= run_->classify_from && mc_seqno <= run_->classify_to) {
            auto &report = run_report_.blocks[mc_seqno];
            if (!block.empty()) report = std::move(block.mapped());
        }
        seqno_actions_processed(mc_seqno);
        return;
    }
    if (!block.empty() && !block.mapped().traces.empty()) {
        parsed_block->classification_ = std::make_shared<mch::BlockClassification>(std::move(block.mapped()));
    } else if (run_ && run_->mode == mch::RunMode::live && should_insert_seqno(mc_seqno) &&
               mc_seqno >= run_->classify_from && mc_seqno <= run_->classify_to) {
        parsed_block->classification_ = std::make_shared<mch::BlockClassification>();
    }
    if (run_ && run_->mode == mch::RunMode::task &&
        mc_seqno >= run_->classify_from && mc_seqno <= run_->classify_to) {
        auto &report = run_report_.blocks[mc_seqno];
        if (parsed_block->classification_) {
            report = *parsed_block->classification_;
        }
    }
    finish_seqno_otel_stage(mc_seqno);
    detect_actions(mc_seqno);
} catch (const std::exception &e) {
    abort_classification(mc_seqno, td::Status::Error(td::Slice(e.what())));
} catch (...) {
    abort_classification(mc_seqno, td::Status::Error("Unknown classification barrier exception"));
}

void IndexScheduler::detect_actions(std::uint32_t mc_seqno) {
    start_seqno_otel_stage(mc_seqno, "detect_actions");
    auto promise = detector_promise(mc_seqno, &IndexScheduler::detect_actions,
                                    &IndexScheduler::seqno_actions_processed, "index_postgres.action_error");
    td::actor::create_actor<ActionDetector>("ActionDetector", mc_seqno, assembled_seqnos_.at(mc_seqno).block,
                                            std::move(promise)).release();
}

void IndexScheduler::seqno_actions_processed(std::uint32_t mc_seqno) {
    LOG(DEBUG) << "Actions processed for seqno " << mc_seqno;
    finish_seqno_otel_stage(mc_seqno);
    if (run_ && mc_seqno < run_->no_insert_below) {
        const auto* mc_block = find_masterchain_block(*assembled_seqnos_.at(mc_seqno).block);
        seqno_processed_without_insert(mc_seqno, "replay", mc_block ? mc_block->gen_utime : 0);
        return;
    }
    if (!should_insert_seqno(mc_seqno)) {
        const auto* mc_block = find_masterchain_block(*assembled_seqnos_.at(mc_seqno).block);
        seqno_processed_without_insert(mc_seqno, mc_seqno < static_cast<std::uint32_t>(from_seqno_) ? "prewarm" : "already_present",
                                       mc_block ? mc_block->gen_utime : 0);
        return;
    }

    if (collect_gramstat_) {
        collect_gramstat(mc_seqno);
    } else {
        insert_seqno(mc_seqno);
    }
}

void IndexScheduler::collect_gramstat(std::uint32_t mc_seqno) {
    start_seqno_otel_stage(mc_seqno, "gramstat");
    auto& parsed_block = assembled_seqnos_.at(mc_seqno).block;
    auto deltas = gramstat::calculate_account_deltas(mc_seqno, *parsed_block);
    if (deltas.is_error()) {
        stage_failed(mc_seqno, &IndexScheduler::collect_gramstat, "indexer.gramstat_error", deltas.move_as_error());
        return;
    }
    auto deployments = gramstat::collect_deployments(mc_seqno, *parsed_block);
    if (deployments.is_error()) {
        stage_failed(mc_seqno, &IndexScheduler::collect_gramstat, "indexer.gramstat_error", deployments.move_as_error());
        return;
    }
    parsed_block->account_deltas_ = deltas.move_as_ok();
    parsed_block->deployments_ = deployments.move_as_ok();
    insert_seqno(mc_seqno);
}

void IndexScheduler::insert_seqno(std::uint32_t mc_seqno) {
    auto& parsed_block = assembled_seqnos_.at(mc_seqno).block;
    const auto* mc_block = find_masterchain_block(*parsed_block);
    const std::int32_t block_gen_utime = mc_block ? mc_block->gen_utime : 0;
    start_seqno_otel_stage(mc_seqno, "insert_seqno");
    set_seqno_otel_attribute(mc_seqno, "ton.indexer.insert.force", is_in_sync_);

    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this), mc_seqno, block_gen_utime, timer = td::Timer{}](td::Result<InsertManagerInterface::InsertResult> R) {
        if (R.is_error()) {
            td::actor::send_closure(SelfId, &IndexScheduler::stage_failed, mc_seqno, &IndexScheduler::insert_seqno,
                                    std::string("index_postgres.insert_error"), R.move_as_error());
            return;
        }
        auto result = R.move_as_ok();
        if (result.is_leader.has_value()) {
            td::actor::send_closure(SelfId, &IndexScheduler::set_seqno_otel_attribute, mc_seqno,
                                    std::string("ton.indexer.insert.is_leader"),
                                    OtelStageSpan::AttributeValue(*result.is_leader), true);
        }
        g_statistics.record_time(INSERT_SEQNO, timer.elapsed() * 1e3);
        td::actor::send_closure(SelfId, &IndexScheduler::seqno_inserted, mc_seqno, block_gen_utime);
    });
    auto Q = td::PromiseCreator::lambda([SelfId = actor_id(this), mc_seqno](td::Result<QueueState> R){
        if (R.is_error()) {
            // Only the separate insert promise decides whether to retry. Keep
            // the processing slot until that result arrives.
            LOG(ERROR) << "No insert queue acknowledgment for seqno " << mc_seqno << ": " << R.move_as_error();
            return;
        }
        td::actor::send_closure(SelfId, &IndexScheduler::seqno_queued_to_insert, mc_seqno, R.move_as_ok());
    });
    td::actor::send_closure(insert_manager_, &InsertManagerInterface::insert, mc_seqno, parsed_block,
                                is_in_sync_, std::move(Q), std::move(P));
}

void IndexScheduler::seqno_processed_without_insert(std::uint32_t mc_seqno, const char* reason, std::int32_t block_gen_utime) {
    LOG(DEBUG) << "Processed seqno " << mc_seqno << " without insert: " << reason;
    set_seqno_otel_attribute(mc_seqno, "ton.indexer.insert.skipped", true, true);
    set_seqno_otel_attribute(mc_seqno, "ton.indexer.insert.skip_reason", std::string(reason), true);
    finish_seqno_otel_trace(mc_seqno);
    note_indexed_block_utime(block_gen_utime);
    assembled_seqnos_.erase(mc_seqno);
    processing_seqnos_.erase(mc_seqno);
    indexed_seqnos_.insert(mc_seqno);
    ++indexed_total_;
    if (mc_seqno > static_cast<std::uint32_t>(last_indexed_seqno_)) {
        last_indexed_seqno_ = static_cast<std::int32_t>(mc_seqno);
    }
    advance_contiguous_indexed_seqno();
    g_statistics.record_time(PROCESS_SEQNO, timers_[mc_seqno].elapsed() * 1e3);
    timers_.erase(mc_seqno);
    schedule_next_seqnos();
}

bool IndexScheduler::is_bounded_archive_range() const {
    return from_seqno_ > 0 && to_seqno_ > 0;
}

bool IndexScheduler::should_insert_seqno(std::uint32_t mc_seqno) const {
    if (!is_bounded_archive_range()) {
        return true;
    }
    if (mc_seqno < static_cast<std::uint32_t>(from_seqno_) || mc_seqno > static_cast<std::uint32_t>(to_seqno_)) {
        return false;
    }
    if (!force_index_ && skip_insert_seqnos_.count(mc_seqno) > 0) {
        return false;
    }
    return true;
}

ton::BlockSeqno IndexScheduler::prewarm_start_seqno(ton::BlockSeqno seqno) const {
    if (seqno <= FIRST_INDEXABLE_MC_SEQNO || seqno - FIRST_INDEXABLE_MC_SEQNO <= prewarm_count_) {
        return FIRST_INDEXABLE_MC_SEQNO;
    }
    return seqno - prewarm_count_;
}

void IndexScheduler::maybe_finish_warmup() {
    if (!warmup_until_ || contiguous_indexed_seqno_ < static_cast<std::int32_t>(warmup_until_)) {
        return;
    }
    const auto S = warmup_until_;
    warmup_until_ = 0;
    td::actor::send_closure(trace_assembler_, &TraceAssembler::set_expected_seqno, S + 1);
    td::actor::send_closure(trace_assembler_, &TraceAssembler::install_preloaded);
    const auto orphans = payload_buffer_->retain_pending(warmup_pending_ids_);
    for (const auto &id : warmup_seeds_) payload_buffer_->seed(id, mch::TraceOutcome::skipped_capped);
    td::actor::send_closure(trace_assembler_, &TraceAssembler::start_persisting,
        static_cast<ton::BlockSeqno>(std::max(contiguous_indexed_seqno_, 0)));
    const auto &c = payload_buffer_->counters();
    LOG(INFO) << "Warmup complete: snapshot=" << S << " scan_from=" << warmup_scan_from_
              << " depth=" << (S - warmup_scan_from_ + 1) << " healthy=" << snapshot_healthy_
              << " seeds=" << warmup_seeds_.size() << " orphans=" << orphans
              << " no_insert_below=" << run_->no_insert_below
              << " classify_from=" << run_->classify_from
              << " payload_buffer_entries=" << c.entries << " buffered_txs=" << c.buffered_txs;
    warmup_seeds_.clear();
    warmup_seeds_.shrink_to_fit();
    warmup_pending_ids_.clear();
    warmup_pending_ids_.shrink_to_fit();
}

void IndexScheduler::maybe_finish_run() {
    maybe_finish_warmup();
    if (!is_bounded_archive_range() && !(run_ && run_->mode == mch::RunMode::task && to_seqno_ > 0)) {
        return;
    }
    if (last_known_seqno_ < to_seqno_ || !queued_seqnos_.empty() || !processing_seqnos_.empty() || !assembled_seqnos_.empty()
        || cur_queue_state_.blocks_ != 0) {
        return;
    }
    if (run_ && run_->mode == mch::RunMode::task) {
        print_stats();
        payload_buffer_.reset();
        run_report_.outcomes = std::move(classify_outcomes_);
        run_report_.suppressed = suppressed_;
        run_done_.set_result(std::move(run_report_));
    } else {
        if (run_) {
            print_stats();
            payload_buffer_.reset();
        }
        LOG(INFO) << "Finished bounded archive range " << from_seqno_ << ".." << to_seqno_;
        if (run_done_) run_done_.set_value(std::move(run_report_));
    }
    watcher_.reset();
    stop();
}

void IndexScheduler::print_stats() {
    double eta = (last_known_seqno_ - last_indexed_seqno_) / avg_tps_;
    td::StringBuilder sb;
    sb << last_indexed_seqno_ << " / "; 
    auto end_seqno = last_known_seqno_;
    if (to_seqno_ > 0) {
        end_seqno = to_seqno_;
    }

    sb << end_seqno;
    sb << "\t" << td::StringBuilder::FixedDouble(avg_tps_, 2) << " mb/s (" << get_time_string(eta) << ")"
       << "\tQ[" << cur_queue_state_.mc_blocks_ << "M, "
       << cur_queue_state_.blocks_ << "b, "
       << cur_queue_state_.txs_ << "t, "
       << cur_queue_state_.msgs_ << "m, "
       << cur_queue_state_.traces_ << "T]";
    if (last_indexed_block_utime_ > 0) {
        sb << "\tlag " << td::StringBuilder::FixedDouble(td::Clocks::system() - last_indexed_block_utime_, 1) << "s";
    }
    if (!db_event_fifo_path_.empty()) {
        sb << (mc_applied_events_fresh() ? "\tev[ok]" : "\tev[stale]");
    }
    if (payload_buffer_) {
        const auto &c = payload_buffer_->counters();
        sb << "\tpayload_buffer[entries=" << c.entries << " buffered_txs=" << c.buffered_txs
           << " buffered_memo=" << c.buffered_memo_accounts
           << " peak_entries=" << c.peak_entries << " admitted=" << c.admitted
           << " capped=" << c.capped << " evicted=" << c.evicted << " broken=" << c.broken
           << " incomplete=" << c.incomplete << " missing_root=" << c.missing_root
           << " jobs_dispatched=" << jobs_dispatched_ << " jobs_done=" << jobs_done_
           << " slow_jobs=" << slow_jobs_ << " blocks_waited=" << blocks_waited_;
        for (const auto &[outcome, count] : classify_outcomes_) {
            sb << " " << mch::trace_outcome_name(outcome) << "=" << count;
        }
        sb << "]";
    }
    if (payload_buffer_) {
        sb << "\t" << classify_stats_.format();
    }
    if (run_) {
        sb << "\trun[scan=" << run_->scan_from << ".." << run_->scan_to
           << " classify=" << run_->classify_from << ".." << run_->classify_to
           << " no_insert_below=" << run_->no_insert_below
           << " suppressed=" << suppressed_
           << " snapshot=" << snapshot_seqno_ << " warmup=" << warmup_until_
           << " restore_failures=" << restore_failures_ << " worker_errors=" << worker_errors_ << "]";
    }
    LOG(INFO) << sb.as_cslice().str();
}

void IndexScheduler::seqno_queued_to_insert(std::uint32_t mc_seqno, QueueState status) {
    LOG(DEBUG) << "Seqno queued to insert " << mc_seqno;
    auto task = assembled_seqnos_.find(mc_seqno);
    if (task != assembled_seqnos_.end() && !task->second.retrying_insert) {
        processing_seqnos_.erase(mc_seqno);
    }
    got_insert_queue_state(status);
}

void IndexScheduler::got_insert_queue_state(QueueState status) {
    cur_queue_state_ = status;
    bool accept_blocks = status < max_queue_;
    if (accept_blocks) {
        schedule_next_seqnos();
    }
}

void IndexScheduler::set_seqno_otel_attribute(std::uint32_t mc_seqno, const std::string& key,
                                              const OtelStageSpan::AttributeValue& value, bool include_stage) {
    if (auto it = seqno_otel_traces_.find(mc_seqno); it != seqno_otel_traces_.end()) {
        if (it->second.otel_root_span_) {
            std::visit([&](const auto& typed_value) {
                it->second.otel_root_span_->set_attribute(key, typed_value);
            }, value);
        }
        if (include_stage && it->second.active_otel_stage_span_) {
            std::visit([&](const auto& typed_value) {
                it->second.active_otel_stage_span_->set_attribute(key, typed_value);
            }, value);
        }
    }
}

void IndexScheduler::seqno_inserted(std::uint32_t mc_seqno, std::int32_t block_gen_utime) {
    finish_seqno_otel_stage(mc_seqno);
    finish_seqno_otel_trace(mc_seqno);
    note_indexed_block_utime(block_gen_utime);
    assembled_seqnos_.erase(mc_seqno);
    processing_seqnos_.erase(mc_seqno);
    indexed_seqnos_.insert(mc_seqno);
    ++indexed_total_;
    if (mc_seqno > last_indexed_seqno_) {
        last_indexed_seqno_ = mc_seqno;
    }
    advance_contiguous_indexed_seqno();
    g_statistics.record_time(PROCESS_SEQNO, timers_[mc_seqno].elapsed() * 1e3);
    timers_.erase(mc_seqno);
    maybe_finish_run();
}

void IndexScheduler::advance_contiguous_indexed_seqno() {
    while (indexed_seqnos_.count(static_cast<std::uint32_t>(contiguous_indexed_seqno_ + 1)) > 0) {
        indexed_seqnos_.erase(static_cast<std::uint32_t>(contiguous_indexed_seqno_ + 1));
        ++contiguous_indexed_seqno_;
    }
}

void IndexScheduler::get_contiguous_indexed_seqno(td::Promise<std::int32_t> promise) {
    promise.set_result(std::int32_t{contiguous_indexed_seqno_});
}

void IndexScheduler::handle_seqno_failure(std::uint32_t mc_seqno, std::string error_type, td::Status error, bool silent) {
    fail_seqno_otel_trace(mc_seqno, error_type, error, silent);
    if (run_ && run_->mode == mch::RunMode::task) {
        abort_classification(mc_seqno, std::move(error));
        return;
    }
    reschedule_seqno(mc_seqno, silent);
}

void IndexScheduler::stage_failed(std::uint32_t mc_seqno, AssembledStage stage, std::string error_type, td::Status error) {
    if (run_ && run_->mode == mch::RunMode::task) {
        fail_seqno_otel_trace(mc_seqno, error_type, error, false);
        abort_classification(mc_seqno, std::move(error));
        return;
    }
    auto& task = assembled_seqnos_.at(mc_seqno);
    const auto delay = task.retry_delay_seconds;
    task.retry_delay_seconds = std::min(2 * delay, 60u);
    LOG(ERROR) << error_type << " for seqno " << mc_seqno << ": " << error << "; retrying stage in " << delay << "s";
    fail_seqno_otel_trace(mc_seqno, error_type, error, false);
    if (stage == &IndexScheduler::insert_seqno) {
        // A queued insert normally releases its processing slot before the DB
        // acknowledgment. Charge failed inserts to admission until committed;
        // repeated queue acknowledgments must not admit unbounded new blocks.
        task.retrying_insert = true;
        processing_seqnos_.insert(mc_seqno);
    }
    ton::delay_action([SelfId = actor_id(this), mc_seqno, stage] {
        td::actor::send_closure(SelfId, &IndexScheduler::retry_stage, mc_seqno, stage);
    }, td::Timestamp::in(delay));
}

void IndexScheduler::retry_stage(std::uint32_t mc_seqno, AssembledStage stage) {
    start_seqno_otel_trace(mc_seqno, is_in_sync_);
    (this->*stage)(mc_seqno);
}

void IndexScheduler::schedule_next_seqnos() {
    LOG(DEBUG) << "Scheduling next seqnos. Current tasks: " << processing_seqnos_.size();
    while (!queued_seqnos_.empty() && (processing_seqnos_.size() < max_active_tasks_)) {
        std::uint32_t seqno = queued_seqnos_.front();
        queued_seqnos_.pop_front();
        schedule_seqno(seqno);
    }

    maybe_finish_run();
}

void IndexScheduler::start_seqno_otel_trace(std::uint32_t mc_seqno, bool is_in_sync) {
    if (!OtelSpan::tracing_enabled()) {
        return;
    }

    SeqnoOtelTraceState otel_trace_state;
    otel_trace_state.attempt_ = ++seqno_attempts_[mc_seqno];
    otel_trace_state.is_in_sync_ = is_in_sync;
    otel_trace_state.otel_root_span_ = std::make_unique<OtelSpan>(OtelSpan::Options{
        .service_name = "ton-index-postgres",
        .span_name = "ton.index_postgres.process_seqno",
        .pipeline = "seqno_to_postgres",
        .service_stage = "process_seqno",
        .kind = opentelemetry::trace::SpanKind::kInternal,
        .parent = std::nullopt,
        .start_system_time_ns = OtelSpan::system_now_ns(),
        .start_steady_time_ns = OtelSpan::steady_now_ns(),
    });
    if (otel_trace_state.otel_root_span_) {
        otel_trace_state.otel_root_span_->set_attribute("ton.mc_seqno", static_cast<std::int64_t>(mc_seqno));
        otel_trace_state.otel_root_span_->set_attribute("ton.indexer.attempt", static_cast<std::int64_t>(otel_trace_state.attempt_));
        otel_trace_state.otel_root_span_->set_attribute("ton.indexer.is_in_sync", is_in_sync);
        otel_trace_state.otel_root_span_->set_attribute("ton.scheduler.last_known_mc_seqno", static_cast<std::int64_t>(last_known_seqno_));
        otel_trace_state.otel_root_span_->set_attribute("ton.scheduler.last_indexed_mc_seqno", static_cast<std::int64_t>(last_indexed_seqno_));
        otel_trace_state.otel_root_span_->set_attribute("ton.scheduler.seqno_lag", static_cast<std::int64_t>(last_known_seqno_) - static_cast<std::int64_t>(mc_seqno));
        otel_trace_state.otel_root_span_->set_attribute("ton.scheduler.index_backlog", static_cast<std::int64_t>(last_known_seqno_) - static_cast<std::int64_t>(last_indexed_seqno_));
        otel_trace_state.otel_root_span_->set_attribute("ton.scheduler.avg_seqnos_per_sec_x1000", static_cast<std::int64_t>(avg_tps_ * 1000.0));
        otel_trace_state.otel_root_span_->set_attribute("ton.indexer.processing_seqnos", static_cast<std::int64_t>(processing_seqnos_.size()));
        otel_trace_state.otel_root_span_->set_attribute("ton.indexer.queue.pending_seqnos", static_cast<std::int64_t>(queued_seqnos_.size()));
    }
    seqno_otel_traces_[mc_seqno] = std::move(otel_trace_state);
}

void IndexScheduler::start_seqno_otel_stage(std::uint32_t mc_seqno, const std::string& stage_name) {
    auto it = seqno_otel_traces_.find(mc_seqno);
    if (it == seqno_otel_traces_.end() || !it->second.otel_root_span_) {
        return;
    }

    if (it->second.active_otel_stage_span_) {
        it->second.active_otel_stage_span_->end();
        it->second.active_otel_stage_span_.reset();
    }

    auto otel_parent_context = it->second.otel_root_span_->context();
    it->second.active_otel_stage_span_ = std::make_unique<OtelSpan>(OtelSpan::Options{
        .service_name = "ton-index-postgres",
        .span_name = std::string("ton.index_postgres.") + stage_name,
        .pipeline = "seqno_to_postgres",
        .service_stage = stage_name,
        .kind = opentelemetry::trace::SpanKind::kInternal,
        .parent = otel_parent_context,
        .start_system_time_ns = OtelSpan::system_now_ns(),
        .start_steady_time_ns = OtelSpan::steady_now_ns(),
    });
    if (it->second.active_otel_stage_span_) {
        it->second.active_otel_stage_span_->set_attribute("ton.mc_seqno", static_cast<std::int64_t>(mc_seqno));
        it->second.active_otel_stage_span_->set_attribute("ton.indexer.attempt", static_cast<std::int64_t>(it->second.attempt_));
        it->second.active_otel_stage_span_->set_attribute("ton.indexer.is_in_sync", it->second.is_in_sync_);
    }
}

void IndexScheduler::finish_seqno_otel_stage(std::uint32_t mc_seqno) {
    auto it = seqno_otel_traces_.find(mc_seqno);
    if (it == seqno_otel_traces_.end() || !it->second.active_otel_stage_span_) {
        return;
    }
    it->second.active_otel_stage_span_->end();
    it->second.active_otel_stage_span_.reset();
}

void IndexScheduler::finish_seqno_otel_trace(std::uint32_t mc_seqno) {
    auto it = seqno_otel_traces_.find(mc_seqno);
    if (it == seqno_otel_traces_.end()) {
        seqno_attempts_.erase(mc_seqno);
        return;
    }

    finish_seqno_otel_stage(mc_seqno);
    if (it->second.otel_root_span_) {
        it->second.otel_root_span_->set_attribute("ton.indexer.outcome", "completed");
        it->second.otel_root_span_->end();
    }
    seqno_otel_traces_.erase(it);
    seqno_attempts_.erase(mc_seqno);
}

void IndexScheduler::fail_seqno_otel_trace(std::uint32_t mc_seqno, const std::string& error_type, const td::Status& error, bool silent) {
    auto it = seqno_otel_traces_.find(mc_seqno);
    if (it == seqno_otel_traces_.end()) {
        return;
    }

    const auto error_message = error.to_string();
    if (it->second.active_otel_stage_span_) {
        it->second.active_otel_stage_span_->mark_error(error_type, error_message);
        it->second.active_otel_stage_span_->end();
        it->second.active_otel_stage_span_.reset();
    }
    if (it->second.otel_root_span_) {
        it->second.otel_root_span_->set_attribute("ton.indexer.outcome", "rescheduled");
        it->second.otel_root_span_->set_attribute("ton.indexer.reschedule_silent", silent);
        it->second.otel_root_span_->mark_error(error_type, error_message);
        it->second.otel_root_span_->end();
    }
    seqno_otel_traces_.erase(it);
}

void IndexScheduler::apply_otel_processing_lag(std::uint32_t mc_seqno, const ParsedBlock& parsed_block) {
    if (const auto* mc_block = find_masterchain_block(parsed_block); mc_block != nullptr) {
        set_seqno_otel_attribute(mc_seqno, "ton.block.processing_lag_ms", processing_lag_ms(mc_block->gen_utime), false);
    }
}
