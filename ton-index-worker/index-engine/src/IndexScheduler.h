#pragma once
#include <map>
#include <memory>
#include <optional>
#include <queue>
#include <unordered_map>
#include <unordered_set>
#include "td/actor/actor.h"

#include "IndexData.h"
#include "DbScanner.h"
#include "DbEventListener.h"
#include "ActionDetector.h"
#include "TraceAssembler.h"
#include "InsertManager.h"
#include "DataParser.h"
#include "smc-interfaces/InterfacesDetector.h"
#include "Otel.h"
#include "ReplayRun.h"
#include "TracePayloadBuffer.h"
#include "ClassifyWorker.h"
#include "smc-interfaces/ParentAccountCache.h"

using Detector = InterfacesDetector<JettonWalletDetectorR, JettonMasterDetectorR,
                                      NftItemDetectorR, NftCollectionDetectorR,
                                      GetGemsNftFixPriceSale, GetGemsNftFixPriceSaleV4,
                                      GetGemsNftAuction, VestingContract,
                                      NominatorPoolContract, TelemintContract>;

class IndexScheduler: public td::actor::Actor {
  friend class IndexSchedulerRetryTest;
private:
  std::deque<std::uint32_t> queued_seqnos_;
  std::set<std::uint32_t> processing_seqnos_;
  // TraceAssembler has consumed these blocks. Keep the stage input until the
  // final insert acknowledgment (or an intentional archive skip).
  struct AssembledSeqno {
    ParsedBlockPtr block;
    std::shared_ptr<const ParentAccountView> parent_view;
    unsigned retry_delay_seconds{1};
    bool retrying_insert{false};
  };
  std::unordered_map<std::uint32_t, AssembledSeqno> assembled_seqnos_;
  std::set<std::uint32_t> indexed_seqnos_;
  std::unordered_set<std::uint32_t> skip_insert_seqnos_;

  td::actor::ActorId<DbScanner> db_scanner_;
  td::actor::ActorId<InsertManagerInterface> insert_manager_;
  td::actor::ActorId<ParseManager> parse_manager_;
  td::actor::ActorOwn<TraceAssembler> trace_assembler_;
  std::optional<mch::ReplayRun> run_;
  std::shared_ptr<const mch::MchEnginePrep> prep_;
  std::vector<td::actor::ActorOwn<mch::ClassifyWorker>> classify_workers_;
  std::set<std::pair<std::uint32_t, td::Bits256>> manual_targets_;
  td::Promise<mch::RunReport> run_done_;
  mch::RunReport run_report_;
  std::map<std::uint32_t, mch::BlockClassification> block_results_;
  std::uint32_t next_classify_seqno_{0};
  std::set<std::uint32_t> ready_to_classify_;
  std::uint64_t suppressed_{0};
  std::uint64_t jobs_dispatched_{0};
  std::uint64_t jobs_done_{0};
  std::uint64_t slow_jobs_{0};
  std::uint64_t blocks_waited_{0};
  std::uint32_t warmup_until_{0};
  std::uint32_t warmup_scan_from_{0};
  std::uint32_t snapshot_seqno_{0};
  std::size_t snapshot_healthy_{0};
  std::vector<td::Bits256> warmup_seeds_;
  std::vector<td::Bits256> warmup_pending_ids_;
  std::uint64_t restore_failures_{0};
  std::uint64_t worker_errors_{0};
  std::optional<mch::TracePayloadBuffer> payload_buffer_;
  std::map<mch::TraceOutcome, std::uint64_t> classify_outcomes_;
  mch::ClassifyStats classify_stats_;
  std::shared_ptr<ParentAccountCache> parents_ = std::make_shared<ParentAccountCache>();
  std::shared_ptr<td::Destructor> watcher_;

  std::string working_dir_;

  std::uint32_t max_active_tasks_{32};
  std::int32_t last_known_seqno_{0};
  std::int32_t last_indexed_seqno_{0};
  // Highest seqno such that all seqnos from the current start point up to it
  // are acknowledged (inserted or intentionally skipped). Unlike
  // last_indexed_seqno_ it never runs ahead across in-flight gaps, so it is a
  // safe upper bound for the failover watchdog checks.
  std::int32_t contiguous_indexed_seqno_{0};
  std::int32_t from_seqno_{0};
  std::int32_t read_from_seqno_{0};
  std::int32_t to_seqno_{0};
  bool force_index_{false};
  bool collect_gramstat_{false};
  std::uint32_t prewarm_count_{50};
  bool is_in_sync_{false};
  std::uint32_t last_indexed_block_utime_{0};

  std::string db_event_fifo_path_;
  td::actor::ActorOwn<DbEventListener> db_event_listener_;
  std::optional<ton::BlockSeqno> pending_event_seqno_;
  bool event_catch_up_active_{false};
  td::Timestamp last_mc_applied_event_at_;

  td::Timestamp last_alarm_timestamp_;
  std::double_t avg_tps_{0};
  std::int64_t last_indexed_seqno_count_{0};
  std::uint64_t indexed_total_{0};

  QueueState max_queue_{30000, 30000, 500000, 500000};
  QueueState cur_queue_state_;

  std::int32_t stats_timeout_{10};
  td::Timestamp next_print_stats_;
  td::Timestamp next_statistics_flush_;

  std::unordered_map<ton::BlockSeqno, td::Timer> timers_;
  struct SeqnoOtelTraceState {
    std::uint32_t attempt_{0};
    bool is_in_sync_{false};
    std::unique_ptr<OtelSpan> otel_root_span_;
    std::unique_ptr<OtelSpan> active_otel_stage_span_;
  };
  std::unordered_map<std::uint32_t, SeqnoOtelTraceState> seqno_otel_traces_;
  std::unordered_map<std::uint32_t, std::uint32_t> seqno_attempts_;
public:
  IndexScheduler(td::actor::ActorId<DbScanner> db_scanner, td::actor::ActorId<InsertManagerInterface> insert_manager,
      td::actor::ActorId<ParseManager> parse_manager, std::string working_dir, std::int32_t from_seqno = 0, std::int32_t to_seqno = 0, bool force_index = false,
      std::uint32_t max_active_tasks = 32, QueueState max_queue = QueueState{30000, 30000, 500000, 500000}, std::int32_t stats_timeout = 10,
      std::shared_ptr<td::Destructor> watcher = nullptr, std::uint32_t prewarm_count = 50, std::string db_event_fifo_path = {},
      bool collect_gramstat = false,
      std::optional<mch::ReplayRun> run = std::nullopt, std::shared_ptr<const mch::MchEnginePrep> prep = nullptr,
      td::Promise<mch::RunReport> run_done = {})
    : db_scanner_(db_scanner), insert_manager_(insert_manager), parse_manager_(parse_manager),
      run_(std::move(run)), prep_(std::move(prep)),
      run_done_(std::move(run_done)), working_dir_(std::move(working_dir)),
      from_seqno_(from_seqno), to_seqno_(to_seqno), force_index_(force_index), collect_gramstat_(collect_gramstat),
      max_active_tasks_(max_active_tasks), prewarm_count_(prewarm_count), max_queue_(std::move(max_queue)),
      stats_timeout_(stats_timeout), watcher_(watcher), db_event_fifo_path_(std::move(db_event_fifo_path)) {
        CHECK((!run_ || run_->mode != mch::RunMode::task || !is_bounded_archive_range()) &&
              "Task mode and bounded archive mode are mutually exclusive");
        CHECK(static_cast<bool>(run_) == static_cast<bool>(prep_));
        if (run_ && run_->selected_only) {
          CHECK(run_->mode == mch::RunMode::task);
          for (const auto &t : run_->expected) manual_targets_.emplace(t.mc_seqno_end, t.trace_id);
        }
        if (run_) {
          CHECK(run_->policy.workers > 0);
          if (run_->mode == mch::RunMode::task) {
            CHECK((run_->scan_from > 0 && run_->scan_from <= run_->scan_to &&
                   run_->scan_to < static_cast<std::uint32_t>(INT32_MAX)) && "Task scan bounds must fit the scheduler");
            CHECK(run_->no_insert_below == UINT32_MAX && "Task runs must disable inserts");
            from_seqno_ = 0;
            to_seqno_ = static_cast<std::int32_t>(run_->scan_to);
          } else if (!is_bounded_archive_range()) {
            to_seqno_ = 0;
          }
        }
      };

  void start_up() override;
  void alarm() override;
  void run();
  void get_contiguous_indexed_seqno(td::Promise<std::int32_t> promise);
private:
  void advance_contiguous_indexed_seqno();
  void schedule_next_seqnos();

  void schedule_seqno(std::uint32_t mc_seqno);
  void reschedule_seqno(std::uint32_t mc_seqno, bool silent = false);
  void seqno_fetched(std::uint32_t mc_seqno, schema::MasterchainBlockDataState block_data_state);
  void seqno_parsed(std::uint32_t mc_seqno, ParsedBlockPtr parsed_block);
  void seqno_traces_assembled(std::uint32_t mc_seqno, ParsedBlockPtr parsed_block);
  using AssembledStage = void (IndexScheduler::*)(std::uint32_t);
  td::Promise<ParsedBlockPtr> detector_promise(std::uint32_t mc_seqno, AssembledStage stage,
                                              AssembledStage next, const char* error_type);
  void detect_interfaces(std::uint32_t mc_seqno);
  void collect_token_history(std::uint32_t mc_seqno);
  void drain_classify_queue();
  void classify_seqno(std::uint32_t mc_seqno);
  void seqno_trace_classified(std::uint32_t mc_seqno, schema::Trace original, td::Result<mch::TraceClassificationResult> result,
                              td::Promise<td::Unit> promise);
  void seqno_classified(std::uint32_t mc_seqno, td::Result<td::Unit> result);
  void abort_classification(std::uint32_t mc_seqno, td::Status error);
  void detect_actions(std::uint32_t mc_seqno);
  void seqno_actions_processed(std::uint32_t mc_seqno);
  void collect_gramstat(std::uint32_t mc_seqno);
  void insert_seqno(std::uint32_t mc_seqno);
  void stage_failed(std::uint32_t mc_seqno, AssembledStage stage, std::string error_type, td::Status error);
  void retry_stage(std::uint32_t mc_seqno, AssembledStage stage);
  void seqno_queued_to_insert(std::uint32_t mc_seqno, QueueState status);
  void set_seqno_otel_attribute(std::uint32_t mc_seqno, const std::string& key,
                                const OtelStageSpan::AttributeValue& value, bool include_stage = true);
  void seqno_inserted(std::uint32_t mc_seqno, std::int32_t block_gen_utime);
  void handle_seqno_failure(std::uint32_t mc_seqno, std::string error_type, td::Status error, bool silent);

  void got_db_event(ton::tl_object_ptr<ton::ton_api::db_Event> event);
  void try_event_catch_up();
  void event_catch_up_finished(ton::BlockSeqno mc_seqno, td::Result<td::Unit> result);
  bool mc_applied_events_fresh() const;
  void note_indexed_block_utime(std::int32_t block_gen_utime);
  void update_sync_state();
  void request_insert_queue_state();

  void process_force_resume_state_initialized(td::Result<bool> R, ton::BlockSeqno start_seqno);
  void process_resume_seqno(td::Result<InsertManagerInterface::ResumeState> R);
  void process_replay_resume(InsertManagerInterface::ResumeState resume, td::Result<ton::BlockSeqno> oldest);
  void process_replay_snapshot(std::uint32_t next_seqno, std::uint32_t pg_next_seqno,
                               std::uint32_t oldest_available, td::Result<PendingSummary> summary,
                               std::optional<std::pair<std::uint32_t, std::uint32_t>> fallback_frontiers = std::nullopt);
  void process_archive_existing_seqnos(td::Result<std::vector<std::uint32_t>> R);
  void start_from_seqno(ton::BlockSeqno seqno, bool reset_trace_assembler);
  void got_newest_mc_seqno(std::uint32_t newest_mc_seqno);
  bool is_bounded_archive_range() const;
  bool should_insert_seqno(std::uint32_t mc_seqno) const;
  ton::BlockSeqno prewarm_start_seqno(ton::BlockSeqno seqno) const;
  void seqno_processed_without_insert(std::uint32_t mc_seqno, const char* reason, std::int32_t block_gen_utime);
  void maybe_finish_run();
  void maybe_finish_warmup();

  void got_insert_queue_state(QueueState status);

  void print_stats();
  void start_seqno_otel_trace(std::uint32_t mc_seqno, bool is_in_sync);
  void start_seqno_otel_stage(std::uint32_t mc_seqno, const std::string& stage_name);
  void finish_seqno_otel_stage(std::uint32_t mc_seqno);
  void finish_seqno_otel_trace(std::uint32_t mc_seqno);
  void fail_seqno_otel_trace(std::uint32_t mc_seqno, const std::string& error_type, const td::Status& error, bool silent);
  void apply_otel_processing_lag(std::uint32_t mc_seqno, const ParsedBlock& parsed_block);
};
