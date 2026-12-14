#include "IndexScheduler.h"
#include "smc-fixture.h"
#include "td/utils/port/path.h"
#include "vm/db/DynamicBagOfCellsDb.h"

namespace {

// Transient read of the pre-state needed by token history. An insert retry
// must not collect history a third time.
class FlakyReader final : public vm::CellDbReader {
 public:
  const block::StdAddress account{-1, td::Bits256::ones()};
  const td::Ref<vm::Cell> root = test_active_account(account, {});
  unsigned reads = 0;

  td::Result<td::Ref<vm::DataCell>> load_cell(td::Slice hash) override {
    CHECK(root->get_hash().as_slice() == hash);
    if (++reads == 1) {
      return td::Status::Error("injected token history read failure");
    }
    CHECK(reads == 2);
    return root->load_cell().move_as_ok().data_cell;
  }
  td::Result<std::vector<td::Ref<vm::DataCell>>> load_bulk(td::Span<td::Slice>) override {
    UNREACHABLE();
  }
  td::Ref<vm::Cell> create_unloaded_cell(const td::Ref<vm::Cell>&, int) override {
    UNREACHABLE();
  }
};

struct Results {
  unsigned attempts[4]{};
  std::weak_ptr<ParsedBlock> blocks[4];
  std::shared_ptr<FlakyReader> reader = std::make_shared<FlakyReader>();
  bool finished = false;
};

class FlakyInsert final : public InsertManagerInterface {
 public:
  FlakyInsert(td::actor::ActorId<IndexScheduler> index, Results& results) : index_(index), results_(results) {}
  void insert(std::uint32_t seqno, ParsedBlockPtr block, bool, td::Promise<QueueState> queued,
              td::Promise<InsertResult> inserted) override {
    CHECK(seqno == 2 || seqno == 3);  // MC 1 is prewarm
    CHECK(results_.blocks[seqno].lock() == block);
    const auto& mc = block->blocks_.front();
    if (seqno == 3) {
      CHECK(block->validator_round_results_.empty() && block->events_.size() == 1);
      CHECK(std::get<schema::ValidatorEvent>(block->events_.front()).event_type == "recover_requested");
      CHECK(block->traces_.size() == 2);
    } else {
      CHECK(block->traces_.size() == 1);
      CHECK(block->traces_.front().trace_id == mc.transactions.front().hash);
    }
    CHECK(block->jetton_wallet_states_ && block->nft_item_states_ && block->account_deltas_ && block->deployments_);
    queued.set_value(QueueState{});
    auto attempt = ++results_.attempts[seqno];
    if (seqno == 2 && attempt == 1) {
      retry_after_ = td::Timestamp::in(0.5);
      inserted.set_error(td::Status::Error("injected insert failure after queue ack"));
      return;
    }
    if (seqno == 2) {
      CHECK(attempt == 2 && retry_after_.is_in_past());
      // MC 3 is already acknowledged. The failover watermark cannot cross MC 2
      // until the insert callback, including on a follower.
      td::actor::send_closure(index_, &IndexScheduler::get_contiguous_indexed_seqno,
                              [inserted = std::move(inserted)](td::Result<std::int32_t> progress) mutable {
        CHECK(progress.move_as_ok() == 1);
        inserted.set_value({false});
      });
      return;
    }
    CHECK(attempt == 1);
    inserted.set_value({true});
  }
  void get_trace_inventory(std::uint32_t, std::uint32_t, td::Promise<std::vector<TraceInventoryRow>>) override { UNREACHABLE(); }
  void get_partitioned_seqno_bounds(td::Promise<std::pair<std::uint32_t, std::uint32_t>>) override { UNREACHABLE(); }
  void get_insert_queue_state(td::Promise<QueueState> p) override { p.set_value(QueueState{}); }
  void get_existing_seqnos(td::Promise<std::vector<std::uint32_t>>, std::int32_t, std::int32_t) override { UNREACHABLE(); }
  void ensure_resume_state_initialized(td::Promise<bool>, std::int32_t) override { UNREACHABLE(); }
  void get_resume_seqno(td::Promise<ResumeState>, std::int32_t, std::int32_t) override { UNREACHABLE(); }
 private:
  td::actor::ActorId<IndexScheduler> index_;
  Results& results_;
  td::Timestamp retry_after_;
};
}  // namespace

// Enter the production scheduler at the parsed-block boundary, without a node
// or a DB. Everything from TraceAssembler to the final insert callback is live.
class IndexSchedulerRetryTest final : public IndexScheduler {
 public:
  IndexSchedulerRetryTest(std::string dir, Results& results)
      : IndexScheduler({}, {}, {}, std::move(dir), 2, 3), results_(results) {}
  void start_up() override {
    IndexScheduler::start_up();
    insert_ = td::actor::create_actor<FlakyInsert>("insert", actor_id(this), std::ref(results_));
    insert_manager_ = insert_.get();
    collect_gramstat_ = true;
    last_known_seqno_ = 3;
    td::actor::send_closure(trace_assembler_, &TraceAssembler::set_expected_seqno, 1);
    auto config = test_smc_config(100, {}, {{1, vm::CellBuilder().store_zeroes(256).finalize()}});
    for (unsigned seqno : {3, 2, 1}) {
      auto parsed = std::make_shared<ParsedBlock>();
      parsed->mc_block_.config_ = config;
      auto& mc = parsed->blocks_.emplace_back();
      mc.workchain = -1;
      mc.seqno = seqno;
      mc.mc_block_workchain = -1;
      mc.mc_block_seqno = seqno;
      auto& tx = mc.transactions.emplace_back();
      tx.hash = td::sha256_bits256(std::to_string(seqno));
      tx.account = results_.reader->account;
      tx.mc_seqno = seqno;
      tx.orig_status = tx.end_status = schema::AccountStatus::nonexist;
      if (seqno == 2) {
        tx.orig_status = schema::AccountStatus::active;
        tx.account_state_hash_before = results_.reader->root->get_hash().bits();
        parsed->cell_db_reader_ = results_.reader;
      }
      if (seqno == 3) {
        // The tick needs historical Elector cells that are unavailable for MC 3.
        // The separate stake recovery action in the same block must still be inserted.
        tx.account = block::StdAddress(-1, td::Bits256::zero());
        schema::TrComputePhase_vm compute{};
        compute.success = true;
        tx.description.emplace<schema::TransactionDescr_tick_tock>().compute_ph = compute;
        auto recover = tx;
        recover.hash = td::sha256_bits256("recover");
        recover.account_state_hash_before = tx.account_state_hash_after;
        recover.lt = tx.lt + 1;
        recover.description.emplace<schema::TransactionDescr_ord>().compute_ph = compute;
        auto& msg = recover.in_msg.emplace();
        msg.source = "0:" + td::Bits256::ones().to_hex();
        msg.body = vm::CellBuilder().store_long(0x47657424, 32).store_long(1, 64).finalize();
        mc.transactions.push_back(std::move(recover));
      }
      results_.blocks[seqno] = parsed;
      processing_seqnos_.insert(seqno);
      timers_[seqno] = td::Timer();
      seqno_parsed(seqno, std::move(parsed));
    }
  }
  void tear_down() override {
    CHECK(queued_seqnos_.empty() && processing_seqnos_.empty() && assembled_seqnos_.empty() && timers_.empty());
    CHECK(contiguous_indexed_seqno_ == 3 && indexed_seqnos_.empty() && indexed_total_ == 3);
    results_.finished = true;
    td::actor::SchedulerContext::get().stop();
  }
 private:
  Results& results_;
  td::actor::ActorOwn<FlakyInsert> insert_;
};

int main() {
  auto dir = td::mkdtemp(td::get_temporary_dir(), "index-stage-retry").move_as_ok();
  Results results;
  td::actor::Scheduler scheduler({td::actor::Scheduler::NodeInfo{2}});
  scheduler.run_in_context([&] {
    td::actor::create_actor<IndexSchedulerRetryTest>("index", dir, std::ref(results)).release();
  });
  scheduler.run();
  CHECK(results.finished && results.reader->reads == 2);
  CHECK(results.attempts[1] == 0 && results.attempts[2] == 2 && results.attempts[3] == 1);
  const auto report = g_statistics.generate_report_and_reset();
  for (auto stage : {TRACE_ASSEMBLER_PROCESS_BLOCK, DETECT_INTERFACES_SEQNO, DETECT_ACTIONS_SEQNO}) {
    const auto line = report.find(histogram_names.at(stage));
    CHECK(line != std::string::npos);
    CHECK(report.find(" COUNT : 3 SUM :", line) < report.find('\n', line));
  }
  for (auto& weak : results.blocks) {
    CHECK(weak.expired());
  }
  td::rmrf(dir).ensure();
}
