#include "HistoryWriter.h"
#include "LeaderLease.h"
#include "ClassifyCore.h"
#include "CreatePqKeys.h"
#include "convert-utils.h"
#include "td/utils/base64.h"
#include "vm/cells/CellBuilder.h"
#include "vm/boc.h"

namespace {
const auto coins = td::dec_string_to_int256(std::string("1329227995784915872903807060280344575"));  // 2^120 - 1
const std::string wallet = "0:" + std::string(64, '0');

td::Bits256 hash(int value) {
  return vm::CellBuilder{}.store_long(value, 32).finalize()->get_hash().bits();
}

schema::Message publication(int network, int id) {
  auto leaf = vm::CellBuilder{}.store_long(2, 8).store_bytes(std::string(64, '\x5c')).finalize();
  auto body = vm::CellBuilder{}.store_long(create_pq_keys::opcode, 32).store_long(2, 8)
                  .store_long(network, 32).store_long(4, 3).store_long(0, 8).store_bytes(std::string(32, 0))
                  .store_long(1, 8).store_bytes(std::string(64, '\xab')).store_ref(leaf).finalize();
  schema::Message msg{};
  msg.hash = hash(id);
  msg.source = msg.destination = wallet;
  msg.opcode = create_pq_keys::opcode;
  msg.created_at = UINT32_MAX;
  msg.created_lt = 51;
  msg.bounced = false;
  msg.body = body;
  msg.body_boc = vm::std_boc_serialize(body, vm::BagOfCells::Mode::WithCRC32C).move_as_ok().as_slice().str();
  return msg;
}

schema::TrComputePhase_vm vm_phase(int initial, int final) {
  schema::TrComputePhase_vm result{};
  result.gas_fees = td::make_refint(0);
  result.vm_init_state_hash = initial ? hash(initial) : td::Bits256::zero();
  result.vm_final_state_hash = final ? hash(final) : td::Bits256::zero();
  return result;
}

InsertTaskStruct fixture(std::uint32_t seqno) {
  InsertTaskStruct task{seqno, std::make_shared<ParsedBlock>(), {}};
  auto& parsed = *task.parsed_block_;
  parsed.jetton_wallet_states_.emplace();
  parsed.nft_item_states_.emplace();
  schema::Block block{};
  block.seqno = seqno;
  block.mc_block_seqno = seqno;
  block.workchain = -1;
  block.global_id = -239;
  block.gen_utime = UINT32_MAX;
  block.root_hash = block.file_hash = block.rand_seed = block.created_by = td::base64_encode(hash(seqno).as_slice());
  block.global_balance = coins;
  if (seqno == 11 || seqno == 12) {
    schema::Transaction tx{};
    tx.lt = seqno == 11 ? 50 : 51;
    tx.mc_seqno = seqno;
    tx.hash = hash(tx.lt);
    tx.trace_id = hash(seqno * 10);
    tx.now = UINT32_MAX;
    tx.account = block::StdAddress::parse(wallet).move_as_ok();
    tx.orig_status = tx.end_status = schema::AccountStatus::nonexist;
    tx.account_state_hash_before = tx.account_state_hash_after =
        vm::CellBuilder{}.store_long(0, 1).finalize()->get_hash().bits();
    tx.total_fees.grams = coins;
    tx.description = schema::TransactionDescr_ord{
        .credit_ph = schema::TrCreditPhase{{}, {coins, {{42, coins}}}}, .compute_ph = vm_phase(0, 81)};
    tx.in_msg = publication(-239, 1);  // incoming only
    tx.in_msg->import_fee = coins;
    tx.out_msgs.push_back(publication(-239, 2));
    tx.out_msgs.back().value = schema::CurrencyCollection{coins, {{42, coins}}};
    tx.out_msgs.push_back(publication(-3, 3));  // wrong network
    tx.out_msgs.push_back(publication(-239, 4));
    tx.out_msgs.back().bounced = true;
    tx.out_msgs.push_back(publication(-239, 5));
    tx.out_msgs.back().source = tx.out_msgs.back().destination = "0:" + std::string(64, '1');
    parsed.events_.emplace_back(schema::DnsAuctionEvent{
        tx.hash, tx.lt, tx.now, seqno, tx.account, true, true,
        schema::DnsAuctionBid{tx.account, coins, "release", UINT32_MAX, schema::DnsAuctionOutbid{tx.account, coins}}});
    parsed.events_.emplace_back(schema::JettonBurn{
        {}, tx.hash, tx.lt, tx.now, false, seqno, UINT64_MAX, wallet, wallet, wallet, coins, wallet, tx.in_msg->body});
    parsed.events_.emplace_back(schema::NominatorPoolEvent{
        {}, tx.hash, tx.lt, tx.now, seqno, wallet, wallet, 0, "deposit", coins, coins, coins,
        coins, coins, coins, coins, false, false});
    parsed.events_.emplace_back(schema::NominatorPoolValidatorEvent{
        tx.hash, tx.lt, tx.now, seqno, wallet, wallet, "stake", coins, coins, coins, coins, UINT64_MAX, 100, 1});
    parsed.events_.emplace_back(schema::ValidatorEvent{
        tx.hash, tx.lt, tx.now, seqno, "stake", wallet, {}, {}, 100, UINT64_MAX, coins, {}});
    block.transactions.push_back(std::move(tx));
    parsed.validator_round_results_.push_back({100, std::string(64, 'a'), coins, coins, seqno, UINT32_MAX, 50, hash(50)});
  }
  if (seqno == 13) {
    const schema::TrStoragePhase storage{coins, {}, schema::acst_unchanged};
    auto add_tx = [&](schema::TransactionDescr description) {
      auto& tx = block.transactions.emplace_back();
      tx.lt = 60 + block.transactions.size();
      tx.mc_seqno = seqno;
      tx.hash = hash(tx.lt);
      tx.now = UINT32_MAX;
      tx.account = block::StdAddress::parse(wallet).move_as_ok();
      tx.orig_status = tx.end_status = schema::AccountStatus::nonexist;
      tx.account_state_hash_before = tx.account_state_hash_after =
          vm::CellBuilder{}.store_long(0, 1).finalize()->get_hash().bits();
      tx.total_fees.grams = coins;
      tx.description = std::move(description);
    };
    add_tx(schema::TransactionDescr_storage{storage});
    add_tx(schema::TransactionDescr_tick_tock{.storage_ph = storage, .compute_ph = vm_phase(81, 82)});
    add_tx(schema::TransactionDescr_split_prepare{.compute_ph = vm_phase(0, 0)});
    add_tx(schema::TransactionDescr_split_install{});
    add_tx(schema::TransactionDescr_merge_prepare{.storage_ph = storage});
    add_tx(schema::TransactionDescr_merge_install{.compute_ph = vm_phase(82, 0)});
  }
  parsed.blocks_.push_back(std::move(block));
  const auto participant = seqno == 10 ? td::make_refint(2) : coins;
  const std::string pubkey = std::string(62, '0') + "AB";
  const std::string adnl = std::string(62, '0') + "CD";
  parsed.validator_elections_.push_back({100, 90, coins, participant, false, false, seqno,
      {{100, pubkey, participant, UINT32_MAX, wallet, adnl, seqno}}});
  // One announcement per fixture: archive covers MC 5/9/10/11, live covers MC 11/12.
  if (seqno == 9 || seqno == 12) {
    parsed.validator_cycles_.push_back({99, 100, 200, 1, 1, UINT64_MAX, coins, seqno, 100, 20, 10, 10, 1, 1, 1,
        coins, coins, coins, UINT32_MAX, {{100, 0, pubkey, adnl, UINT64_MAX, coins, seqno}}});
  }
  parsed.validator_complaints_.push_back({100, adnl, pubkey, {}, "te6ccgEBAQEAAgAAAA==",
      UINT32_MAX, UINT32_MAX, wallet, coins, coins, UINT32_MAX, "[]", pubkey, -1, 75.25, true, seqno});
  // Block 5 intentionally has no actions. 9 exercises isolation of a
  // rejected row, 10 a capped summary, 11 a lone tick-tock.
  parsed.classification_ = std::make_shared<mch::BlockClassification>();
  auto trace = [&](int id, mch::TraceOutcome outcome) -> mch::TraceClassificationResult& {
    auto& t = parsed.classification_->traces.emplace_back();
    t.trace.trace_id = hash(id);
    t.trace.root_account = block::StdAddress::parse(id == 91 ? "-1:" + std::string(64, 'A') : wallet).move_as_ok();
    t.trace.mc_seqno_start = t.trace.mc_seqno_end = seqno;
    t.trace.start_utime = t.trace.end_utime = UINT32_MAX;
    t.trace.start_lt = t.trace.end_lt = id;
    t.trace.nodes_ = 1;
    parsed.traces_.push_back(t.trace);
    t.outcome = outcome;
    return t;
  };
  if (seqno == 9) {
    for (int id : {90, 91, 92}) {
      auto& t = trace(id, mch::TraceOutcome::classified);
      auto& a = t.rows.emplace_back();
      a.type = id == 90 ? "reject" : "valid";
      a.action_id = td::base64_encode(hash(id).as_slice());
      a.accounts = {wallet};
      a.start_lt = a.end_lt = id;
      a.start_utime = a.end_utime = UINT32_MAX;
      a.mc_seqno_end = seqno;
      t.rescue = a;
      t.rescue.type = "unknown";
      if (id == 91) {
        t.trace.external_hash = hash(89);
        t.trace.external_hash_norm = hash(90);
        a.parent_action_id = td::base64_encode(hash(90).as_slice());
        a.value_extra_currencies.emplace(42, coins->to_dec_string());
        a.tx_hashes = {a.action_id, a.parent_action_id};
        a.ancestor_type = {"p,1", "p2"};
        a.source = mch::Value::make_str("var$-1:9:AB8");
        a.destination = mch::Value::make_str("ext$5:F8");
        a.asset = mch::Value::make_str("addr_none");
        a.opcode = mch::Value::make_int64(-123);
        a.amount = mch::Value::make_int(td::dec_string_to_int256(std::string(
            "115792089237316195423570985008687907853269984665640564039457584007913129639935")));
        a.value = mch::Value::make_int64(-123450000);
        a.encoded_payload = std::string("\x01\x00\xff", 3);
        a.accounts = {wallet, "-01:" + std::string(64, 'a'), "-1:" + std::string(64, 'A')};
      }
      if (id == 92) {
        t.skipped_payload_actions = 1;
        t.failure_reason = std::string(196, 'x') + "€€";
      }
    }
  } else if (seqno == 10 || seqno == 12 || seqno >= 100) {
    auto& t = trace(seqno * 10, mch::TraceOutcome::skipped_capped);
    t.capped_summary = mch::CappedTraceSummary{1, false, {wallet, wallet}};
  } else if (seqno == 11) {
    trace(110, mch::TraceOutcome::skipped_lone_tick_tock);
  }
  return task;
}

class Test : public td::actor::Actor {
 public:
  explicit Test(std::string mode) : mode_(std::move(mode)) {}

 private:
  std::string mode_;

  td::actor::Task<td::Unit> handoff_test() {
    using namespace td::actor;
    auto first = create_actor<LeaderLease>("First", "", "first");
    auto second = create_actor<LeaderLease>("Second", "", "second");
    auto progress = create_actor<ProgressTracker>("Progress", "");
    pqxx::connection db;
    const auto expire = [&] {
      pqxx::work tx(db);
      tx.exec("UPDATE _ton_indexer_leader SET last_heartbeat = now() - interval '1 minute'");
      tx.commit();
    };
    // Both schedulers can prepare from 99. Neither has a batch yet.
    co_await ask(first.get(), &LeaderLease::wait_for_turn);
    co_await ask(second.get(), &LeaderLease::wait_for_turn);
    CHECK(pqxx::read_transaction(db).query_value<std::string>(
        "SELECT leader_worker_id FROM _ton_indexer_leader") == "none");

    const auto write = [&](const char* worker, std::uint32_t seqno) -> Task<td::Unit> {
      auto writer = create_actor<HistoryWriter>("Writer", "", false, false, true, storage::Bodies::ByHash,
                                                LiveHistory{progress.get(), worker, {}});
      std::vector<InsertTaskStruct> tasks;
      tasks.push_back(fixture(seqno));
      co_await ask(writer.get(), &HistoryWriter::write, std::move(tasks));
      co_return td::Unit{};
    };
    // An overlapping batch ends while the first is still writing. The
    // classification trigger for block 100 sleeps longer than the lease.
    auto first_batch = ask(first.get(), &LeaderLease::begin_batch, 99);
    auto other_batch = ask(first.get(), &LeaderLease::begin_batch, 99);
    co_await std::move(first_batch);
    co_await std::move(other_batch);
    co_await ask(first.get(), &LeaderLease::end_batch);
    auto standby = ask(second.get(), &LeaderLease::wait_for_turn);
    co_await write("first", 100);
    CHECK(!standby.await_ready());
    co_await ask(first.get(), &LeaderLease::end_batch);
    CHECK((co_await ask(progress.get(), &ProgressTracker::catch_up)) == 100);

    // The same owner can resume after expiry if nobody took over.
    expire();
    co_await ask(first.get(), &LeaderLease::begin_batch, 99);
    co_await ask(first.get(), &LeaderLease::end_batch);
    // No node has another batch for a full lease interval.
    co_await coro_sleep(td::Timestamp::in(21));
    co_await std::move(standby);
    CHECK(pqxx::read_transaction(db).query_value<bool>(
        "SELECT leader_worker_id='first' AND last_heartbeat < now()-interval '20 seconds' FROM _ton_indexer_leader"));

    // Only the second node has block 101. Resume from the current F.
    co_await ask(second.get(), &LeaderLease::begin_batch, 100);
    co_await write("second", 101);
    co_await ask(second.get(), &LeaderLease::end_batch);
    CHECK((co_await ask(progress.get(), &ProgressTracker::catch_up)) == 101);
    // Even after the successor goes idle, the first scheduler cannot return
    // using its old state. The parent checks the exit and the durable rows.
    expire();
    co_await ask(first.get(), &LeaderLease::begin_batch, 99);
    LOG(FATAL) << "Former leader resumed after takeover";
    co_return td::Unit{};
  }

  td::actor::Task<td::Unit> live_test() {
    using namespace td::actor;
    if (mode_ == "handoff") co_return co_await handoff_test();
    if (mode_ == "stale-frontier") {
      auto lease = create_actor<LeaderLease>("Stale", "", "stale");
      co_await ask(lease.get(), &LeaderLease::begin_batch, 99);
      LOG(FATAL) << "Acquired leadership with stale history";
    }
    auto progress = create_actor<ProgressTracker>("Progress", "");
    if (mode_ == "track") {
      for (int i = 0; i < 100; ++i) send_closure(progress.get(), &ProgressTracker::notify);
      auto f = co_await ask(progress.get(), &ProgressTracker::catch_up);
      LOG(INFO) << "Caught up to " << f;
      co_return td::Unit{};
    }
    const auto bodies = mode_ == "hot" ? storage::Bodies::ByBlock : storage::Bodies::ByHash;
    auto lease = create_actor<LeaderLease>("Lease", "", "test-leader");
    co_await ask(lease.get(), &LeaderLease::wait_for_turn);
    co_await ask(lease.get(), &LeaderLease::begin_batch, 10);
    LiveHistory live{progress.get(), "test-leader", [this](std::uint32_t last) -> Task<td::Unit> {
      CHECK(last == 12);
      pqxx::connection c;
      pqxx::work txn(c);
      // A second connection must see neither history nor actions. No leader lock may be held during the wait.
      CHECK(!txn.query_value<bool>("SELECT EXISTS (SELECT FROM blocks)"));
      CHECK(!txn.query_value<bool>("SELECT EXISTS (SELECT FROM actions UNION ALL SELECT FROM action_accounts)"));
      txn.exec("SET LOCAL lock_timeout = '2s'");
      txn.exec("SELECT * FROM _ton_indexer_leader FOR UPDATE");
      if (mode_ == "fenced") txn.exec("UPDATE _ton_indexer_leader SET leader_worker_id='successor'");
      txn.commit();
      co_return td::Unit{};
    }};
    auto writer = create_actor<HistoryWriter>("Writer", "", false, false, true, bodies, std::move(live));
    std::vector<InsertTaskStruct> batch;
    batch.push_back(fixture(12));
    batch.push_back(fixture(11));
    co_await ask(writer.get(), &HistoryWriter::write, std::move(batch));
    send_closure(lease.get(), &LeaderLease::end_batch);
    if (mode_ == "crash") {
      // Only the writer's own notification can start the blocked UPDATE.
      co_await coro_sleep(td::Timestamp::in(40));
    }
    CHECK((co_await ask(progress.get(), &ProgressTracker::catch_up)) == 12);
    co_return td::Unit{};
  }

  void start_up() override {
    run().start_immediate().detach();
  }

  td::actor::Task<td::Unit> run() {
    if (mode_ == "metrics" || mode_ == "mixed-metrics" || mode_ == "conflict") {
      auto existing = std::make_shared<ExistingBlocks>();
      const auto old = mode_ == "metrics" ? 5u : 9u;
      std::vector<InsertTaskStruct> batch;
      batch.push_back(fixture(old));
      auto& parsed = *batch.front().parsed_block_;
      parsed.classification_.reset();  // metric-only writes don't require MCH
      existing->emplace(old, ExistingBlock{mode_ == "conflict" ? "wrong" : parsed.blocks_.front().root_hash, true});
      if (mode_ == "mixed-metrics") batch.push_back(fixture(13));
      for (auto& task : batch) {
        const auto n = task.mc_seqno_;
        task.parsed_block_->account_deltas_ = schema::AccountDeltas{n, 123, 1, 2, 3};
        task.parsed_block_->deployments_.emplace().push_back(
            {n, 123, block::StdAddress::parse(wallet).move_as_ok(), n, hash(n), {}, 0});
      }
      auto writer = td::actor::create_actor<HistoryWriter>("MetricsWriter", "", false, true, true,
          storage::Bodies::ByHash, std::nullopt, std::move(existing));
      co_await td::actor::ask(writer.get(), &HistoryWriter::write, std::move(batch));
      td::actor::SchedulerContext::get().stop();
      co_return td::Unit{};
    }
    const bool replay = mode_ == "replay" || mode_ == "replay-raw";
    if (mode_ == "incomplete" || mode_ == "missing" || mode_ == "omitted" || mode_ == "no-rescue" ||
        mode_ == "rejected" || replay) {
      auto writer = td::actor::create_actor<HistoryWriter>("FaultWriter", "", replay, false, mode_ != "replay-raw");
      std::vector<InsertTaskStruct> batch;
      batch.push_back(fixture(5));
      batch.push_back(fixture(9));
      auto& bc = batch.back().parsed_block_->classification_;
      if (mode_ == "incomplete") bc->traces.front().outcome = mch::TraceOutcome::skipped_incomplete;
      if (mode_ == "missing") bc.reset();
      if (mode_ == "omitted") bc->traces.pop_back();
      if (mode_ == "no-rescue") {
        bc->traces.front().rows.clear();
        bc->traces.front().rescue = {};
      }
      co_await td::actor::ask(writer.get(), &HistoryWriter::write, std::move(batch));
      td::actor::SchedulerContext::get().stop();
      co_return td::Unit{};
    }
    if (mode_ != "lost-commit") {
      (co_await live_test().wrap()).ensure();
      td::actor::SchedulerContext::get().stop();
      co_return td::Unit{};
    }
    // Deliberately out of order. Participant in 11 has the same values
    // as in 9, but must still protect against an older snapshot from 10.
    auto writer = td::actor::create_actor<HistoryWriter>("Writer", "", false, false, true);
    for (auto seqno : {9u, 11u, 10u}) {
      std::vector<InsertTaskStruct> batch;
      batch.push_back(fixture(seqno));
      if (seqno == 11) {
        // Simulate a snapshot seed with no in-memory summary. The query for
        // the capped unknown has to see this transaction's own COPY.
        batch.front().parsed_block_->classification_->traces.front().outcome = mch::TraceOutcome::skipped_capped;
      }
      if (seqno == 9) batch.push_back(fixture(5));  // sparse batch with a lost COMMIT response
      co_await td::actor::ask(writer.get(), &HistoryWriter::write, std::move(batch));
    }
    td::actor::SchedulerContext::get().stop();
    co_return td::Unit{};
  }
};
}  // namespace

int main(int argc, char** argv) {
  td::actor::Scheduler scheduler({2});
  scheduler.run_in_context([&] {
    td::actor::create_actor<Test>("HistoryTest", argc > 1 ? argv[1] : "lost-commit").release();
  });
  scheduler.run();
}
