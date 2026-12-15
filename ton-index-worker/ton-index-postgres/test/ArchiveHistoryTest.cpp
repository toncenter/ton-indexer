#include "ArchiveWriter.h"
#include "ClassifyCore.h"
#include "CreatePqKeys.h"
#include "convert-utils.h"
#include "td/utils/base64.h"
#include "vm/cells/CellBuilder.h"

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
  msg.body_boc = *convert::to_bytes(body).move_as_ok();
  return msg;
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
  if (seqno == 11) {
    schema::Transaction tx{};
    tx.lt = 50;
    tx.mc_seqno = seqno;
    tx.hash = hash(50);
    tx.now = UINT32_MAX;
    tx.account = block::StdAddress::parse(wallet).move_as_ok();
    tx.orig_status = tx.end_status = schema::AccountStatus::nonexist;
    tx.account_state_hash_before = tx.account_state_hash_after =
        vm::CellBuilder{}.store_long(0, 1).finalize()->get_hash().bits();
    tx.total_fees.grams = coins;
    tx.in_msg = publication(-239, 1);  // incoming only
    tx.in_msg->import_fee = coins;
    tx.out_msgs.push_back(publication(-239, 2));
    tx.out_msgs.push_back(publication(-3, 3));  // wrong network
    tx.out_msgs.push_back(publication(-239, 4));
    tx.out_msgs.back().bounced = true;
    tx.out_msgs.push_back(publication(-239, 5));
    tx.out_msgs.back().source = tx.out_msgs.back().destination = "0:" + std::string(64, '1');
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
  parsed.blocks_.push_back(std::move(block));
  const auto stake = seqno == 10 ? coins : td::make_refint(1);
  const auto participant = seqno == 10 ? td::make_refint(2) : coins;
  parsed.validator_elections_.push_back({100, 90, coins, participant, false, false, seqno,
      {{100, "validator", participant, 1, wallet, "adnl", seqno}}});
  parsed.validator_cycles_.push_back({100, 100, 200, 1, 1, UINT64_MAX, stake, seqno, 100, 20, 10, 10, 1, 1, 1,
      coins, coins, coins, 1, {{100, 0, "validator", "adnl", UINT64_MAX, stake, seqno}}});
  parsed.validator_complaints_.push_back({100, "complaint", "validator", {}, "escaped\\text\t\n\r",
      UINT32_MAX, 1, wallet, coins, coins, 0, "[]", "vset", -1, 75.25, true, seqno});
  // Block 5 intentionally has no actions. 9 exercises isolation of a
  // rejected row, 10 a capped summary, 11 a recoverable classification gap.
  parsed.classification_ = std::make_shared<mch::BlockClassification>();
  auto trace = [&](int id, mch::TraceOutcome outcome) -> mch::TraceClassificationResult& {
    auto& t = parsed.classification_->traces.emplace_back();
    t.trace.trace_id = hash(id);
    t.trace.mc_seqno_start = t.trace.mc_seqno_end = seqno;
    t.trace.start_utime = t.trace.end_utime = UINT32_MAX;
    t.trace.start_lt = t.trace.end_lt = id;
    t.trace.nodes_ = 1;
    t.outcome = outcome;
    return t;
  };
  if (seqno == 9) {
    for (int id : {90, 91}) {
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
    }
  } else if (seqno == 10) {
    auto& t = trace(100, mch::TraceOutcome::skipped_capped);
    t.capped_summary = mch::CappedTraceSummary{1, false, {wallet, wallet}};
  } else if (seqno == 11) {
    trace(110, mch::TraceOutcome::skipped_incomplete);
  }
  return task;
}

class Test : public td::actor::Actor {
  void start_up() override {
    run().start_immediate().detach();
  }

  td::actor::Task<td::Unit> run() {
    // Deliberately out of order. Participant in 11 has the same values
    // as in 9, but must still protect against an older snapshot from 10.
    auto writer = td::actor::create_actor<ArchiveWriter>("Writer", "", false, false);
    for (auto seqno : {9u, 11u, 10u}) {
      std::vector<InsertTaskStruct> batch;
      batch.push_back(fixture(seqno));
      if (seqno == 9) batch.push_back(fixture(5));  // sparse batch with a lost COMMIT response
      co_await td::actor::ask(writer.get(), &ArchiveWriter::write, std::move(batch));
    }
    td::actor::SchedulerContext::get().stop();
    co_return td::Unit{};
  }
};
}  // namespace

int main() {
  td::actor::Scheduler scheduler({2});
  scheduler.run_in_context([] { td::actor::create_actor<Test>("ArchiveTest").release(); });
  scheduler.run();
}
