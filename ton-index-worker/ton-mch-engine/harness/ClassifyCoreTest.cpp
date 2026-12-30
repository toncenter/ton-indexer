// Classify-core gate: topology guards, fallback and owned schema outcomes.
#include "ClassifyCoreTest.h"

#include "BlockTree.h"
#include "BuildDriver.h"
#include "CelldbTier2Lookup.h"
#include "ClassifyCore.h"
#include "ExprRuntime.h"
#include "EnginePrep.h"
#include "GenMatchers.h"
#include "HostRegistry.h"
#include "MsgParse.h"
#include "RedisActionSerialize.h"
#include "SchemaTraceLoader.h"
#include "SchemaTxTest.h"
#include "TieredLookupSource.h"
#include "IrTables.h"
#include "TraceModel.h"
#include "fixtures/FixtureLookupSource.h"
#include "host/HostImpls.h"
#include "smc-interfaces/Multisig.h"

#include "td/utils/base64.h"
#include "td/utils/misc.h"
#include "vm/boc.h"
#include "vm/cells/CellBuilder.h"
#include "vm/excno.hpp"
#include <msgpack.hpp>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace mch {
namespace {

int g_fail = 0;

void check(const std::string &name, bool ok) {
  std::printf("%s %s\n", ok ? "PASS" : "FAIL", name.c_str());
  if (!ok) g_fail++;
}

enum class HostThrow { vm_error, std_error, bad_alloc, no_gas, virt_error, unknown };
HostThrow g_serious_kind = HostThrow::bad_alloc;

EvalResult throwing_test_host(BuildEnv &, const std::vector<Value> &) {
  switch (g_serious_kind) {
    case HostThrow::vm_error: throw vm::VmError(vm::Excno::cell_und, "host vm error");
    case HostThrow::std_error: throw std::runtime_error("host standard error");
    case HostThrow::bad_alloc: throw std::bad_alloc();
    case HostThrow::no_gas: throw vm::VmNoGas();
    case HostThrow::virt_error: throw vm::VmVirtError();
    case HostThrow::unknown: throw 7;
  }
  return EvalResult{false, Value::null(), {}};
}

std::exception_ptr test_exception(HostThrow kind) {
  try {
    BuildEnv env;
    g_serious_kind = kind;
    throwing_test_host(env, {});
  } catch (...) {
    return std::current_exception();
  }
  return {};
}

void test_exception_message_prefixes() {
  check("exception_message/vm_prefix",
        exception_message(test_exception(HostThrow::vm_error), false) ==
            "vm exception: host vm error");
  check("exception_message/generic_prefix",
        exception_message(test_exception(HostThrow::std_error), true) ==
            "exception: host standard error");
  check("exception_message/generic_unprefixed",
        exception_message(test_exception(HostThrow::std_error), false) ==
            "host standard error");
}

void test_directional_field_guard() {
  Block block;
  block.btype = "tick_tock";
  Action action;
  action.destination = Value::make_bool(true);
  try {
    build_action(&block, action);
    check("action_build/directional_guard", false);
  } catch (const std::runtime_error &error) {
    check("action_build/directional_guard",
          std::string(error.what()) ==
              "action build produced invalid destination for tick_tock");
  }
}

void test_tier2_rate_format() {
  ClassifyStats stats;
  stats.lookups.tier1_hits = 3;
  stats.lookups.tier2_hits = 1;
  check("stats/tier2_rate", stats.format().find("tier2_rate=25%") != std::string::npos);
}

TraceContext make_host_test_context(const std::string &trace_id) {
  TraceContext ctx;
  ctx.trace.trace_id = trace_id;
  auto tx = std::make_unique<Transaction>();
  tx->hash = trace_id + "-tx";
  tx->lt = 100;
  tx->now = 200;
  tx->mc_block_seqno = 300;
  tx->account = "0:" + std::string(64, 'B');
  tx->descr = "ord";
  tx->orig_status = "active";
  tx->end_status = "active";
  auto in = std::make_unique<Message>();
  in->msg_hash = trace_id + "-message";
  in->tx_hash = tx->hash;
  in->tx_lt = tx->lt;
  in->direction = "in";
  in->source = "0:" + std::string(64, 'A');
  in->destination = tx->account;
  in->opcode = 0x11223344;
  in->value = 1000;
  in->tx = tx.get();
  tx->messages.push_back(std::move(in));
  ctx.trace.transactions.push_back(std::move(tx));
  ctx.tree = to_tree(ctx.trace);
  ctx.root = init_block(ctx.arena, ctx.tree.root);
  return ctx;
}

EvalResult call_throwing_host(BuildEnv &env, HostThrow kind) {
  static const HostFnEntry entry{throwing_test_host, 1};
  g_serious_kind = kind;
  return rt_call_hostfn(env, "throwing_test_host", &entry, {Value::make_block(env.anchor)});
}

CompiledMatcher test_matcher(std::string name, int artifact_index) {
  CompiledMatcher matcher;
  matcher.name = std::move(name);
  matcher.artifact_index = artifact_index;
  matcher.produces = {"call_contract"};
  matcher.anchor_kind = AnchorKind::BType;
  matcher.anchor_btypes = {"call_contract"};
  CompiledNode node;
  node.kind = NodeKind::BlockType;
  node.btype = "call_contract";
  matcher.nodes.push_back(std::move(node));
  return matcher;
}

int g_host_reject_calls = 0;
int g_parse_reject_calls = 0;
int g_success_calls = 0;
bool g_rejected_anchor_stayed_unconsumed = true;

BuildOutcome host_reject_build(BuildEnv &env) {
  g_host_reject_calls++;
  g_rejected_anchor_stayed_unconsumed &= env.anchor->parent == nullptr;
  EvalResult result = call_throwing_host(env, HostThrow::std_error);
  return result.faulted ? BuildOutcome::rejected(result.message) : BuildOutcome::accepted();
}

BuildOutcome required_parse_reject_build(BuildEnv &env) {
  g_parse_reject_calls++;
  g_rejected_anchor_stayed_unconsumed &= env.anchor->parent == nullptr;
  const Value malformed = Value::make_cell(vm::CellBuilder().finalize());
  EvalResult required = rt_parse_expr(malformed, {"ChangeDnsRecordMessage"}, false);
  return required.faulted ? BuildOutcome::rejected(required.message) : BuildOutcome::accepted();
}

BuildOutcome successful_build(BuildEnv &env) {
  g_success_calls++;
  g_rejected_anchor_stayed_unconsumed &= env.anchor->parent == nullptr;
  return BuildOutcome::accepted();
}

bool g_bad_payload_address = true;
bool g_payload_bad_first = false;
int g_payload_build_calls = 0;
BuildOutcome payload_address_build(BuildEnv &) {
  bool bad = g_bad_payload_address || (g_payload_bad_first && g_payload_build_calls == 0);
  ++g_payload_build_calls;
  BuildOutcome out = BuildOutcome::accepted();
  out.data = Value::make_dict({
      {"response_address", Value::make_account_raw(bad ? "bad-address" :
                                                    "0:" + std::string(64, 'A'))},
      {"query_id", Value::make_int64(1)},
  });
  return out;
}

BuildOutcome negative_nft_index_build(BuildEnv &) {
  BuildOutcome out = BuildOutcome::accepted();
  out.data = Value::make_dict({
      {"new_owner", Value::make_account_raw("0:" + std::string(64, 'A'))},
      {"nft", Value::make_dict({{"index", Value::make_int64(-1)}})},
  });
  return out;
}

void test_payload_encode_failure_skips_one_action() {
  std::vector<CompiledMatcher> matchers{test_matcher("payload-encode", 0)};
  matchers.front().produces = {"jetton_transfer"};
  ClassifySetup setup;
  setup.included = {0};
  setup.build_fns.emplace(0, payload_address_build);
  MchEnginePrep prep{&matchers, std::move(setup)};

  schema::Transaction tx = schema_tx(1);
  TieredLookupSource::InterfaceMap interfaces;
  TieredLookupSource source(&interfaces);
  g_bad_payload_address = true;
  g_payload_bad_first = false;
  g_payload_build_calls = 0;
  auto bad = classify_schema_trace(prep, "payload-bad", {tx}, source);
  check("payload_failure/outcome", bad.outcome == TraceOutcome::classified);
  check("payload_failure/reason", bad.failure_reason.find("response_destination expects W:HEX address: bad-address") != std::string::npos);
  check("payload_failure/unknown_row", bad.rows.size() == 1 &&
        bad.rows.front().type == "unknown" && bad.unknown_row);
  check("payload_failure/skipped_one", bad.skipped_payload_actions == 1);
  EmuTraceView view;
  view.trace_id = "payload-bad";
  EmuTxRef node;
  node.finality = EmuFinality::emulated;
  view.nodes.push_back(std::move(node));
  const auto wire = serialize_redis_actions(bad.rows, view);
  auto decoded = msgpack::unpack(wire.data(), wire.size());
  const auto &published = decoded.get();
  bool unknown_wire = false;
  if (published.type == msgpack::type::ARRAY && published.via.array.size == 1) {
    const auto &row = published.via.array.ptr[0];
    if (row.type == msgpack::type::MAP) {
      const auto *type = at(row, "type");
      unknown_wire = type != nullptr && type->as<std::string>() == "unknown";
    }
  }
  check("payload_failure/unknown_on_wire", unknown_wire);

  schema::Transaction child = tx;
  child.hash.data()[31] = 3;
  child.account = block::StdAddress(0, child.hash);
  child.lt = 101;
  schema::Message link = *tx.in_msg;
  link.hash.data()[31] = 4;
  link.source = "0:" + tx.hash.to_hex();
  link.destination = "0:" + child.hash.to_hex();
  tx.out_msgs.push_back(link);
  child.in_msg = link;
  g_bad_payload_address = false;
  g_payload_bad_first = true;
  g_payload_build_calls = 0;
  auto mixed = classify_schema_trace(prep, "payload-mixed", {tx, child}, source);
  check("payload_mixed/two_actions_built", g_payload_build_calls == 2);
  check("payload_mixed/classified", mixed.outcome == TraceOutcome::classified);
  check("payload_mixed/one_good_row", mixed.rows.size() == 1);
  check("payload_mixed/one_skipped", mixed.skipped_payload_actions == 1);
  check("payload_mixed/reason", mixed.failure_reason.find("response_destination expects W:HEX address: bad-address") != std::string::npos);
  g_payload_bad_first = false;
  g_payload_build_calls = 0;
  auto good = classify_schema_trace(prep, "payload-good", {tx}, source);
  check("payload_failure/process_continues", good.outcome == TraceOutcome::classified &&
        !good.rows.empty() && good.skipped_payload_actions == 0 && good.failure_reason.empty());

  std::vector<CompiledMatcher> nft_matchers{test_matcher("negative-nft-index", 0)};
  nft_matchers.front().produces = {"nft_transfer"};
  ClassifySetup nft_setup;
  nft_setup.included = {0};
  nft_setup.build_fns.emplace(0, negative_nft_index_build);
  MchEnginePrep nft_prep{&nft_matchers, std::move(nft_setup)};
  auto nft_result = classify_schema_trace(nft_prep, "negative-nft-index", {tx}, source);
  check("nft_index/negative/not_skipped", nft_result.skipped_payload_actions == 0 &&
        nft_result.rows.size() == 1 && nft_result.rows.front().type == "nft_transfer");
  if (nft_result.rows.size() == 1 && nft_result.rows.front().type == "nft_transfer") {
    const auto &payload = nft_result.rows.front().encoded_payload;
    auto decoded_payload = msgpack::unpack(payload.data() + 1, payload.size() - 1);
    const auto *index = at_id(decoded_payload.get(), id_of("nft_index"));
    check("nft_index/negative/payload_round_trip",
          index != nullptr && index->as<std::string>() == "-1");
  }
}

const std::string kUncoveredWorkchainAddress = "1:" + std::string(64, 'A');

BuildOutcome uncovered_workchain_lookup_build(BuildEnv &env) {
  EvalResult lookup = rt_lookup_build(
      env, "nominator_pool", {Value::make_str(kUncoveredWorkchainAddress)});
  if (lookup.faulted) return BuildOutcome::rejected(lookup.message);
  return lookup.value.is_null() ? BuildOutcome::rejected("nominator pool lookup missed")
                                : BuildOutcome::accepted();
}

const std::string kTelemintLookupAddress = "0:" + std::string(64, 'A');

BuildOutcome telemint_lookup_build(BuildEnv &env) {
  EvalResult lookup = rt_lookup_build(
      env, "telemint_item", {Value::make_str(kTelemintLookupAddress)});
  if (lookup.faulted) return BuildOutcome::rejected(lookup.message);
  return lookup.value.is_null() ? BuildOutcome::rejected("telemint item lookup missed")
                                : BuildOutcome::accepted();
}

BuildOutcome serious_host_build(BuildEnv &env) {
  EvalResult result = call_throwing_host(env, g_serious_kind);
  return result.faulted ? BuildOutcome::rejected(result.message) : BuildOutcome::accepted();
}

void test_host_fn_exception_is_clean_rejection() {
  TraceContext ctx = make_host_test_context("host-clean-rejection");
  BuildEnv env;
  env.anchor = ctx.root;
  for (HostThrow kind : {HostThrow::vm_error, HostThrow::std_error}) {
    const std::string name = kind == HostThrow::vm_error ? "vm_error" : "std_error";
    bool threw = false;
    bool faulted = false;
    try {
      faulted = call_throwing_host(env, kind).faulted;
    } catch (...) {
      threw = true;
    }
    check("host_fn/clean_rejection/" + name + "/no_throw", !threw);
    check("host_fn/clean_rejection/" + name + "/faulted", faulted);
  }
}

void test_host_fn_error_rejects_attempt_and_next_matcher_runs() {
  TraceContext ctx = make_host_test_context("host-rejection-continuation");
  std::vector<CompiledMatcher> matchers{
      test_matcher("host-error", 0),
      test_matcher("required-parse-error", 1),
      test_matcher("success", 2),
  };
  ClassifySetup setup;
  setup.included = {0, 1, 2};
  setup.build_fns.emplace(0, host_reject_build);
  setup.build_fns.emplace(1, required_parse_reject_build);
  setup.build_fns.emplace(2, successful_build);
  FixtureLookupSource src(&ctx.trace.interfaces, &ctx.trace.code_hashes);
  g_host_reject_calls = 0;
  g_parse_reject_calls = 0;
  g_success_calls = 0;
  g_rejected_anchor_stayed_unconsumed = true;

  ClassifyResult result = classify_trace(ctx, matchers, setup, src);
  check("host_fn/continuation/no_trace_failure", !result.failure);
  check("host_fn/continuation/no_fallback", result.fallback_rows.empty());
  check("host_fn/continuation/host_attempted", g_host_reject_calls > 0);
  check("host_fn/continuation/required_parse_attempted", g_parse_reject_calls == 1);
  check("host_fn/continuation/later_matcher_ran", g_success_calls == 1);
  check("host_fn/continuation/rejections_did_not_consume",
        g_rejected_anchor_stayed_unconsumed);
  check("host_fn/continuation/success_action_preserved",
        result.actions.size() == 1 && result.actions.front().matcher_name == "success" &&
            result.actions.front().anchor == ctx.root &&
            ctx.root->parent == result.actions.front().produced);
}

void test_host_fn_serious_exception_stays_trace_failure() {
  struct Case {
    const char *name;
    HostThrow kind;
  };
  const std::vector<Case> cases{{"bad_alloc", HostThrow::bad_alloc},
                                {"no_gas", HostThrow::no_gas},
                                {"virt_error", HostThrow::virt_error},
                                {"unknown", HostThrow::unknown}};
  for (const Case &test : cases) {
    TraceContext ctx = make_host_test_context(std::string("host-classify-") + test.name);
    std::vector<CompiledMatcher> matchers{test_matcher("serious-host-error", 0)};
    ClassifySetup setup;
    setup.included = {0};
    g_serious_kind = test.kind;
    setup.build_fns.emplace(0, serious_host_build);
    FixtureLookupSource src(&ctx.trace.interfaces, &ctx.trace.code_hashes);
    ClassifyResult result = classify_trace(ctx, matchers, setup, src);
    check(std::string("host_fn/serious/") + test.name + "/trace_failed", result.failure);
    check(std::string("host_fn/serious/") + test.name + "/engine_fault",
          result.failure_category == FailureCategory::engine_fault);
    check(std::string("host_fn/serious/") + test.name + "/actions_discarded",
          result.actions.empty() && result.action_rows.empty());
    check(std::string("host_fn/serious/") + test.name + "/fallback_preserved",
          !result.fallback_rows.empty());
  }
}

const std::string kAuction = "0:" + std::string(64, 'A');
const std::string kNft = "0:" + std::string(64, 'B');
const std::string kBidder = "0:" + std::string(64, 'C');
const std::string kOwner = "0:" + std::string(64, 'D');
const std::string kMarketplace = "0:" + std::string(64, 'E');
const std::string kCollection = "0:" + std::string(64, 'F');
// Telegram Usernames, the collection a Fragment content URI is metadata for.
const std::string kFragmentCollection = "0:80D78A35F955A14B679FAA887FF4CD5BFC0F43B4A4EEA2A7E6927F3701B273C2";
const std::string kDnsCollection = "0:B774D95EB20543F186C06B371AB88AD704F7E256130CAF96189368A7D0CB6CCF";
const std::string kV1 = "/ACindAgW83MDT/7nKOMw8jBWexg2KpUMkCpLxBZLUA=";
const std::string kV2 = "ZmiHL6eXBUQ//UdSPo6eqfdquZ+aC1nSfej4GhwnudQ=";
const std::string kV3r2 = "G9nFo5v/t6DzQViLXdkrgTqEK/Ze8UEJOCIAzq+Pct8=";
const std::string kV3r3 = "u29ireD+stefqzuK6/CTCvmFU99gCTsgJ/Covxab/Ow=";
const std::string kV4r1 = "zlp4U06qps7tja/UhtB262CpsNbb+1Nnb2YmScBomVY=";

std::string boc_base64(const td::Ref<vm::Cell> &cell) {
  auto serialized = vm::std_boc_serialize(cell);
  return serialized.is_ok() ? td::base64_encode(td::Slice(serialized.ok())) : std::string{};
}

td::Ref<vm::Cell> comment_body(const std::string &comment) {
  return vm::CellBuilder().store_zeroes(32).store_bytes(comment).finalize();
}

block::StdAddress addr_with(unsigned char b, std::int32_t wc = 0) {
  td::Bits256 bits;
  std::memset(bits.data(), b, 32);
  return block::StdAddress(wc, bits);
}
block::StdAddress parse_std_addr(const std::string &raw) {
  block::StdAddress a;
  a.parse_addr(raw);
  return a;
}
std::string addr_str(const block::StdAddress &a) {
  return std::to_string(a.workchain) + ":" + a.addr.to_hex();
}
void store_std_addr(vm::CellBuilder &cb, const block::StdAddress &a) {
  cb.store_long(0b100, 3).store_long(a.workchain, 8).store_bytes(a.addr.as_slice());
}
void store_coins_u64(vm::CellBuilder &cb, std::uint64_t v) {
  int bytes = 0;
  for (std::uint64_t t = v; t > 0; t >>= 8) bytes++;
  cb.store_long(bytes, 4);
  if (bytes > 0) cb.store_long(v, bytes * 8);
}
td::Ref<vm::Cell> op_qid_body(std::uint32_t op, std::uint64_t qid = 1) {
  return vm::CellBuilder().store_long(op, 32).store_long(qid, 64).finalize();
}
td::Ref<vm::Cell> nft_transfer_body(const std::string &new_owner) {
  vm::CellBuilder cb;
  cb.store_long(0x5fcc3d14, 32).store_long(1, 64);
  store_std_addr(cb, parse_std_addr(new_owner));
  store_std_addr(cb, parse_std_addr(kOwner));
  return cb.store_long(0, 6).finalize();
}

Transaction *add_transaction(TraceContext &ctx, const std::string &name, std::int64_t lt,
                             const std::string &account, const std::string &source,
                             const std::string &destination, std::optional<std::uint32_t> opcode,
                             std::int64_t value, bool failed = false,
                             const td::Ref<vm::Cell> &body = {}) {
  auto tx = std::make_unique<Transaction>();
  tx->hash = name + "-tx";
  tx->lt = lt;
  tx->now = 200 + lt;
  tx->mc_block_seqno = 300;
  tx->account = account;
  tx->descr = "ord";
  tx->orig_status = "active";
  tx->end_status = "active";
  tx->aborted = failed;
  auto in = std::make_unique<Message>();
  in->msg_hash = name + "-message";
  in->tx_hash = tx->hash;
  in->tx_lt = lt;
  in->direction = "in";
  in->source = source;
  in->destination = destination;
  if (opcode) in->opcode = static_cast<std::int32_t>(*opcode);
  in->value = value;
  in->bounce = true;
  if (body.not_null()) in->content = MsgContent{name + "-body", boc_base64(body)};
  in->tx = tx.get();
  tx->messages.push_back(std::move(in));
  Transaction *out = tx.get();
  ctx.trace.transactions.push_back(std::move(tx));
  return out;
}

Transaction *add_root(TraceContext &ctx, const std::string &name, const std::string &account,
                      std::int64_t lt = 10) {
  Transaction *root = add_transaction(ctx, name, lt, account, "", account, std::nullopt, 0);
  root->messages.front()->source.reset();
  return root;
}

void link_child(Transaction *parent, Transaction *child) {
  auto out = std::make_unique<Message>();
  out->msg_hash = child->messages.front()->msg_hash;
  out->tx_hash = parent->hash;
  out->tx_lt = parent->lt;
  out->created_lt = child->lt;
  out->direction = "out";
  out->source = parent->account;
  out->destination = child->account;
  out->tx = parent;
  parent->messages.push_back(std::move(out));
}

// The content URI is display metadata; the teleitem gate requires both the
// Telemint interface and a StateInit-derived item address.
void add_nft_item(TraceContext &ctx, const std::string &address, bool fragment = false,
                  bool dns = false, const std::string &collection = kCollection,
                  std::optional<bool> telemint = std::nullopt,
                  const std::string &owner = kOwner) {
  Value::Fields content{{"uri", Value::make_str(fragment ? "https://nft.fragment.com/item" : "")}};
  Value::Fields item{{"address", Value::make_str(address)},
                     {"init", Value::make_bool(true)},
                     {"index", Value::make_int64(42)},
                     {"collection_address", Value::make_str(collection)},
                     {"owner_address", Value::make_str(owner)},
                     {"content", Value::make_dict(std::move(content))},
                     {"code_hash", Value::make_str(dns ? "i1/8nr/TkGTY1fVuRlnIJrt1k5I/XKSHKL5NYK9vUfk=" : "")}};
  Value::Fields ifaces{{"NftItem", Value::make_dict(std::move(item))}};
  if (telemint.value_or(fragment)) {
    ifaces.emplace_back("Telemint", Value::make_dict(Value::Fields{}));
  }
  ctx.trace.interfaces[address] = Value::make_dict(std::move(ifaces));
}

void add_nft_auction(TraceContext &ctx, const std::string &code_hash,
                     const std::string &item_owner = kAuction,
                     std::int64_t last_bid = 0,
                     std::optional<std::string> last_member = std::nullopt,
                     std::optional<std::string> jw = std::nullopt,
                     std::optional<std::string> jm = std::nullopt) {
  Value lm = last_member ? Value::make_str(*last_member)
                         : (last_bid > 0 ? Value::make_str(kBidder) : Value::null());
  Value::Fields auction{{"mp_addr", Value::make_str(kMarketplace)},
                        {"nft_addr", Value::make_str(kNft)},
                        {"last_bid", Value::make_int64(last_bid)},
                        {"last_member", std::move(lm)},
                        {"nft_owner", Value::make_str(kOwner)},
                        {"code_hash", Value::make_str(code_hash)},
                        {"jetton_wallet", jw ? Value::make_str(*jw) : Value::null()},
                        {"jetton_master", jm ? Value::make_str(*jm) : Value::null()}};
  ctx.trace.interfaces[kAuction] =
      Value::make_dict({{"NftAuction", Value::make_dict(std::move(auction))}});
  if (!item_owner.empty()) {
    add_nft_item(ctx, kNft, false, false, kCollection, std::nullopt, item_owner);
  }
}

void finish_trace(TraceContext &ctx, const std::string &name) {
  ctx.trace.trace_id = name;
  fill_trace_aggregates(ctx.trace);
  ctx.tree = to_tree(ctx.trace);
  ctx.root = init_block(ctx.arena, ctx.tree.root);
}

ClassifyResult classify_production(TraceContext &ctx) {
  const auto &matchers = gen_matchers_ir();
  const auto setup = prepare_classify(matchers);
  FixtureLookupSource source(&ctx.trace.interfaces, &ctx.trace.code_hashes);
  return classify_trace(ctx, matchers, setup, source);
}

Block *produced_by(const ClassifyResult &result, const std::string &name) {
  for (const CoreAction &action : result.actions) {
    if (action.matcher_name == name) return action.produced;
  }
  return nullptr;
}

std::size_t produced_count(const ClassifyResult &result, const std::string &name) {
  std::size_t count = 0;
  for (const CoreAction &action : result.actions) count += action.matcher_name == name;
  return count;
}

bool field_str(const Block *block, const char *name, const std::string &want) {
  const Value *value = block != nullptr ? block->data.field(name) : nullptr;
  return value != nullptr && (value->t == VType::Str || value->t == VType::Account) &&
         value->str == want;
}

bool field_num(const Block *block, const char *name, std::int64_t want) {
  const Value *value = block != nullptr ? block->data.field(name) : nullptr;
  return value != nullptr && value->num.not_null() &&
         value->num->to_dec_string() == std::to_string(want);
}

void test_auction_bid_raw_attempts() {
  struct Case {
    const char *name;
    const std::string *code_hash;
    std::optional<std::uint32_t> opcode;
    std::int64_t value;
    bool failed;
  };
  const std::vector<Case> cases{{"v1_low", &kV1, std::nullopt, 1, false},
                                {"v2_failed", &kV2, std::nullopt, 2, true},
                                {"v2_op3", &kV2, 3, 3, false},
                                {"v3r2", &kV3r2, 0x12345678, 3, false},
                                {"v3r2_op3", &kV3r2, 3, 4, false},
                                {"v3r3", &kV3r3, 4, 4, false},
                                {"v4r1_plain", &kV4r1, std::nullopt, 5, false},
                                {"v4r1_zero", &kV4r1, 0, 6, false},
                                {"v4r1_bid", &kV4r1, 0x344EF025, 7, false}};
  for (const Case &test : cases) {
    TraceContext ctx;
    add_transaction(ctx, test.name, 100, kAuction, kBidder, kAuction, test.opcode,
                    test.value, test.failed);
    add_nft_auction(ctx, *test.code_hash);
    finish_trace(ctx, test.name);
    ClassifyResult result = classify_production(ctx);
    Block *bid = produced_by(result, "getgems_auction_bid");
    const std::string prefix = std::string("auction_bid/raw/") + test.name;
    check(prefix + "/classified", !result.failure && bid != nullptr);
    check(prefix + "/fields",
          field_num(bid, "amount", test.value) && field_str(bid, "bidder", kBidder) &&
              field_str(bid, "auction", kAuction) && field_str(bid, "nft_address", kNft) &&
              field_num(bid, "nft_item_index", 42) &&
              field_str(bid, "nft_collection", kCollection));
    check(prefix + "/failed", bid != nullptr && bid->failed == test.failed);
  }
}

void test_auction_bid_item_families_and_negatives() {
  // StateInit-derived Telemint username address for index 42 under kFragmentCollection.
  const std::string kFragmentItem =
      "0:A985E8609294CBBD9E5B960FD1ED0F0D4D7AB2644C0C99727FC4A0FF9FAFCD7A";
  auto item_matches = [&](const std::string &name, const std::string &addr, const std::string &src,
                          std::uint32_t op, const td::Ref<vm::Cell> &body, bool fragment, bool dns,
                          const std::string &coll, const std::string &matcher,
                          std::optional<bool> telemint = std::nullopt) {
    TraceContext ctx;
    add_transaction(ctx, name, 100, addr, src, addr, op, 1000000000LL, false, body);
    add_nft_item(ctx, addr, fragment, dns, coll, telemint);
    finish_trace(ctx, name);
    ClassifyResult res = classify_production(ctx);
    return !res.failure && produced_by(res, matcher) != nullptr;
  };
  check("auction_bid/item/dns",
        item_matches("dns", kNft, kBidder, 0, {}, false, true, kDnsCollection, "auction_bid"));
  check("auction_bid/item/fragment",
        item_matches("fragment", kFragmentItem, kBidder, 0, {}, true, false, kFragmentCollection, "auction_bid"));
  check("auction_bid/item/dns_code_hash_foreign_collection_rejected",
        !item_matches("dns_foreign", kNft, kBidder, 0, {}, false, true, kCollection, "auction_bid"));
  check("auction_bid/item/fragment_lookalike_rejected",
        !item_matches("frag_lookalike", kNft, kBidder, 0, {}, true, false, kFragmentCollection, "auction_bid", true));
  check("teleitem/lookalike_cancel_rejected",
        !item_matches("frag_lookalike_cancel", kNft, kOwner, 0x371638AEu,
                      op_qid_body(0x371638AEu), true, false, kFragmentCollection, "teleitem_cancel_auction", true));
  check("auction_bid/item/fragment_uri_foreign_collection",
        !item_matches("frag_uri_foreign", kNft, kBidder, 0, {}, true, false, kCollection, "auction_bid", false));

  // GetGems auction escrow ownership: reject foreign owner, allow missing NFT item.
  for (const auto &[name, owner, want] : std::vector<std::tuple<const char *, std::string, bool>>{
           {"negative/unowned_nft_rejected", kOwner, false},
           {"raw/missing_nft_item_allowed", "", true}}) {
    TraceContext ctx;
    add_transaction(ctx, name, 100, kAuction, kBidder, kAuction, std::nullopt, 10);
    add_nft_auction(ctx, kV4r1, owner);
    finish_trace(ctx, name);
    auto res = classify_production(ctx);
    check(std::string("auction_bid/") + name,
          !res.failure && (produced_by(res, "getgems_auction_bid") != nullptr) == want);
  }

  // Same-trace NFT settlement: v4r1 max-bid keeps bid+outbid (unless NFT transfer aborted);
  // v3r3 non-zero-op cancel/finish/stop commands never classify as bids.
  auto check_settle = [&](const char *check_name, const std::string &hash, std::uint32_t op,
                          const td::Ref<vm::Cell> &body, bool with_outbid, bool nft_aborted,
                          bool want_bid) {
    TraceContext ctx;
    Transaction *root = add_root(ctx, "st-r", kBidder, 90);
    Transaction *bid = add_transaction(ctx, "st-b", 100, kAuction, kBidder, kAuction,
                                       op, 6700000000LL, false, body);
    link_child(root, bid);
    if (with_outbid) {
      link_child(bid, add_transaction(ctx, "st-o", 110, kOwner, kAuction, kOwner, 0u, 4500000000LL,
                                      false, comment_body("Your bid has been outbid by another user")));
    }
    link_child(bid, add_transaction(ctx, "st-n", 120, kNft, kAuction, kNft, 0x5fcc3d14u,
                                    50000000LL, nft_aborted, nft_transfer_body(kBidder)));
    add_nft_auction(ctx, hash, kBidder, 6600000000LL, kBidder);
    finish_trace(ctx, check_name);
    ClassifyResult res = classify_production(ctx);
    Block *nt = produced_by(res, "nft_transfer");
    const Value *ip = nt ? nt->data.field("is_purchase") : nullptr;
    const bool has_bid = produced_by(res, "getgems_auction_bid") != nullptr;
    check(check_name, !res.failure && has_bid == want_bid &&
                          (!want_bid || (produced_by(res, "auction_outbid") != nullptr &&
                                         ip && ip->t == VType::Bool && ip->boolean)));
  };
  check_settle("auction_bid/v4r1_instant_settlement_keeps_bid_and_outbid",
               kV4r1, 0x344EF025u, op_qid_body(0x344EF025u), true, false, true);
  check_settle("auction_bid/v4r1_instant_settlement_failed_nft_still_rejected",
               kV4r1, 0x344EF025u, op_qid_body(0x344EF025u), true, true, false);
  for (const std::string &w : {std::string("cancel"), std::string("finish"), std::string("stop")}) {
    check_settle(("auction_bid/negative/v3r3_op7_" + w + "_with_settlement").c_str(),
                 kV3r3, 7u, vm::CellBuilder().store_long(7, 32).store_bytes(w).finalize(),
                 false, false, false);
  }

  auto deploy_op0 = comment_body("deploy");
  auto deploy_op7 = vm::CellBuilder().store_long(7, 32).store_bytes("deploy").finalize();
  auto deploy_ref = vm::CellBuilder().store_zeroes(32).store_bytes("deploy")
                        .store_ref(vm::CellBuilder().finalize()).finalize();
  auto deploy_nul = vm::CellBuilder().store_zeroes(32).store_bytes(td::Slice("deploy\0", 7)).finalize();
  auto deploy_split = vm::CellBuilder().store_zeroes(32).store_bytes("de")
                          .store_ref(vm::CellBuilder().store_bytes("ploy").finalize()).finalize();
  auto v4_fund_short = vm::CellBuilder().store_long(0x9AF07447u, 32).finalize();
  struct AuctionCase {
    const char *name;
    std::string hash, source;
    std::optional<std::uint32_t> opcode;
    td::Ref<vm::Cell> body;
    bool want_bid;
  };
  for (const AuctionCase &test : std::vector<AuctionCase>{
           {"negative/wrong_family", "unknown", kBidder, std::nullopt, {}, false},
           {"negative/v1_owner", kV1, kOwner, std::nullopt, {}, false},
           {"negative/v2_deploy", kV2, kBidder, 0, deploy_op0, false},
           {"negative/v2_deploy_nonzero_op", kV2, kBidder, 7, deploy_op7, false},
           {"negative/v2_deploy_with_ref", kV2, kBidder, 0, deploy_ref, false},
           {"negative/v3r3_admin", kV3r3, kBidder, 555, {}, false},
           {"negative/v3r3_op3_funding", kV3r3, kBidder, 3, {}, false},
           {"negative/v4r1_fund_qid", kV4r1, kBidder, 0x9AF07447u, op_qid_body(0x9AF07447u), false},
           {"negative/v4r1_fund_short", kV4r1, kBidder, 0x9AF07447u, v4_fund_short, false},
           {"negative/v4r1_body", kV4r1, kBidder, 0x12345678, {}, false},
           {"positive/v1_deploy_bid", kV1, kBidder, 0, deploy_op0, true},
           {"positive/v4r1_deploy_bid", kV4r1, kBidder, 0, deploy_op0, true},
           {"positive/v2_deploy_nul_bid", kV2, kBidder, 0, deploy_nul, true},
           {"positive/v3r3_deploy_split_bid", kV3r3, kBidder, 0, deploy_split, true}}) {
    TraceContext ctx;
    add_transaction(ctx, test.name, 100, kAuction, test.source, kAuction, test.opcode, 10, false, test.body);
    add_nft_auction(ctx, test.hash);
    finish_trace(ctx, test.name);
    ClassifyResult result = classify_production(ctx);
    const std::size_t n = produced_count(result, "auction_bid") +
                          produced_count(result, "getgems_auction_bid");
    check(std::string("auction_bid/") + test.name, !result.failure && (n > 0) == test.want_bid);
  }

  // Telemint exact 80-bit "#topup" (0 refs) is a top-up, not a bid; NUL/ref/split, owner, and .ton stay bids.
  auto topup_exact = comment_body("#topup");
  auto topup_nul = vm::CellBuilder().store_zeroes(32).store_bytes(td::Slice("#topup\0", 7)).finalize();
  auto topup_ref = vm::CellBuilder().store_zeroes(32).store_bytes("#topup")
                       .store_ref(vm::CellBuilder().finalize()).finalize();
  auto topup_split = vm::CellBuilder().store_zeroes(32).store_bytes("#to")
                         .store_ref(vm::CellBuilder().store_bytes("pup").finalize()).finalize();
  for (const auto &[name, addr, sender, body, frag, dns, coll, want] :
       std::vector<std::tuple<const char *, std::string, std::string, td::Ref<vm::Cell>,
                              bool, bool, std::string, bool>>{
           {"negative/fragment_topup_exact_rejected", kFragmentItem, kBidder, topup_exact, true, false, kFragmentCollection, false},
           {"positive/fragment_topup_nul", kFragmentItem, kBidder, topup_nul, true, false, kFragmentCollection, true},
           {"positive/fragment_topup_with_ref", kFragmentItem, kBidder, topup_ref, true, false, kFragmentCollection, true},
           {"positive/fragment_topup_split", kFragmentItem, kBidder, topup_split, true, false, kFragmentCollection, true},
           {"positive/fragment_owner_empty_op0", kFragmentItem, kOwner, {}, true, false, kFragmentCollection, true},
           {"positive/dns_topup_not_rejected", kNft, kBidder, topup_exact, false, true, kDnsCollection, true}}) {
    check(std::string("auction_bid/") + name,
          item_matches(name, addr, sender, 0, body, frag, dns, coll, "auction_bid") == want);
  }
}

void add_outbid_child(TraceContext &ctx, Transaction *parent, const std::string &name,
                      std::int64_t lt, bool fragment, const std::string &src_addr) {
  const auto body = fragment ? td::Ref<vm::Cell>{}
                             : comment_body("Your bid has been outbid by another user");
  Transaction *child = add_transaction(ctx, name, lt, kOwner, src_addr,
                                       kOwner, fragment ? std::optional<std::uint32_t>{0x557CEA20}
                                                        : std::nullopt,
                                       7, false, body);
  link_child(parent, child);
}

void test_auction_outbid_attempts() {
  const std::string kFragmentItem =
      "0:A985E8609294CBBD9E5B960FD1ED0F0D4D7AB2644C0C99727FC4A0FF9FAFCD7A";
  for (bool fragment : {false, true}) {
    const std::string family = fragment ? "fragment" : "getgems";
    const std::string &target = fragment ? kFragmentItem : kAuction;
    TraceContext ctx;
    Transaction *root = add_transaction(ctx, family + "_bid", 100,
                                        target, kBidder, target, std::nullopt, 10);
    add_outbid_child(ctx, root, family + "_refund_1", 110, fragment, target);
    if (fragment) add_nft_item(ctx, kFragmentItem, true, false, kFragmentCollection);
    else add_nft_auction(ctx, kV2);
    finish_trace(ctx, family + "_outbid");
    ClassifyResult result = classify_production(ctx);
    Block *bid = produced_by(result, fragment ? "auction_bid" : "getgems_auction_bid");
    Block *outbid = produced_by(result, "auction_outbid");
    const std::string prefix = "auction_outbid/" + family;
    check(prefix + "/one", !result.failure && produced_count(result, "auction_outbid") == 1);
    check(prefix + "/bid_top_level", bid != nullptr && outbid != nullptr && bid->parent == nullptr);
  }
}

void test_ext_addr_str_pruned_cell_is_clean_rejection() {
  auto data = vm::CellBuilder().store_long(0xabcd, 16).finalize();
  auto pruned = vm::CellBuilder::do_create_pruned_branch(data, 1)->virtualize(0);
  const Value pruned_addr = Value::make_obj({
      {"bits", Value::make_int64(16)}, {"value", Value::make_cell(std::move(pruned))}});
  bool threw = false;
  bool faulted = false;
  try {
    faulted = rt_builtin_ext_addr_str(pruned_addr).faulted;
  } catch (...) {
    threw = true;
  }
  check("builtin/ext_addr_str/pruned/no_throw", !threw);
  check("builtin/ext_addr_str/pruned/faulted", faulted);

  const Value plain_addr = Value::make_obj({
      {"bits", Value::make_int64(16)},
      {"value", Value::make_cell(vm::CellBuilder().store_long(0xabcd, 16).finalize())}});
  EvalResult rendered = rt_builtin_ext_addr_str(plain_addr);
  check("builtin/ext_addr_str/plain/rendered",
        !rendered.faulted && rendered.value.t == VType::Str && rendered.value.str == "16;abcd");
}

void test_out_messages_no_body_hash() {
  auto tx = std::make_unique<Transaction>();
  auto in = std::make_unique<Message>();
  in->direction = "in";
  in->tx = tx.get();
  Message *in_ptr = in.get();
  tx->messages.push_back(std::move(in));
  auto out = std::make_unique<Message>();
  out->direction = "out";
  out->tx = tx.get();
  tx->messages.push_back(std::move(out));

  EventNode node;
  node.msg = in_ptr;
  node.tx = tx.get();
  Block block;
  block.event_nodes.push_back(&node);
  EvalResult r = rt_builtin_out_messages(Value::make_block(&block));
  check("builtin/out_messages/no_body/ok",
        !r.faulted && r.value.t == VType::List && r.value.items && r.value.items->size() == 1);
  const Value *bh = r.value.items->front().field("body_hash");
  check("builtin/out_messages/no_body/hash_null", bh != nullptr && rt_is_null(*bh));

  // SchemaTraceLoader must store the body cell hash (not the envelope message hash) for out_messages().body_hash.
  schema::Transaction stx = schema_tx(2);
  schema::Message sout;
  sout.hash.as_slice().fill(0xAB);
  sout.body = vm::CellBuilder().store_long(0x12345678, 32).finalize();
  sout.body_boc = td::base64_encode(vm::std_boc_serialize(sout.body).move_as_ok().as_slice());
  stx.out_msgs.push_back(sout);
  auto loaded = schema_to_trace("schema-body-hash", {stx});
  check("schema/out_messages/load_ok", loaded.is_ok());
  if (loaded.is_ok()) {
    const Trace &loaded_trace = loaded.ok();
    EventNode snode;
    snode.tx = loaded_trace.transactions.front().get();
    snode.msg = snode.tx->messages.front().get();
    Block sblock;
    sblock.event_nodes.push_back(&snode);
    EvalResult sr = rt_builtin_out_messages(Value::make_block(&sblock));
    const Value *sbh = (!sr.faulted && sr.value.t == VType::List && sr.value.items && sr.value.items->size() == 1)
                           ? sr.value.items->front().field("body_hash")
                           : nullptr;
    const auto expected = sout.body->get_hash().as_slice().str();
    check("schema/out_messages/body_hash_matches_body_cell",
          sbh != nullptr && sbh->t == VType::Bytes && sbh->str == expected &&
              sbh->str != sout.hash.as_slice().str());
  }
}


// P -> C (child) -> G (grandchild), with G also reachable as one of P's
// next_blocks. G's topmost parent is P, so compaction must drop the edge
// instead of turning it into a self-edge.
void test_compact_connections_drops_self_edge() {
  BlockArena arena;
  Block *p = arena.make("call_contract");
  Block *c = arena.make("call_contract");
  Block *g = arena.make("call_contract");
  p->children_blocks.push_back(c);
  c->parent = p;
  c->children_blocks.push_back(g);
  g->parent = c;
  p->next_blocks.push_back(g);

  p->compact_connections();
  bool self_edge = false;
  for (const Block *n : p->next_blocks) {
    self_edge = self_edge || n == p;
  }
  check("block_tree/compact_connections/no_self_edge", !self_edge);
  check("block_tree/compact_connections/grandchild_edge_dropped", p->next_blocks.empty());

  // Merging one child of a compacted parent updates next_blocks in place, preserving equal-min_lt order.
  Block *parent = arena.make("call_contract");
  Block *c1 = arena.make("call_contract");
  Block *c2 = arena.make("call_contract");
  Block *c3 = arena.make("call_contract");
  EventNode n1, n2, n3;
  Transaction t1, t2, t3;
  t1.lt = 10; t2.lt = 10; t3.lt = 20;
  n1.tx = &t1; n1.is_tick_tock = true;
  n2.tx = &t2; n2.is_tick_tock = true;
  n3.tx = &t3; n3.is_tick_tock = true;
  c1->event_nodes = {&n1}; c1->calculate_min_max_lt();
  c2->event_nodes = {&n2}; c2->calculate_min_max_lt();
  c3->event_nodes = {&n3}; c3->calculate_min_max_lt();
  parent->connect(c1);
  parent->connect(c2);
  parent->connect(c3);
  parent->compact_connections();
  Block *wrapped = arena.make("wrapped");
  check("block_tree/in_place_replace/ok",
        parent->next_blocks_compacted && wrapped->merge_blocks({c2}) &&
            parent->next_blocks_compacted &&
            parent->next_blocks == std::vector<Block *>({c1, wrapped, c3}));
}

// X (self-edge) -> Y -> Z, merging {X, Y}. find_frontier walks X's next_blocks,
// so the self-edge would re-queue X forever; the frontier is still {Z}. Reached
// through merge_blocks because find_frontier is private.
void test_find_frontier_terminates_on_self_edge() {
  BlockArena arena;
  Block *x = arena.make("call_contract");
  Block *y = arena.make("call_contract");
  Block *z = arena.make("call_contract");
  y->min_lt_without_initiating_tx = 1;
  z->min_lt_without_initiating_tx = 2;
  x->connect(y);
  y->connect(z);
  x->next_blocks.push_back(x);

  Block *merged = arena.make("merged");
  check("block_tree/find_frontier/merge_accepted", merged->merge_blocks({x, y}));
  check("block_tree/find_frontier/frontier_is_outside_block",
        merged->next_blocks.size() == 1 && merged->next_blocks.front() == z);
  check("block_tree/find_frontier/frontier_reparented", z->previous_block == merged);
}

// Sibling subtrees sharing one unconsumed parent merge cleanly while preserving
// the parent and wiring the combined frontier.
void test_sibling_merge_under_shared_parent() {
  BlockArena arena;
  auto make_lt = [&](std::int64_t lt) {
    Block *b = arena.make("call_contract");
    b->min_lt = lt;
    b->min_lt_without_initiating_tx = lt;
    return b;
  };

  Block *parent = make_lt(1);
  Block *a = make_lt(10);
  Block *a_child = make_lt(11);
  Block *a_front = make_lt(12);
  Block *b = make_lt(20);
  Block *b_front = make_lt(21);
  Block *other = make_lt(30);
  parent->connect(a);
  parent->connect(b);
  parent->connect(other);
  a->connect(a_child);
  a_child->connect(a_front);
  b->connect(b_front);
  parent->compact_connections();

  Block *merged = arena.make("merged");
  check("block_tree/sibling_merge/accepted", merged->merge_blocks({b, a, a_child}));
  check("block_tree/sibling_merge/parent_preserved",
        parent->parent == nullptr && merged->previous_block == parent &&
            parent->next_blocks == std::vector<Block *>({merged, other}));
  check("block_tree/sibling_merge/frontier_combined",
        merged->next_blocks == std::vector<Block *>({a_front, b_front}) &&
            a_front->previous_block == merged && b_front->previous_block == merged);
}

// A Pred anchor is never prefiltered away and no build fn is registered, so the
// build_fns lookup throws: the shortest route to the failure path.
ClassifyResult classify_with_forced_failure(TraceContext &ctx) {
  std::vector<CompiledMatcher> matchers(1);
  matchers[0].name = "forced-failure";
  matchers[0].anchor_kind = AnchorKind::Pred;
  ClassifySetup setup;
  setup.included = {0};
  FixtureLookupSource src(&ctx.trace.interfaces, &ctx.trace.code_hashes);
  return classify_trace(ctx, matchers, setup, src);
}

// A single-transaction trace that fails classification still owns its root: the
// basic fallback serializes it, so no unknown action is minted.
void test_childless_root_failure_serializes_root() {
  TraceContext ctx = make_host_test_context("childless-root-failure");
  check("classify/childless_root_failure/no_children", ctx.tree.root->children.empty());

  ClassifyResult result = classify_with_forced_failure(ctx);
  check("classify/childless_root_failure/failed", result.failure);
  check("classify/childless_root_failure/one_fallback_row", result.fallback_rows.size() == 1);
  check("classify/childless_root_failure/row_is_the_root",
        result.fallback_rows.size() == 1 && result.fallback_rows.front().block != nullptr &&
            result.fallback_rows.front().block->anchor_tx_hash() == "childless-root-failure-tx");
  check("classify/childless_root_failure/no_unknown_trace", !result.unknown_trace);
}

void test_schema_tick_tock() {
  const std::vector<CompiledMatcher> matchers;
  MchEnginePrep prep{&matchers, {}};
  TieredLookupSource src(nullptr);
  schema::Transaction root{};
  root.hash.set_zero();
  root.account = block::StdAddress(0, root.hash);
  root.description = schema::TransactionDescr_tick_tock{};
  auto lone = classify_schema_trace(prep, "tick-tock", {root}, src);
  check("schema/lone_tick_tock/skipped", lone.outcome == TraceOutcome::skipped_lone_tick_tock);
  check("schema/lone_tick_tock/no_rows", lone.rows.empty());

  schema::Transaction child = root;
  child.hash.data()[31] = 1;
  child.lt = 1;
  child.description = schema::TransactionDescr_ord{};
  schema::Message message{};
  message.hash = child.hash;
  message.source = "0:" + root.hash.to_hex();
  message.destination = message.source;
  child.in_msg = message;
  root.out_msgs.push_back(message);
  auto pair = classify_schema_trace(prep, "tick-tock-child", {root, child}, src);
  check("schema/tick_tock_with_child/not_skipped",
        pair.outcome != TraceOutcome::skipped_lone_tick_tock);
}

void test_tier2_uncovered_workchain_miss_preserves_trace() {
  std::vector<CompiledMatcher> matchers{
      test_matcher("uncovered-workchain-lookup", 0),
  };
  matchers.front().ref_lookups.insert("nominator_pool");
  ClassifySetup setup;
  setup.included = {0};
  setup.build_fns.emplace(0, uncovered_workchain_lookup_build);
  setup.kinds.insert("nominator_pool");
  MchEnginePrep prep{&matchers, std::move(setup)};

  schema::Transaction tx = schema_tx(1);
  schema::TransactionDescr_ord descr{};
  schema::TrComputePhase_vm compute{};
  compute.exit_code = 0;
  descr.compute_ph = compute;
  tx.description = descr;
  tx.in_msg->bounce = true;

  AllShardStates states{vm::CellBuilder().finalize()};
  CelldbTier2Lookup tier2(&states, nullptr);
  int reads = 0;
  bool saw_uncovered_address = false;
  tier2.set_account_source(
      [&](const block::StdAddress &address)
          -> td::Result<std::optional<schema::AccountState>> {
        reads++;
        saw_uncovered_address = address.workchain == 1 &&
                                address.addr.to_hex() == std::string(64, 'A');
        return td::Status::Error("Account not found in shards");
      });
  TieredLookupSource source(
      nullptr, [&](const std::string &kind, const std::vector<Value> &args) {
        return tier2.fetch(kind, args);
      });

  auto result = classify_schema_trace(
      prep, "tier2-uncovered-workchain-miss", {tx}, source);
  check("schema/tier2_uncovered_workchain/looked_up_by_matcher",
        reads == 1 && saw_uncovered_address && source.stats().misses == 1);
  check("schema/tier2_uncovered_workchain/outcome",
        result.outcome == TraceOutcome::classified);
  check("schema/tier2_uncovered_workchain/rows_retained", !result.rows.empty());
  check("schema/tier2_uncovered_workchain/writer_persists",
        should_persist_outcome(result.outcome));
  BlockClassification block;
  TraceClassificationResult trace;
  trace.outcome = result.outcome;
  block.traces.push_back(std::move(trace));
  check("schema/tier2_uncovered_workchain/task_can_replace",
        outcomes_allow_replacement(block));
}

void test_tier2_telemint_lookup_for_trace_reference_without_transaction() {
  std::vector<CompiledMatcher> matchers{test_matcher("telemint-tier2", 0)};
  matchers.front().ref_lookups.insert("telemint_item");
  ClassifySetup setup;
  setup.included = {0};
  setup.build_fns.emplace(0, telemint_lookup_build);
  setup.kinds.insert("telemint_item");
  MchEnginePrep prep{&matchers, std::move(setup)};

  schema::Transaction tx = schema_tx(1);
  schema::Message out = std::move(*tx.in_msg);
  tx.in_msg.reset();
  out.source = "0:" + tx.hash.to_hex();
  out.destination = kTelemintLookupAddress;
  tx.out_msgs.push_back(std::move(out));

  AllShardStates states{vm::CellBuilder().finalize()};
  CelldbTier2Lookup tier2(
      &states, nullptr,
      [](const block::StdAddress &address, const td::Ref<vm::Cell> &,
         const td::Ref<vm::Cell> &, const std::shared_ptr<block::ConfigInfo> &)
          -> td::Result<TelemintContract::Result> {
        TelemintContract::Result result{};
        result.address = address;
        return result;
      });
  int reads = 0;
  tier2.set_account_source([&](const block::StdAddress &address)
                               -> td::Result<std::optional<schema::AccountState>> {
    reads++;
    if (address.workchain != 0 || address.addr.to_hex() != std::string(64, 'A')) {
      return std::optional<schema::AccountState>{};
    }
    schema::AccountState state{};
    state.account = address;
    state.code = vm::CellBuilder().finalize();
    state.data = vm::CellBuilder().finalize();
    return std::optional<schema::AccountState>{std::move(state)};
  });
  TieredLookupSource::InterfaceMap tier1_interfaces;
  TieredLookupSource source(
      &tier1_interfaces, [&](const std::string &kind, const std::vector<Value> &args) {
        return tier2.fetch(kind, args);
      });

  auto result = classify_schema_trace(
      prep, "tier2-telemint-trace-reference-no-transaction", {tx}, source);
  check("schema/tier2_telemint/reference_is_message_destination",
        (tx.account.workchain != 0 || tx.account.addr.to_hex() != std::string(64, 'A')) &&
            tx.out_msgs.front().destination == kTelemintLookupAddress);
  const auto telemint_hits = source.stats().tier2_hits_by_kind.find("telemint_item");
  check("schema/tier2_telemint/detected_from_cell_db",
        reads == 1 && source.stats().tier2_hits == 1 &&
            telemint_hits != source.stats().tier2_hits_by_kind.end() && telemint_hits->second == 1);
  check("schema/tier2_telemint/matcher_accepted", result.failure_reason.empty());
}

// An aborted FixedSaleCancel bounce must stay a standalone call_contract, not fold into the cancel.
void test_fixed_sale_cancel_bounce_not_absorbed() {
  TraceContext ctx;
  Transaction *seller = add_transaction(ctx, "seller", 1, kOwner, "", kOwner, 0xAC80EA4Du, 0, false);
  Transaction *sale = add_transaction(ctx, "sale", 3, kAuction, kOwner, kAuction, 0x474D0003u, 2800000, true);
  Transaction *bounce = add_transaction(ctx, "bounce", 5, kOwner, kAuction, kOwner, 0xFFFFFFFFu, 2612932, false);
  bounce->messages.front()->bounce = false;
  bounce->messages.front()->bounced = true;
  link_child(seller, sale);
  link_child(sale, bounce);
  finish_trace(ctx, "fixed-sale-cancel-bounce");

  const auto &matchers = gen_matchers_ir();
  const auto setup = prepare_classify(matchers);
  TieredLookupSource source(nullptr, [](const std::string &kind, const std::vector<Value> &) -> Value {
    if (kind == "nft_fixed_sale") {
      return Value::make_dict(Value::Fields{
          {"seller", Value::make_account_raw(kOwner)},
          {"nft", Value::make_account_raw(kNft)},
          {"fee_bps", Value::make_int64(500)},
          {"fee_address", Value::make_account_raw(kMarketplace)},
      });
    }
    if (kind == "nft_item") {
      return Value::make_dict(Value::Fields{
          {"address", Value::make_account_raw(kNft)},
          {"collection_address", Value::make_account_raw(kCollection)},
          {"index", Value::make_int64(42)},
      });
    }
    return Value{};
  });
  ClassifyResult result = classify_trace(ctx, matchers, setup, source);

  const ActionRow *cancel_row = nullptr;
  const ActionRow *bounce_row = nullptr;
  for (const ActionRow &row : result.action_rows) {
    if (row.block->btype == "nft_fixed_sale_cancel") cancel_row = &row;
    if (row.block->btype == "call_contract" && row.block->opcode && *row.block->opcode == 0xFFFFFFFFu) {
      bounce_row = &row;
    }
  }
  check("fixed_sale_cancel_bounce/cancel_present", cancel_row != nullptr);
  check("fixed_sale_cancel_bounce/bounce_present", bounce_row != nullptr);
  if (cancel_row != nullptr) {
    Action cancel;
    check("fixed_sale_cancel_bounce/build_cancel", build_action(*cancel_row, cancel));
    check("fixed_sale_cancel_bounce/cancel_failed", !cancel.success);
    check("fixed_sale_cancel_bounce/cancel_end_lt", cancel.end_lt == 3);
    check("fixed_sale_cancel_bounce/cancel_tx_count", cancel.tx_hashes.size() == 2);
  }
  if (bounce_row != nullptr) {
    check("fixed_sale_cancel_bounce/bounce_top_level",
          bounce_row->parent_action_id.empty() && bounce_row->ancestor_type.empty());
  }
}

// Multi-hop DEX routes (>=8 distinct keys) must collect all lookups in one round, not hit LookupNotConverged.
void test_dex_long_route_lookup_converges() {
  constexpr int kHops = 9;
  auto hex_addr = [](std::uint8_t id) {
    char buf[4];
    std::snprintf(buf, sizeof(buf), "%02X", static_cast<unsigned>(id));
    return "0:" + std::string(62, '0') + buf;
  };
  auto store_addr = [](vm::CellBuilder &cb, std::uint8_t id) {
    cb.store_long_bool(2, 2);
    cb.store_long_bool(0, 1);
    cb.store_long_bool(0, 8);
    cb.store_zeroes_bool(248);
    cb.store_long_bool(id, 8);
  };
  auto boc_b64 = [](const td::Ref<vm::Cell> &cell) {
    return td::base64_encode(vm::std_boc_serialize(cell).move_as_ok());
  };

  std::vector<std::unique_ptr<Message>> msgs;
  std::vector<std::unique_ptr<EventNode>> nodes;
  std::vector<std::unique_ptr<Block>> blocks;
  auto make_call = [&](std::uint32_t opcode, std::int64_t lt, const td::Ref<vm::Cell> &body) -> Block * {
    auto msg = std::make_unique<Message>();
    msg->opcode = static_cast<std::int64_t>(static_cast<std::int32_t>(opcode));
    msg->content = MsgContent{"", boc_b64(body)};
    auto node = std::make_unique<EventNode>();
    node->msg = msg.get();
    auto blk = std::make_unique<Block>();
    blk->btype = "call_contract";
    blk->opcode = opcode;
    blk->min_lt = lt;
    blk->event_nodes.push_back(node.get());
    Block *ptr = blk.get();
    msgs.push_back(std::move(msg));
    nodes.push_back(std::move(node));
    blocks.push_back(std::move(blk));
    return ptr;
  };

  // 1. DeDust failed 9-pool SwapStep chain.
  td::Ref<vm::Cell> next_step;
  for (int i = kHops - 1; i >= 1; --i) {
    vm::CellBuilder cb;
    store_addr(cb, static_cast<std::uint8_t>(0x10 + i));
    cb.store_long_bool(0, 1);
    cb.store_long_bool(1, 4);
    cb.store_long_bool(i + 1, 8);
    cb.store_long_bool(next_step.not_null() ? 1 : 0, 1);
    if (next_step.not_null()) cb.store_ref_bool(next_step);
    next_step = cb.finalize();
  }
  vm::CellBuilder swap_req_cb;
  swap_req_cb.store_long_bool(0xea06185du, 32);
  swap_req_cb.store_long_bool(0, 64);
  swap_req_cb.store_long_bool(0, 4);
  store_addr(swap_req_cb, 0x10);
  swap_req_cb.store_long_bool(0, 1);
  swap_req_cb.store_long_bool(0, 4);
  swap_req_cb.store_long_bool(1, 1);
  swap_req_cb.store_ref_bool(next_step);

  vm::CellBuilder payout_cb;
  payout_cb.store_long_bool(0xad4eb6f5u, 32);
  payout_cb.store_long_bool(0, 64);
  payout_cb.store_ref_bool(vm::CellBuilder().finalize());
  payout_cb.store_long_bool(0, 4);

  Block *dedust_ext = make_call(0x61ee542du, 1, vm::CellBuilder().finalize());
  Block *dedust_req = make_call(0xea06185du, 0, swap_req_cb.finalize());
  Block *dedust_payout = make_call(0xad4eb6f5u, 2, payout_cb.finalize());
  Value dedust_consumed = Value::make_list({Value::make_block(dedust_ext), Value::make_block(dedust_payout)});

  auto run_dedust = [&](int drop_pool_idx, Value &out_val, int &passes, bool &threw) {
    TieredLookupSource src(nullptr, [&, drop_pool_idx](const std::string &kind, const std::vector<Value> &args) -> Value {
      if (kind != "dedust_pool" || args.empty()) return Value::null();
      for (int i = 0; i < kHops; ++i) {
        if (args[0].str != hex_addr(static_cast<std::uint8_t>(0x10 + i))) continue;
        if (i == drop_pool_idx) return Value::null();
        Value a0 = i == 0
            ? Value::make_dict({{"is_ton", Value::make_bool(true)}, {"address", Value::null()}})
            : Value::make_dict({{"is_ton", Value::make_bool(false)},
                                {"address", Value::make_str(hex_addr(static_cast<std::uint8_t>(0x20 + i)))}});
        Value a1 = Value::make_dict({{"is_ton", Value::make_bool(false)},
                                     {"address", Value::make_str(hex_addr(static_cast<std::uint8_t>(0x21 + i)))}});
        return Value::make_dict({{"assets", Value::make_list({std::move(a0), std::move(a1)})}});
      }
      return Value::null();
    });
    const auto &dedust_fn = host_fns().at("dedust_swap_legs").fn;
    try {
      return run_two_phase(
          [&](BuildEnv &env) -> BuildOutcome {
            ++passes;
            EvalResult r = dedust_fn(env, {dedust_consumed, Value::null(), Value::make_block(dedust_req), Value::make_bool(true)});
            if (r.faulted) return BuildOutcome::rejected(r.message);
            out_val = std::move(r.value);
            return BuildOutcome::accepted();
          },
          dedust_ext, {}, dedust_consumed, {"dedust_pool"}, src, true);
    } catch (const LookupNotConverged &) {
      threw = true;
      return BuildOutcome::rejected("LookupNotConverged");
    }
  };

  int dedust_passes = 0, miss_passes = 0;
  bool dedust_threw = false, miss_threw = false;
  Value dedust_out, miss_out;
  BuildOutcome dedust_res = run_dedust(-1, dedust_out, dedust_passes, dedust_threw);
  const Value *dedust_dst = dedust_out.field("fallback_destination_asset");
  check("dex_long_route/dedust_9_hops_converges",
        !dedust_threw && !dedust_res.is_rejected && dedust_passes == 3 &&
        dedust_dst != nullptr && dedust_dst->t == VType::Asset &&
        dedust_dst->str == hex_addr(0x20 + kHops));
  const Value *dedust_min_out = dedust_out.field("min_out");
  check("dex_long_route/dedust_min_out_is_last_hop_limit",
        dedust_min_out != nullptr && dedust_min_out->t == VType::Amount &&
        td::cmp(dedust_min_out->num, kHops) == 0);
  BuildOutcome miss_res = run_dedust(1, miss_out, miss_passes, miss_threw);
  check("dex_long_route/dedust_genuine_miss_rejects_cleanly",
        !miss_threw && miss_res.is_rejected && miss_passes == 3 &&
        miss_res.reject_reason.find("dedust_pool missing for " + hex_addr(0x11)) != std::string::npos);

  // 2. STON.fi v2 9-hop swap route. Every hop carries the rest of the route in custom_payload.
  auto make_jt = [&](std::int64_t lt, std::uint8_t asset_id, std::uint8_t base_id, bool has_internal) {
    auto b = std::make_unique<Block>();
    b->btype = "jetton_transfer";
    b->min_lt = lt;
    b->data = Value::make_dict({
        {"has_internal_transfer", Value::make_bool(has_internal)},
        {"asset", Value::make_asset_jetton(hex_addr(asset_id))},
        {"amount", Value::make_amount(td::make_refint(100))},
        {"sender", Value::make_account_raw(hex_addr(base_id))},
        {"sender_wallet", Value::make_account_raw(hex_addr(base_id + 1))},
        {"receiver", Value::make_account_raw(hex_addr(base_id + 2))},
        {"receiver_wallet", Value::make_account_raw(hex_addr(base_id + 3))},
    });
    return b;
  };
  auto in_jt = make_jt(1, 0x40, 0x50, true);
  auto out_jt = make_jt(100, 0x40 + kHops, 0x54, true);

  std::vector<td::Ref<vm::Cell>> dex_payloads(kHops);
  for (int i = kHops - 1; i >= 0; --i) {
    const bool has_next = i + 1 < kHops;
    vm::CellBuilder sb;
    sb.store_long_bool(1, 4);
    sb.store_long_bool(i + 1, 8);
    store_addr(sb, 0x60);
    sb.store_long_bool(0, 4);
    sb.store_long_bool(has_next ? 1 : 0, 1);
    if (has_next) sb.store_ref_bool(dex_payloads[i + 1]);
    vm::CellBuilder dex;
    dex.store_long_bool(0x6664de2au, 32);
    store_addr(dex, static_cast<std::uint8_t>(0x31 + i));
    dex.store_long_bool(0, 2);
    dex.store_long_bool(0, 2);
    dex.store_long_bool(0, 64);
    dex.store_ref_bool(sb.finalize());
    dex_payloads[i] = dex.finalize();
  }

  std::vector<Value> stonfi_consumed_items;
  Block *last_pay = nullptr;
  auto add_hop = [&](int i, std::uint32_t exit_code) {
    vm::CellBuilder sw;
    sw.store_long_bool(0x6664de2au, 32);
    sw.store_long_bool(0, 64);
    sw.store_long_bool(0, 2);
    sw.store_long_bool(0, 4);
    sw.store_long_bool(0, 4);
    sw.store_ref_bool(dex_payloads[i]);

    vm::CellBuilder info;
    info.store_long_bool(0, 4);
    info.store_long_bool(1, 4);
    info.store_long_bool(100, 8);
    store_addr(info, static_cast<std::uint8_t>(0x31 + i));
    info.store_long_bool(0, 4);
    info.store_long_bool(0, 2);
    vm::CellBuilder pt;
    pt.store_long_bool(0x657b54f5u, 32);
    pt.store_long_bool(0, 64);
    pt.store_long_bool(0, 2);
    pt.store_long_bool(0, 2);
    pt.store_long_bool(0, 2);
    pt.store_long_bool(exit_code, 32);
    pt.store_long_bool(0, 1);
    pt.store_ref_bool(info.finalize());

    Block *sw_blk = make_call(0x6664de2au, 10 + i * 2, sw.finalize());
    Block *pt_blk = make_call(0x657b54f5u, 11 + i * 2, pt.finalize());
    sw_blk->next_blocks.push_back(pt_blk);
    if (i == 0) sw_blk->previous_block = in_jt.get();
    last_pay = pt_blk;
    stonfi_consumed_items.push_back(Value::make_block(sw_blk));
    stonfi_consumed_items.push_back(Value::make_block(pt_blk));
  };

  TieredLookupSource stonfi_src(nullptr, [&](const std::string &kind, const std::vector<Value> &args) -> Value {
    if (kind != "jetton_wallet" || args.empty()) return Value::null();
    for (int i = 0; i < kHops; ++i) {
      if (args[0].str == hex_addr(static_cast<std::uint8_t>(0x31 + i))) {
        return Value::make_dict({{"jetton", Value::make_str(hex_addr(static_cast<std::uint8_t>(0x41 + i)))}});
      }
    }
    return Value::null();
  });

  const auto &stonfi_fn = host_fns().at("stonfi_v2_swap_data").fn;
  auto run_stonfi = [&](Block *payout, Value &out_val, int &passes) {
    payout->previous_block = last_pay;
    stonfi_consumed_items.push_back(Value::make_block(payout));
    Value consumed = Value::make_list(std::exchange(stonfi_consumed_items, {}));
    const Block *anchor = (*consumed.items)[0].block;
    try {
      return !run_two_phase(
          [&](BuildEnv &env) -> BuildOutcome {
            ++passes;
            EvalResult r = stonfi_fn(env, {consumed});
            if (r.faulted) return BuildOutcome::rejected(r.message);
            out_val = std::move(r.value);
            return BuildOutcome::accepted();
          },
          anchor, {}, consumed, {"jetton_wallet"}, stonfi_src, true).is_rejected;
    } catch (const LookupNotConverged &) {
      return false;
    }
  };
  auto is_last_hop_limit = [](const Value *v) {
    return v != nullptr && v->t == VType::Amount && td::cmp(v->num, kHops) == 0;
  };

  int stonfi_passes = 0, refund_passes = 0;
  Value stonfi_out, refund_out;
  for (int i = 0; i < kHops; ++i) add_hop(i, 0xc64370e5u);
  const bool stonfi_ok = run_stonfi(out_jt.get(), stonfi_out, stonfi_passes);
  const Value *peer_swaps = stonfi_out.field("peer_swaps");
  check("dex_long_route/stonfi_v2_9_hops_converges",
        stonfi_ok && stonfi_passes == 3 &&
        peer_swaps != nullptr && peer_swaps->t == VType::List &&
        peer_swaps->items != nullptr && peer_swaps->items->size() == kHops);
  check("dex_long_route/stonfi_v2_min_out_is_last_hop_limit",
        is_last_hop_limit(stonfi_out.field("min_out_amount")));

  // The first hop refunds: destination and minimum come from the requested route.
  auto refund_jt = make_jt(100, 0x40, 0x54, true);
  add_hop(0, 0x5ffe1295u);
  const bool refund_ok = run_stonfi(refund_jt.get(), refund_out, refund_passes);
  const Value *refund_dst = refund_out.field("destination_asset");
  check("dex_long_route/stonfi_v2_refund_keeps_requested_route",
        refund_ok && refund_dst != nullptr && refund_dst->t == VType::Asset &&
        refund_dst->str == hex_addr(0x40 + kHops) &&
        is_last_hop_limit(refund_out.field("min_out_amount")));
}

// Verify RSVK v2 positive encoding and negative structural/network rejections end-to-end.
void test_create_pq_keys_validation() {
  auto r_prep = make_engine_prep();
  check("create_pq_keys/prep", r_prep.is_ok());
  if (r_prep.is_error()) return;
  const auto prep = r_prep.move_as_ok();

  constexpr std::uint32_t kRsvkOp = 0x5253564bu;
  const std::string wallet_hex = "007F71DC28E7578E06BD16BBE15361DDDFA56A40222DC4910261E05AA6C14BCE";
  const std::string wallet_addr = "0:" + wallet_hex;
  const std::string other_addr = "0:" + std::string(64, '1');
  const std::string ml_hex =
      "00342a64d9a6ca60c905b85054d21fbb9aefc1739d5d30e30de438480b4aea91"
      "4631789af8f8ce3406aed9b9f50a0cc13d09806e267e00517058b95a99d264bc";
  const std::string slh_hex =
      "8e060ed8829e43ff0d7c3abd893fce1c5bac36f36ea473a4ef4932955203339f"
      "891d8d6e23791bc660cbb7b11f7cfde0f345654c451d7d6e4e1cc6063150b4f2";
  const std::string wallet_bytes = td::hex_decode(td::Slice(wallet_hex)).move_as_ok();
  const std::string ml_bytes = td::hex_decode(td::Slice(ml_hex)).move_as_ok();
  const std::string slh_bytes = td::hex_decode(td::Slice(slh_hex)).move_as_ok();
  const std::string other_bytes(32, '\x11');

  struct BodyOpts {
    std::uint8_t version = 2;
    std::int32_t network = -239;
    bool wrong_wallet = false;
    bool anycast = false;
    std::uint8_t ml_tag = 1;
    int root_extra_bits = 0;  // +1 adds a bit, -1 truncates a bit
    int root_refs = 1;        // 0 missing, 1 normal, 2 extra
    std::uint8_t slh_tag = 2;
    int leaf_extra_bits = 0;
    bool leaf_extra_ref = false;
    bool leaf_special = false;
  };
  auto make_body = [&](const BodyOpts &o) -> td::Ref<vm::Cell> {
    vm::CellBuilder cb;
    cb.store_long_bool(kRsvkOp, 32);
    cb.store_long_bool(o.version, 8);
    cb.store_long_bool(o.network, 32);
    cb.store_long_bool(2, 2);
    cb.store_long_bool(o.anycast ? 1 : 0, 1);
    if (o.anycast) {
      cb.store_long_bool(1, 5);
      cb.store_long_bool(0, 1);
    }
    cb.store_long_bool(0, 8);
    const std::string &w = o.wrong_wallet ? other_bytes : wallet_bytes;
    cb.store_bytes_bool(w.data(), w.size());
    cb.store_long_bool(o.ml_tag, 8);
    if (o.version == 1) {
      cb.store_bytes_bool(ml_bytes.data(), 32);
      cb.store_long_bool(o.slh_tag, 8);
      cb.store_bytes_bool(slh_bytes.data(), 32);
      return cb.finalize();
    }
    if (o.root_extra_bits < 0) {
      cb.store_bytes_bool(ml_bytes.data(), 63);
      cb.store_long_bool(0, 7);
    } else {
      cb.store_bytes_bool(ml_bytes.data(), 64);
      if (o.root_extra_bits > 0) cb.store_long_bool(0, o.root_extra_bits);
    }
    if (o.root_refs >= 1) {
      td::Ref<vm::Cell> leaf;
      if (o.leaf_special) {
        vm::CellBuilder sb;
        sb.store_long_bool(2, 8);
        sb.store_zeroes_bool(256);
        leaf = sb.finalize(true);
      } else {
        vm::CellBuilder lb;
        lb.store_long_bool(o.slh_tag, 8);
        if (o.leaf_extra_bits < 0) {
          lb.store_bytes_bool(slh_bytes.data(), 63);
          lb.store_long_bool(0, 7);
        } else {
          lb.store_bytes_bool(slh_bytes.data(), 64);
          if (o.leaf_extra_bits > 0) lb.store_long_bool(0, o.leaf_extra_bits);
        }
        if (o.leaf_extra_ref) lb.store_ref_bool(vm::CellBuilder().finalize());
        leaf = lb.finalize();
      }
      cb.store_ref_bool(std::move(leaf));
    }
    if (o.root_refs >= 2) {
      cb.store_ref_bool(vm::CellBuilder().finalize());
    }
    return cb.finalize();
  };

  auto run_case = [&](const std::string &name, const td::Ref<vm::Cell> &body,
                      std::optional<std::int32_t> trace_net, const std::string &src_addr,
                      const std::string &dst_addr, bool bounced) -> SchemaClassifyResult {
    schema::Transaction send = schema_tx(10);
    td::Bits256 wallet_bits;
    std::memcpy(wallet_bits.data(), wallet_bytes.data(), 32);
    send.account = block::StdAddress(0, wallet_bits);
    send.in_msg->source = std::nullopt;
    send.in_msg->destination = wallet_addr;
    send.in_msg->opcode = 0x7369676e;
    send.lt = 1000;

    schema::Message pub{};
    pub.hash.set_zero();
    pub.hash.data()[31] = 20;
    pub.source = src_addr;
    pub.destination = dst_addr;
    pub.opcode = static_cast<std::int32_t>(kRsvkOp);
    pub.value = schema::CurrencyCollection{td::make_refint(1000000), {}};
    pub.bounced = bounced;
    pub.created_lt = 1001;
    pub.body = body;
    if (body.not_null()) {
      pub.body_boc = td::base64_encode(vm::std_boc_serialize(body).move_as_ok());
    }
    send.out_msgs.push_back(pub);

    schema::Transaction recv = schema_tx(11);
    recv.account = send.account;
    recv.lt = 2000;
    recv.in_msg = pub;

    TieredLookupSource::InterfaceMap interfaces;
    TieredLookupSource source(&interfaces);
    return classify_schema_trace(*prep, name, {send, recv}, source, trace_net);
  };

  auto check_positive = [&](const std::string &name, std::int32_t net) {
    BodyOpts opts;
    opts.network = net;
    auto res = run_case(name, make_body(opts), net, wallet_addr, wallet_addr, false);
    const Action *pq = nullptr;
    const Action *call = nullptr;
    for (const Action &a : res.rows) {
      if (a.type == "create_pq_keys") pq = &a;
      if (a.type == "call_contract") call = &a;
    }
    bool ok = res.outcome == TraceOutcome::classified && res.failure_reason.empty() &&
              pq != nullptr && pq->success && call != nullptr &&
              call->parent_action_id == pq->action_id && !pq->encoded_payload.empty() &&
              pq->encoded_payload[0] == '\x01';
    if (ok) {
      auto handle = msgpack::unpack(pq->encoded_payload.data() + 1, pq->encoded_payload.size() - 1);
      const auto &map = handle.get();
      const auto *ver = at_id(map, id_of("version"));
      const auto *nid = at_id(map, id_of("network_global_id"));
      const auto *ml = at_id(map, id_of("ml_dsa_44_hash"));
      const auto *slh = at_id(map, id_of("slh_dsa_sha2_192s_hash"));
      ok = ver != nullptr && ver->type == msgpack::type::POSITIVE_INTEGER && ver->via.u64 == 2 &&
           nid != nullptr && nid->as<std::string>() == std::to_string(net) &&
           ml != nullptr && ml->as<std::string>() == ml_hex &&
           slh != nullptr && slh->as<std::string>() == slh_hex;
    }
    check("create_pq_keys/" + name, ok);
  };
  check_positive("mainnet", -239);
  check_positive("testnet", -3);

  auto check_rejected = [&](const std::string &name, const td::Ref<vm::Cell> &body,
                            std::optional<std::int32_t> trace_net,
                            const std::string &src_addr, const std::string &dst_addr, bool bounced) {
    auto res = run_case(name, body, trace_net, src_addr, dst_addr, bounced);
    bool has_pq = false;
    bool has_call = false;
    for (const Action &a : res.rows) {
      if (a.type == "create_pq_keys") has_pq = true;
      if (a.type == "call_contract") has_call = true;
    }
    check("create_pq_keys/reject_" + name,
          res.outcome == TraceOutcome::classified && res.failure_reason.empty() && !has_pq && has_call);
  };

  const auto good = make_body({});
  check_rejected("missing_network_id", good, std::nullopt, wallet_addr, wallet_addr, false);
  check_rejected("wrong_network_id", good, -3, wallet_addr, wallet_addr, false);
  check_rejected("bounced", good, -239, wallet_addr, wallet_addr, true);
  check_rejected("wrong_sender", good, -239, other_addr, wallet_addr, false);
  check_rejected("wrong_destination", good, -239, wallet_addr, other_addr, false);

  auto check_bad_body = [&](const std::string &name, BodyOpts opts) {
    check_rejected(name, make_body(opts), -239, wallet_addr, wallet_addr, false);
  };
  { BodyOpts o; o.wrong_wallet = true; check_bad_body("wrong_payload_wallet", o); }
  { BodyOpts o; o.anycast = true; check_bad_body("anycast_wallet", o); }
  { BodyOpts o; o.version = 1; check_bad_body("rsvk_v1", o); }
  { BodyOpts o; o.ml_tag = 2; check_bad_body("ml_tag", o); }
  { BodyOpts o; o.root_extra_bits = 1; check_bad_body("root_extra_bit", o); }
  { BodyOpts o; o.root_extra_bits = -1; check_bad_body("root_truncated", o); }
  { BodyOpts o; o.root_refs = 0; check_bad_body("missing_ref", o); }
  { BodyOpts o; o.root_refs = 2; check_bad_body("extra_ref", o); }
  { BodyOpts o; o.slh_tag = 1; check_bad_body("slh_tag", o); }
  { BodyOpts o; o.leaf_extra_bits = 1; check_bad_body("leaf_extra_bit", o); }
  { BodyOpts o; o.leaf_extra_bits = -1; check_bad_body("leaf_truncated", o); }
  { BodyOpts o; o.leaf_extra_ref = true; check_bad_body("leaf_extra_ref", o); }
  { BodyOpts o; o.leaf_special = true; check_bad_body("leaf_special", o); }
}

const MchEnginePrep &shared_prep() {
  static const auto prep = make_engine_prep().move_as_ok();
  return *prep;
}

td::Ref<vm::Cell> jetton_msg_body(std::uint32_t op, std::uint64_t amt,
                                  const block::StdAddress &a1, const block::StdAddress *a2 = nullptr,
                                  bool custom_flag = false, std::uint64_t fwd_ton = 0,
                                  const td::Ref<vm::Cell> &fwd = {}) {
  vm::CellBuilder cb;
  cb.store_long(op, 32).store_long(1, 64); store_coins_u64(cb, amt); store_std_addr(cb, a1);
  if (a2) { store_std_addr(cb, *a2); if (custom_flag) cb.store_long(0, 1); store_coins_u64(cb, fwd_ton); }
  cb.store_long(fwd.not_null() ? 1 : 0, 1);
  if (fwd.not_null()) cb.store_ref(fwd);
  return cb.finalize();
}

void add_jw_iface(TieredLookupSource::InterfaceMap &ifaces, const block::StdAddress &addr,
                  const block::StdAddress &owner, const block::StdAddress &master) {
  schema::JettonWalletDataV2 jw{};
  jw.address = addr; jw.owner = owner; jw.jetton = master; jw.balance = td::make_refint(0);
  ifaces[addr].push_back(jw);
}

const Action *find_action(const SchemaClassifyResult &r, const std::string &type) {
  for (const Action &a : r.rows) if (a.type == type) return &a;
  return nullptr;
}
const Action *find_action(const SchemaClassifyResult &&, const std::string &) = delete;
bool has_action(const SchemaClassifyResult &r, const std::string &type) {
  return find_action(r, type) != nullptr;
}
std::optional<bool> action_success(const SchemaClassifyResult &r, const std::string &type) {
  const Action *a = find_action(r, type);
  return a ? std::optional<bool>(a->success) : std::nullopt;
}
bool action_has_account(const Action &a, const std::string &target) {
  return std::find(a.accounts.begin(), a.accounts.end(), target) != a.accounts.end();
}
bool has_call_op(const SchemaClassifyResult &r, std::int64_t op) {
  for (const Action &a : r.rows)
    if (a.type == "call_contract" && a.opcode.num.not_null() && a.opcode.num->to_long() == op) return true;
  return false;
}
std::string val_str(const Value &obj, const char *k) {
  const Value *f = obj.field(k); return (f && f->t == VType::Str) ? f->str : "";
}
std::int64_t val_long(const Value &obj, const char *k) {
  const Value *f = obj.field(k); return (f && f->num.not_null()) ? f->num->to_long() : -1;
}

struct SchemaTraceBuilder {
  std::vector<schema::Transaction> txs;
  std::uint8_t tx_tag = 1, msg_tag = 1;
  std::uint64_t lt = 100;

  std::size_t root(const block::StdAddress &acct, std::optional<std::uint32_t> in_op = std::nullopt,
                   std::optional<std::string> in_src = std::nullopt, const td::Ref<vm::Cell> &in_body = {}) {
    schema::Transaction tx = schema_tx(tx_tag++);
    tx.account = acct;
    tx.lt = lt;
    lt += 100;
    tx.in_msg->source = std::move(in_src);
    tx.in_msg->destination = addr_str(acct);
    if (in_op) {
      tx.in_msg->opcode = static_cast<std::int32_t>(*in_op);
      tx.in_msg->value = schema::CurrencyCollection{td::make_refint(50000000), {}};
      tx.in_msg->created_lt = tx.lt - 1;
    }
    if (in_body.not_null()) { tx.in_msg->body = in_body; tx.in_msg->body_boc = boc_base64(in_body); }
    txs.push_back(std::move(tx));
    return txs.size() - 1;
  }

  schema::Message make_out(std::size_t parent, std::optional<std::string> dst,
                           std::optional<std::uint32_t> op, const td::Ref<vm::Cell> &body,
                           std::int64_t val, bool bounce) {
    schema::Message m{};
    m.hash.set_zero(); m.hash.data()[30] = 1; m.hash.data()[31] = msg_tag++;
    m.source = addr_str(txs[parent].account);
    m.destination = std::move(dst);
    if (op) m.opcode = static_cast<std::int32_t>(*op);
    m.value = schema::CurrencyCollection{td::make_refint(val), {}};
    m.bounce = bounce;
    m.created_lt = txs[parent].lt + txs[parent].out_msgs.size() + 1;
    if (body.not_null()) { m.body = body; m.body_boc = boc_base64(body); }
    return m;
  }

  std::size_t send(std::size_t parent, const block::StdAddress &dst,
                   std::optional<std::uint32_t> op, const td::Ref<vm::Cell> &body = {},
                   std::int64_t val = 50000000, bool aborted = false, bool bounce = true) {
    auto m = make_out(parent, addr_str(dst), op, body, val, bounce);
    txs[parent].out_msgs.push_back(m);
    schema::Transaction child = schema_tx(tx_tag++);
    child.account = dst; child.lt = lt; lt += 100; child.in_msg = std::move(m);
    if (aborted) { schema::TransactionDescr_ord ord{}; ord.aborted = true; child.description = ord; }
    txs.push_back(std::move(child));
    return txs.size() - 1;
  }

  void ext_out(std::size_t parent, std::uint32_t op, const td::Ref<vm::Cell> &body) {
    txs[parent].out_msgs.push_back(make_out(parent, std::nullopt, op, body, 0, true));
  }
  std::string tx_hash_b64(std::size_t idx) const { return td::base64_encode(txs[idx].hash.as_slice()); }
  SchemaClassifyResult run(const std::string &id, TieredLookupSource::InterfaceMap &ifaces,
                           TieredLookupSource::Tier2Hook fallback = {}) const {
    TieredLookupSource src(&ifaces, std::move(fallback));
    return classify_schema_trace(shared_prep(), id, txs, src);
  }
  SchemaClassifyResult run(const std::string &id) const {
    TieredLookupSource::InterfaceMap ifaces;
    return run(id, ifaces);
  }
};

std::size_t add_jetton_transfer(SchemaTraceBuilder &tb, std::size_t from_tx,
                                const block::StdAddress &from_owner,
                                const block::StdAddress &src_jw,
                                const block::StdAddress &dst_jw,
                                const block::StdAddress &to_owner, std::uint64_t amt,
                                bool internal_aborted = false, std::uint64_t fwd_ton = 0,
                                const td::Ref<vm::Cell> &fwd_payload = {}) {
  auto jt = tb.send(from_tx, src_jw, 0x0f8a7ea5u,
                    jetton_msg_body(0x0f8a7ea5u, amt, to_owner, &from_owner, true, fwd_ton, fwd_payload));
  return tb.send(jt, dst_jw, 0x178d4519u,
                 jetton_msg_body(0x178d4519u, amt, from_owner, &from_owner, false, fwd_ton, fwd_payload),
                 50000000, internal_aborted);
}

// A direct notify emitted before internal_transfer must not hide internal_transfer
// from jetton_mint under single-match child arrows.
void test_jetton_mint_notify_before_internal() {
  const auto &matchers = gen_matchers_ir();
  const auto setup = prepare_classify(matchers);
  const CompiledMatcher *jm = nullptr;
  for (const auto &m : matchers) {
    if (m.name == "jetton_mint") { jm = &m; break; }
  }
  check("jetton_mint/found", jm != nullptr);
  if (jm == nullptr) return;
  int internal_slot = -1;
  for (std::size_t i = 0; i < jm->slot_names.size(); ++i) {
    if (jm->slot_names[i] == "internal") internal_slot = static_cast<int>(i);
  }
  BlockArena arena;
  Message in_msg;
  in_msg.direction = "in";
  EventNode in_node;
  in_node.msg = &in_msg;
  auto make_op = [&](std::uint32_t op, std::int64_t lt) {
    Block *b = arena.make("call_contract");
    b->opcode = op;
    b->min_lt = lt;
    b->event_nodes.push_back(&in_node);
    return b;
  };
  Block *mint = make_op(0x642b7d07u, 10);
  Block *notify = make_op(0x7362d09cu, 20);
  Block *internal = make_op(0x178d4519u, 30);
  mint->connect(notify);
  mint->connect(internal);
  auto matched = matcher_match(*jm, mint, setup.where_fns);
  check("jetton_mint/notify_before_internal_binds_internal",
        matched.has_value() && internal_slot >= 0 &&
        matched->captures[internal_slot].vals.size() == 1 &&
        matched->captures[internal_slot].vals[0] == internal &&
        matched->consumed.size() == 3);

  // Without JettonInternalTransfer, jetton_mint requires both an aborted mint tx and a readable body.
  const auto caller = addr_with(0x91), minter = addr_with(0x92), recipient = addr_with(0x93);
  vm::CellBuilder cb;
  cb.store_long(0x642b7d07, 32).store_long(1, 64);
  store_std_addr(cb, recipient);
  store_coins_u64(cb, 50);
  auto valid_body = cb.finalize();
  auto bad_body = vm::CellBuilder().store_long(0x642b7d07, 32).finalize();
  auto run_bare = [&](std::uint32_t op, const td::Ref<vm::Cell> &body, bool aborted) {
    SchemaTraceBuilder tb;
    tb.send(tb.root(caller), minter, op, body, 50000000, aborted);
    return action_success(tb.run("bare-mint"), "jetton_mint");
  };
  check("jetton_mint/successful_without_internal_rejected", !run_bare(0x642b7d07u, valid_body, false));
  check("jetton_mint/successful_op15_without_internal_rejected", !run_bare(0x15u, op_qid_body(0x15u), false));
  check("jetton_mint/aborted_with_readable_body_kept_failed",
        run_bare(0x642b7d07u, valid_body, true) == std::optional<bool>(false));
  check("jetton_mint/aborted_with_unreadable_body_rejected", !run_bare(0x642b7d07u, bad_body, true));
}

// multisig_create_order and multisig_execute bind to the order's verified
// multisig_address, and verify_multisig_order gates on official multisig-v2 code hashes.
void test_multisig_order_wallet_binding() {
  const auto creator = addr_with(0x11), real_wallet = addr_with(0x22);
  const auto other_wallet = addr_with(0x33), order_addr = addr_with(0x44);
  auto fake_code = vm::CellBuilder().store_long(0xdeadbeef, 32).finalize();
  auto fake_data = vm::CellBuilder().finalize();
  auto is_hash_err = [](const td::Status &st) {
    return st.is_error() && st.message().str().find("code hash mismatch") != std::string::npos;
  };
  check("multisig_binding/verify_rejects_null_code",
        is_hash_err(MultisigOrder::verify_multisig_order(
            order_addr, real_wallet, {}, fake_data, td::make_refint(1), nullptr)));
  check("multisig_binding/verify_rejects_unofficial_code",
        is_hash_err(MultisigOrder::verify_multisig_order(
            order_addr, real_wallet, fake_code, fake_data, td::make_refint(1), nullptr)));

  TieredLookupSource::InterfaceMap ifaces;
  schema::MultisigOrderData ord{};
  ord.address = order_addr;
  ord.multisig_address = real_wallet;
  ord.signers = {creator};
  ifaces[order_addr].push_back(ord);

  auto signers_cell = vm::CellBuilder().store_long(0x1234, 16).finalize();
  auto payload_cell = vm::CellBuilder().store_long(0x5678, 16).finalize();
  auto new_body = vm::CellBuilder().store_long(0xf718510f, 32).store_long(7, 64)
                      .store_zeroes(256).store_long(1, 1).store_long(0, 8)
                      .store_long(1800000000, 48).store_ref(payload_cell).finalize();
  auto run_create = [&](const block::StdAddress &wallet, bool approve, bool init_aborted = false) {
    vm::CellBuilder init_cb;
    init_cb.store_long(0x9c73fba2, 32).store_long(7, 64).store_long(1, 8).store_ref(signers_cell)
        .store_long(1800000000, 48).store_ref(payload_cell).store_long(approve ? 1 : 0, 1);
    if (approve) init_cb.store_long(0, 8);
    SchemaTraceBuilder tb;
    auto w = tb.send(tb.root(creator), wallet, 0xf718510fu, new_body, 100000000);
    tb.send(w, order_addr, 0x9c73fba2u, init_cb.finalize(), 50000000, init_aborted);
    return action_success(tb.run("msig-create", ifaces), "multisig_create_order");
  };
  check("multisig_binding/create_matching_wallet", run_create(real_wallet, true) == std::optional<bool>(true));
  check("multisig_binding/create_no_approve_decodes", run_create(real_wallet, false) == std::optional<bool>(true));
  check("multisig_binding/create_mismatched_wallet_rejected", !run_create(other_wallet, true));
  check("multisig_binding/create_aborted_init_fails",
        run_create(real_wallet, true, true) == std::optional<bool>(false));

  auto exec_body = vm::CellBuilder().store_long(0x75097f5d, 32).store_long(9, 64)
                       .store_zeroes(256).store_long(1800000000, 48).store_long(1, 8)
                       .store_zeroes(256).store_ref(payload_cell).finalize();
  auto run_exec = [&](const block::StdAddress &dst_wallet) {
    SchemaTraceBuilder tb;
    tb.send(tb.root(order_addr), dst_wallet, 0x75097f5du, exec_body);
    return has_action(tb.run("msig-exec", ifaces), "multisig_execute");
  };
  check("multisig_binding/execute_matching_wallet", run_exec(real_wallet));
  check("multisig_binding/execute_mismatched_wallet_rejected", !run_exec(other_wallet));
}

// Unverified body-supplied addresses and failed-action targets must not pollute Action.accounts.
void test_accounts_exclude_unverified_body_and_failed_targets() {
  const auto attacker = addr_with(0xA1), helper = addr_with(0xA2);
  const auto helper2 = addr_with(0xA3), victim = addr_with(0xEE);
  const std::string attacker_s = addr_str(attacker), helper_s = addr_str(helper), victim_s = addr_str(victim);

  // 1. Failed sale updates exclude uninvolved asset_secondary NFTs from accounts while keeping details.
  {
    Transaction tx; tx.account = helper_s; tx.hash = "tx-fail-sale"; tx.lt = 100;
    EventNode node; node.tx = &tx;
    auto check_sale_guard = [&](const char *btype, Value data, const char *name) {
      Block b; b.btype = btype; b.failed = true; b.data = std::move(data);
      b.event_nodes.push_back(&node);
      Action fail_act, ok_act;
      build_action(&b, fail_act); b.failed = false; build_action(&b, ok_act);
      check(name, fail_act.asset_secondary.str == victim_s &&
                      !action_has_account(fail_act, victim_s) && action_has_account(fail_act, helper_s) &&
                      action_has_account(ok_act, victim_s));
    };
    check_sale_guard("nft_fixed_sale_update",
                     Value::make_dict({{"source", Value::make_account_raw(attacker_s)},
                                       {"destination", Value::make_account_raw(helper_s)},
                                       {"nft_address", Value::make_account_raw(victim_s)}}),
                     "accounts_guard/failed_fixed_sale_update_excludes_victim_nft");
    check_sale_guard("nft_update_sale",
                     Value::make_dict({{"sender", Value::make_account_raw(attacker_s)},
                                       {"sale_contract", Value::make_account_raw(helper_s)},
                                       {"nft_address", Value::make_account_raw(victim_s)}}),
                     "accounts_guard/failed_sale_update_excludes_victim_nft");
    Block ms; ms.btype = "multisig_create_order"; ms.failed = true;
    ms.data = Value::make_dict({{"created_by", Value::make_account_raw(attacker_s)},
                                {"multisig", Value::make_account_raw(helper_s)},
                                {"order_contract_address", Value::make_account_raw(addr_str(helper2))},
                                {"signers", Value::make_list({Value::make_str(victim_s)})}});
    ms.event_nodes.push_back(&node);
    Action ms_fail, ms_ok;
    build_action(&ms, ms_fail); ms.failed = false; build_action(&ms, ms_ok);
    check("accounts_guard/failed_multisig_create_order_excludes_signers",
          !action_has_account(ms_fail, victim_s) && action_has_account(ms_ok, victim_s));
  }
  // 2. coffee_mev_protect_failed_swap body recipient excluded from accounts.
  {
    vm::CellBuilder cb; cb.store_long(0xee51ce51, 32).store_long(1, 64); store_std_addr(cb, victim);
    SchemaTraceBuilder tb; tb.send(tb.root(attacker), helper, 0xee51ce51u, cb.finalize(), 1000000);
    auto res = tb.run("accounts-cmev");
    const Action *mev = find_action(res, "coffee_mev_protect_failed_swap");
    check("accounts_guard/coffee_mev_failed_swap_excludes_victim",
          mev && mev->destination.str == victim_s && !action_has_account(*mev, victim_s));
  }
  // 3. tgbtc_mint_log_only rejects internal calls and excludes body recipient on ext-out logs.
  {
    vm::CellBuilder cb; cb.store_long(0x77a80ef3, 32); store_coins_u64(cb, 1000); store_std_addr(cb, victim); cb.store_zeroes(256);
    auto log_body = cb.finalize();
    SchemaTraceBuilder tb_int, tb_log;
    tb_int.send(tb_int.root(attacker), helper, 0x77a80ef3u, log_body, 1000000);
    check("accounts_guard/tgbtc_internal_call_rejected", !has_action(tb_int.run("accounts-tgbtc-int"), "tgbtc_mint_fallback"));
    tb_log.ext_out(tb_log.root(attacker), 0x77a80ef3u, log_body);
    auto res_log = tb_log.run("accounts-tgbtc-log");
    const Action *fb = find_action(res_log, "tgbtc_mint_fallback");
    check("accounts_guard/tgbtc_ext_out_log_excludes_victim",
          fb && fb->destination.str == victim_s && !action_has_account(*fb, victim_s));
  }
  // 4. cocoon_client_top_up uses proven msg.source instead of body send_excesses_to.
  {
    vm::CellBuilder cb; cb.store_long(0xf172e6c2, 32).store_long(1, 64); store_coins_u64(cb, 50); store_std_addr(cb, victim);
    SchemaTraceBuilder tb;
    tb.send(tb.send(tb.send(tb.root(attacker), helper, 0xf172e6c2u, cb.finalize(), 1000000),
                    helper2, 0x65448ff4u, {}, 500000), attacker, 0x2565934cu, {}, 100000);
    auto res = tb.run("accounts-cocoon");
    const Action *coc = find_action(res, "cocoon_client_top_up");
    check("accounts_guard/cocoon_uses_proven_source_and_excludes_victim",
          coc && coc->source.str == attacker_s && !action_has_account(*coc, victim_s));
  }
  // 5. tonstakers_delayed_withdrawal uses distributed.msg.destination, not body owner.
  {
    vm::CellBuilder cb; cb.store_long(0xed58b0b2, 32).store_long(1, 64); store_coins_u64(cb, 77); store_std_addr(cb, victim);
    SchemaTraceBuilder tb;
    tb.send(tb.send(tb.send(tb.root(attacker), helper, 0xf127fe4eu, {}, 1000000),
                    helper2, 0xed58b0b2u, cb.finalize(), 900000), attacker, 0xdb3b8abdu, {}, 800000);
    auto res = tb.run("accounts-tstk");
    const Action *wd = find_action(res, "stake_withdrawal");
    check("accounts_guard/tonstakers_uses_payout_destination_and_excludes_victim",
          wd && wd->source.str == attacker_s && !action_has_account(*wd, victim_s));
  }
}

// Bounceable burn_notification aborts fail jetton_burn; failed foreign burns fall back to call_contract.
void test_jetton_burn_rejected_notification() {
  const auto owner = addr_with(0x51), jwallet = addr_with(0x52);
  const auto jmaster = addr_with(0x53), stranger = addr_with(0x54);
  vm::CellBuilder cb;
  cb.store_long(0x595f07bc, 32).store_long(42, 64); store_coins_u64(cb, 5000); store_std_addr(cb, owner);
  auto burn_body = cb.finalize();
  TieredLookupSource::InterfaceMap ifaces;
  add_jw_iface(ifaces, jwallet, owner, jmaster);

  auto run_burn = [&](bool has_notif, bool bounce, bool notif_aborted,
                      const block::StdAddress &caller, bool burn_aborted = false) {
    SchemaTraceBuilder tb;
    auto w = tb.send(tb.root(caller), jwallet, 0x595f07bcu, burn_body, 50000000, burn_aborted, true);
    if (has_notif) tb.send(w, jmaster, 0x7bdd97deu, {}, 30000000, notif_aborted, bounce);
    return tb.run("jetton-burn-notif", ifaces);
  };
  for (const auto &[name, has_n, bounce, n_ab, is_stranger, b_ab, want] :
       std::vector<std::tuple<const char *, bool, bool, bool, bool, bool, std::optional<bool>>>{
           {"bounceable_aborted_notif_fails", true, true, true, false, false, false},
           {"non_bounceable_aborted_notif_stays_success", true, false, true, false, false, true},
           {"failed_owner_burn_stays_failed_burn", false, false, false, false, true, false},
           {"successful_non_owner_burn_kept", true, true, false, true, false, true}}) {
    check(std::string("jetton_burn/") + name,
          action_success(run_burn(has_n, bounce, n_ab, is_stranger ? stranger : owner, b_ab),
                         "jetton_burn") == want);
  }
  auto r_foreign = run_burn(false, false, false, stranger, true);
  check("jetton_burn/failed_foreign_burn_rejected_to_call_contract",
        !action_success(r_foreign, "jetton_burn") && has_call_op(r_foreign, 0x595f07bc));
}

// Failed jetton_transfers must come from a verified jetton_wallet of the same master.
void test_jetton_transfer_failed_sender_validation() {
  const auto attacker = addr_with(0x71), src_wallet = addr_with(0x72), dst_wallet = addr_with(0x73);
  const auto victim = addr_with(0x74), usdt_master = addr_with(0x75), scam_master = addr_with(0x76);
  auto run_jt = [&](bool internal_aborted, std::optional<block::StdAddress> sender_master) {
    SchemaTraceBuilder tb;
    add_jetton_transfer(tb, tb.root(attacker), attacker, src_wallet, dst_wallet, victim,
                        1000000, internal_aborted);
    TieredLookupSource::InterfaceMap ifaces;
    add_jw_iface(ifaces, dst_wallet, victim, usdt_master);
    if (sender_master) add_jw_iface(ifaces, src_wallet, attacker, *sender_master);
    return action_success(tb.run("jt-failed-sender", ifaces), "jetton_transfer");
  };
  check("jetton_transfer/failed_sender_and_master_validation",
        !run_jt(true, std::nullopt) && !run_jt(true, scam_master) &&
            run_jt(true, usdt_master) == std::optional<bool>(false) &&
            run_jt(false, std::nullopt) == std::optional<bool>(true));
}

// One-sided TONCO withdrawals preserve unpaid slot roles, reject missing
// transfers, propagate payout aborts, and ignore receiver-emitted PTonTransfer.
void test_tonco_withdraw_liquidity_one_side() {
  const auto user = addr_with(0x71), pool = addr_with(0x72), pos_nft = addr_with(0x73);
  const auto router = addr_with(0x74), router_jw0 = addr_with(0x75), router_jw1 = addr_with(0x76);
  const auto user_jw0 = addr_with(0x77), user_jw1 = addr_with(0x78);
  const auto master0 = addr_with(0x79), master1 = addr_with(0x7A);
  auto fee_cell = vm::CellBuilder().store_zeroes(512).finalize();
  auto start_body = vm::CellBuilder().store_long(0x530b5f2c, 32).store_long(1, 64).store_long(42, 64)
                        .store_zeroes(64).store_long(1000, 64).store_long(-60, 24).store_long(60, 24).finalize();
  vm::CellBuilder pos_cb, burn_cb;
  pos_cb.store_long(0x46ca335a, 32).store_long(1, 64); store_std_addr(pos_cb, user);
  auto pos_body = pos_cb.store_zeroes(64).store_long(1000, 64).store_long(-60, 24).store_long(60, 24)
                      .store_ref(fee_cell).finalize();
  burn_cb.store_long(0xd73ac09d, 32).store_long(1, 64); store_std_addr(burn_cb, user);
  auto burn_body = burn_cb.store_long(42, 64).store_zeroes(64).store_long(1000, 64).store_long(-60, 24)
                       .store_long(60, 24).store_zeroes(64).store_long(1000, 64)
                       .store_ref(fee_cell).store_ref(fee_cell).finalize();

  TieredLookupSource::InterfaceMap ifaces;
  schema::NFTItemDataV2 item{};
  item.address = pos_nft; item.owner_address = user; item.collection_address = pool;
  item.index = td::make_refint(42);
  ifaces[pos_nft].push_back(item);
  add_jw_iface(ifaces, router_jw0, router, master0);
  add_jw_iface(ifaces, router_jw1, router, master1);
  add_jw_iface(ifaces, user_jw0, user, master0);
  add_jw_iface(ifaces, user_jw1, user, master1);

  auto run_withdraw = [&](int paid_slot, bool omit_transfer = false, bool payout_aborted = false,
                          bool receiver_emits_pton = false) {
    const std::uint64_t amt0 = (paid_slot == 0 || omit_transfer) ? 4000 : 0;
    const std::uint64_t amt1 = (paid_slot == 1 || omit_transfer) ? 9000 : 0;
    vm::CellBuilder ci_cb, pay_cb;
    store_coins_u64(ci_cb, amt0); store_std_addr(ci_cb, router_jw0);
    store_coins_u64(ci_cb, amt1); store_std_addr(ci_cb, router_jw1);
    pay_cb.store_long(0xa1daa96d, 32).store_long(1, 64);
    store_std_addr(pay_cb, user); store_std_addr(pay_cb, user);
    pay_cb.store_long(201, 32).store_long(0, 64).store_long(1, 1).store_ref(ci_cb.finalize());
    SchemaTraceBuilder tb;
    auto p1 = tb.send(tb.root(user), pool, 0x530b5f2cu, start_body);
    auto p2 = tb.send(tb.send(p1, pos_nft, 0x46ca335au, pos_body), pool, 0xd73ac09du, burn_body);
    auto rtr = tb.send(p2, router, 0xa1daa96du, pay_cb.finalize());
    if (!omit_transfer) {
      const auto &rjw = paid_slot == 0 ? router_jw0 : router_jw1;
      const auto &ujw = paid_slot == 0 ? user_jw0 : user_jw1;
      const std::uint64_t amt = paid_slot == 0 ? amt0 : amt1;
      auto dst_tx = add_jetton_transfer(tb, rtr, router, rjw, ujw, user, amt, payout_aborted);
      if (receiver_emits_pton) {
        auto n = tb.send(dst_tx, user, 0x7362d09cu, jetton_msg_body(0x7362d09cu, amt, router));
        tb.send(n, addr_with(0x7B), 0x01f3835du, jetton_msg_body(0x01f3835du, 324026863, user));
      }
    }
    return tb.run("tonco-withdraw-one-side", ifaces);
  };

  auto check_tonco = [&](const SchemaClassifyResult &r, int slot, std::int64_t amt,
                         const block::StdAddress &master, bool extra_pton = false) {
    const Action *w = find_action(r, "dex_withdraw_liquidity");
    const Value *legs = w ? w->data.field("legs") : nullptr;
    return w && w->success && legs && legs->items && legs->items->size() == 2 &&
           val_long((*legs->items)[slot], "amount") == amt &&
           val_str((*legs->items)[slot], "asset") == addr_str(master) &&
           (!extra_pton || has_call_op(r, 0x01f3835d));
  };
  for (int paid_slot : {0, 1}) {
    auto r = run_withdraw(paid_slot);
    const Action *w = find_action(r, "dex_withdraw_liquidity");
    const Value *legs = w ? w->data.field("legs") : nullptr;
    const int unpaid_slot = 1 - paid_slot;
    const auto &paid_master = paid_slot == 0 ? master0 : master1;
    const auto &unpaid_master = unpaid_slot == 0 ? master0 : master1;
    const auto &paid_ujw = paid_slot == 0 ? user_jw0 : user_jw1;
    const auto &unpaid_rjw = unpaid_slot == 0 ? router_jw0 : router_jw1;
    check(paid_slot == 0 ? "tonco_withdraw/token0_only_unpaid_slot_symmetry"
                         : "tonco_withdraw/token1_only_unpaid_slot_symmetry",
          check_tonco(r, paid_slot, paid_slot == 0 ? 4000 : 9000, paid_master) &&
              check_tonco(r, unpaid_slot, 0, unpaid_master) &&
              val_str((*legs->items)[paid_slot], "dex_wallet") == addr_str(router) &&
              val_str((*legs->items)[paid_slot], "user_jetton_wallet") == addr_str(paid_ujw) &&
              val_str((*legs->items)[unpaid_slot], "dex_wallet") == addr_str(router) &&
              val_str((*legs->items)[unpaid_slot], "dex_jetton_wallet") == addr_str(unpaid_rjw) &&
              (*legs->items)[unpaid_slot].field("user_jetton_wallet") == nullptr);
  }
  check("tonco_withdraw/positive_without_transfer_rejected",
        !has_action(run_withdraw(0, true), "dex_withdraw_liquidity"));
  check("tonco_withdraw/aborted_payout_fails",
        action_success(run_withdraw(1, false, true), "dex_withdraw_liquidity") == std::optional<bool>(false));
  check("tonco_withdraw/receiver_pton_transfer_ignored",
        check_tonco(run_withdraw(1, false, false, true), 1, 9000, master1, true));
}

// A tgbtc_mint whose underlying jetton_mint aborted fails, and a mismatched log is rejected.
void test_tgbtc_mint_failed_jetton_mint() {
  const auto user = addr_with(0x81), teleport = addr_with(0x82), jmaster = addr_with(0x83);
  const auto rjwallet = addr_with(0x84), recipient = addr_with(0x85);
  vm::CellBuilder mint_cb;
  mint_cb.store_long(0x642b7d07, 32).store_long(1, 64); store_std_addr(mint_cb, recipient);
  store_coins_u64(mint_cb, 10000000);
  auto mint_body = mint_cb.finalize();
  auto jit_body = jetton_msg_body(0x178d4519u, 100000, jmaster, &teleport);
  TieredLookupSource::InterfaceMap ifaces;
  add_jw_iface(ifaces, rjwallet, recipient, jmaster);

  auto run_mint = [&](bool mint_aborted, std::uint64_t log_amt = 100000) {
    vm::CellBuilder log_cb;
    log_cb.store_long(0x77A80EF3, 32); store_coins_u64(log_cb, log_amt);
    store_std_addr(log_cb, recipient); log_cb.store_zeroes(256);
    SchemaTraceBuilder tb;
    auto head = tb.send(tb.root(user), teleport, 0x3F781D24u, op_qid_body(0x3F781D24u));
    auto tail = tb.send(head, teleport, 0xE42A879Bu, op_qid_body(0xE42A879Bu));
    tb.ext_out(tail, 0x77A80EF3u, log_cb.finalize());
    auto m = tb.send(tail, jmaster, 0x642b7d07u, mint_body, 50000000, mint_aborted);
    if (!mint_aborted) tb.send(m, rjwallet, 0x178d4519u, jit_body);
    return action_success(tb.run("tgbtc-mint", ifaces), "tgbtc_mint");
  };
  check("tgbtc_mint/aborted_jetton_mint_fails", run_mint(true) == std::optional<bool>(false));
  check("tgbtc_mint/mismatched_log_rejected", !run_mint(false, 99999999));
}

// Coffee MEV hold-funds, failed-swap, and staking claim failure propagation.
void test_coffee_mev_failed_calls_and_transfers() {
  const auto sender = addr_with(0x91), mev = addr_with(0x92), sender_jw = addr_with(0x93);
  const auto mev_jw = addr_with(0x94), jmaster = addr_with(0x95), recipient = addr_with(0x96);
  auto hold_payload = op_qid_body(0x6bc79e7eu);
  vm::CellBuilder fs_cb;
  fs_cb.store_long(0xee51ce51, 32).store_long(1, 64); store_std_addr(fs_cb, recipient);
  auto fs_payload = fs_cb.finalize();

  for (const auto &[name, op, body, aborted, bounce, type, want] :
       std::vector<std::tuple<const char *, std::uint32_t, td::Ref<vm::Cell>, bool, bool, const char *, bool>>{
           {"hold_ton_aborted_fails", 0x6bc79e7eu, hold_payload, true, true, "coffee_mev_protect_hold_funds", false},
           {"failed_swap_ton_bounceable_aborted_fails", 0xee51ce51u, fs_payload, true, true, "coffee_mev_protect_failed_swap", false},
           {"failed_swap_ton_non_bounceable_aborted_stays_ok", 0xee51ce51u, fs_payload, true, false, "coffee_mev_protect_failed_swap", true}}) {
    SchemaTraceBuilder tb;
    tb.send(tb.root(sender), mev, op, body, 50000000, aborted, bounce);
    check(std::string("coffee_mev/") + name, action_success(tb.run("coffee-mev-ton"), type) == std::optional<bool>(want));
  }

  TieredLookupSource::InterfaceMap ifaces;
  add_jw_iface(ifaces, sender_jw, sender, jmaster);
  add_jw_iface(ifaces, mev_jw, mev, jmaster);
  auto run_jetton = [&](const td::Ref<vm::Cell> &fwd, bool internal_aborted, bool notify_aborted) {
    SchemaTraceBuilder tb;
    auto dst = add_jetton_transfer(tb, tb.root(sender), sender, sender_jw, mev_jw, mev,
                                   5000, internal_aborted, 1000000, fwd);
    if (!internal_aborted) {
      tb.send(dst, mev, 0x7362d09cu, jetton_msg_body(0x7362d09cu, 5000, sender, nullptr, false, 0, fwd),
              50000000, notify_aborted, false);
    }
    return tb.run("coffee-mev-jetton", ifaces);
  };
  auto r_hold_ok = run_jetton(hold_payload, false, false);
  const Action *hold_act = find_action(r_hold_ok, "coffee_mev_protect_hold_funds");
  check("coffee_mev/hold_jetton_and_failed_swap_jetton",
        hold_act && hold_act->success && hold_act->destination_secondary.str == addr_str(mev_jw) &&
            action_success(run_jetton(hold_payload, false, true), "coffee_mev_protect_hold_funds") == std::optional<bool>(true) &&
            action_success(run_jetton(hold_payload, true, false), "coffee_mev_protect_hold_funds") == std::optional<bool>(false) &&
            action_success(run_jetton(fs_payload, false, false), "coffee_mev_protect_failed_swap") == std::optional<bool>(true) &&
            action_success(run_jetton(fs_payload, true, false), "coffee_mev_protect_failed_swap") == std::optional<bool>(false));

  vm::CellBuilder claim_cb;
  claim_cb.store_long(0xb30c7310, 32).store_long(1, 64);
  store_std_addr(claim_cb, sender_jw); store_std_addr(claim_cb, recipient); store_coins_u64(claim_cb, 5000);
  SchemaTraceBuilder tb;
  add_jetton_transfer(tb, tb.send(tb.root(sender), mev, 0xb30c7310u, claim_cb.finalize()),
                      mev, sender_jw, mev_jw, recipient, 5000, true);
  TieredLookupSource::InterfaceMap stake_ifaces;
  add_jw_iface(stake_ifaces, sender_jw, mev, jmaster);
  add_jw_iface(stake_ifaces, mev_jw, recipient, jmaster);
  auto stake_res = tb.run("coffee-staking-fail", stake_ifaces);
  const Action *cl = find_action(stake_res, "coffee_staking_claim_rewards");
  check("coffee_staking/aborted_claim_payout_fails_and_excludes_victim",
        cl && !cl->success && !action_has_account(*cl, addr_str(recipient)));
}

// Subscribe propagates bounceable Payment aborts while keeping non-bounceable
// aborts successful; unsubscribe propagates destruct aborts.
void test_subscribe_actual_payment_amount_and_failure() {
  const auto plugin = addr_with(0xA4), subscriber = addr_with(0xA5), beneficiary = addr_with(0xA6);
  vm::CellBuilder req_cb;
  req_cb.store_long(0x706c7567, 32).store_long(1, 64); store_coins_u64(req_cb, 10000000); req_cb.store_long(0, 1);
  auto req_body = req_cb.finalize();
  for (bool pay_bounce : {false, true}) {
    SchemaTraceBuilder tb;
    auto r1 = tb.send(tb.root(plugin), subscriber, 0x706c7567u, req_body, 6400000);
    auto r2 = tb.send(r1, plugin, 0xf06c7567u, op_qid_body(0xf06c7567u));
    tb.send(r2, beneficiary, 0x73756273u, op_qid_body(0x73756273u), 1234567, true, pay_bounce);
    check(pay_bounce ? "subscribe/aborted_bounceable_payment_fails"
                     : "subscribe/aborted_non_bounceable_payment_stays_ok",
          action_success(tb.run("sub-fail"), "subscribe") == std::optional<bool>(!pay_bounce));
  }
  {
    SchemaTraceBuilder tb;
    tb.send(tb.root(subscriber), plugin, 0x64737472u, op_qid_body(0x64737472u), 50000000, true);
    check("unsubscribe/aborted_destruct_fails",
          action_success(tb.run("unsub-destruct"), "unsubscribe") == std::optional<bool>(false));
  }
}

// Receiver-emitted PTonTransfer does not convert a STON.fi v2 jetton payout to TON,
// and pTON swap/provide inputs require an allowlisted pTON master.
void test_stonfi_v2_jetton_payout_ignores_receiver_pton_transfer() {
  const auto user = addr_with(0x11), user_in_jw = addr_with(0x12), router_in_jw = addr_with(0x13);
  const auto router = addr_with(0x14), pool = addr_with(0x15), router_out_jw = addr_with(0x16);
  const auto user_out_jw = addr_with(0x17), master_in = addr_with(0x18), master_out = addr_with(0x19);
  const auto decoy = addr_with(0x1A);
  const auto pton_v2 = parse_std_addr(
      "0:671963027F7F85659AB55B821671688601CDCF1EE674FC7FBBB1A776A18D34A3");

  vm::CellBuilder swap_ref_cb, dex_cb, swap_cb, pi_cb, pay_cb, prov_cb;
  store_coins_u64(swap_ref_cb, 100); store_std_addr(swap_ref_cb, user);
  store_coins_u64(swap_ref_cb, 0); swap_ref_cb.store_long(0, 1);
  dex_cb.store_long(0x6664de2a, 32); store_std_addr(dex_cb, router_out_jw);
  store_std_addr(dex_cb, user); store_std_addr(dex_cb, user);
  dex_cb.store_long(1900000000, 64).store_ref(swap_ref_cb.finalize());
  swap_cb.store_long(0x6664de2a, 32).store_long(1, 64); store_std_addr(swap_cb, user);
  store_coins_u64(swap_cb, 5000); store_coins_u64(swap_cb, 0); swap_cb.store_ref(dex_cb.finalize());
  auto swap_body = swap_cb.finalize();

  store_coins_u64(pi_cb, 0); store_coins_u64(pi_cb, 0); store_std_addr(pi_cb, router_in_jw);
  store_coins_u64(pi_cb, 250000); store_std_addr(pi_cb, router_out_jw);
  pay_cb.store_long(0x657b54f5, 32).store_long(1, 64);
  store_std_addr(pay_cb, user); store_std_addr(pay_cb, user); store_std_addr(pay_cb, user);
  pay_cb.store_long(0xc64370e5, 32).store_long(0, 1).store_ref(pi_cb.finalize());
  auto pay_body = pay_cb.finalize();
  auto pton_body = jetton_msg_body(0x01f3835du, 999999999, user);
  prov_cb.store_long(0x37c096df, 32).store_long(1, 64); store_std_addr(prov_cb, user);
  store_coins_u64(prov_cb, 7000); store_coins_u64(prov_cb, 0);
  auto prov_body = prov_cb.finalize();

  auto run_swap = [&](bool pton_in, const block::StdAddress &in_master, bool receiver_pton) {
    SchemaTraceBuilder tb;
    auto rjw = pton_in ? tb.send(tb.root(user), router_in_jw, 0x01f3835du, pton_body)
                       : add_jetton_transfer(tb, tb.root(user), user, user_in_jw, router_in_jw, router, 5000, false, 1000000);
    auto rtr = tb.send(rjw, router, 0x7362d09cu, jetton_msg_body(0x7362d09cu, 5000, user));
    auto ujw = add_jetton_transfer(tb, tb.send(tb.send(rtr, pool, 0x6664de2au, swap_body), router, 0x657b54f5u, pay_body),
                                   router, router_out_jw, user_out_jw, user, 250000, false, 1000000);
    if (receiver_pton) tb.send(tb.send(ujw, user, 0x7362d09cu, jetton_msg_body(0x7362d09cu, 250000, router)),
                               decoy, 0x01f3835du, pton_body);
    TieredLookupSource::InterfaceMap ifaces;
    add_jw_iface(ifaces, router_in_jw, router, in_master);
    add_jw_iface(ifaces, router_out_jw, router, master_out);
    add_jw_iface(ifaces, user_out_jw, user, master_out);
    return tb.run("sf2-swap", ifaces);
  };
  {
    auto res = run_swap(false, master_in, true);
    const Action *sw = find_action(res, "jetton_swap");
    const Value *out = sw ? sw->data.field("dex_outgoing_transfer") : nullptr;
    check("stonfi_v2/jetton_payout_ignores_receiver_pton",
          sw && sw->asset2.str == addr_str(master_out) && out && val_long(*out, "amount") == 250000 &&
              has_call_op(res, 0x01f3835d));
  }
  check("stonfi_v2/pton_swap_input_allowlist",
        !has_action(run_swap(true, master_in, false), "jetton_swap") &&
            has_action(run_swap(true, pton_v2, false), "jetton_swap"));

  auto run_provide = [&](const block::StdAddress &in_master) {
    SchemaTraceBuilder tb;
    auto rtr = tb.send(tb.send(tb.root(user), router_in_jw, 0x01f3835du, pton_body),
                       router, 0x7362d09cu, jetton_msg_body(0x7362d09cu, 7000, user));
    tb.send(tb.send(rtr, pool, 0x37c096dfu, prov_body), decoy, 0x50c6a654u, op_qid_body(0x50c6a654u));
    TieredLookupSource::InterfaceMap ifaces;
    add_jw_iface(ifaces, router_in_jw, router, in_master);
    return has_action(tb.run("sf2-provide", ifaces), "dex_deposit_liquidity");
  };
  check("stonfi_v2/pton_provide_input_allowlist", !run_provide(master_in) && run_provide(pton_v2));
}

// Coffee DEX swaps propagate jetton payout failures, reject foreign-recipient
// notifications, preserve swaps when an observer notification precedes payout,
// and read native deposit excess from CoffeePayoutInternal.
void test_coffee_dex_failed_jetton_payout() {
  const auto user = addr_with(0x21), native_vault = addr_with(0x22), pool = addr_with(0x23);
  const auto out_vault = addr_with(0x24), vault_jw = addr_with(0x25), user_jw = addr_with(0x26);
  const auto master_out = addr_with(0x27);
  vm::CellBuilder in_cb, ev_cb, po_cb;
  in_cb.store_long(0xc0ffee00, 32).store_long(1, 64); store_coins_u64(in_cb, 1000000);
  ev_cb.store_long(0xc0ffee30, 32).store_long(1, 64).store_long(0b00, 2);
  store_coins_u64(ev_cb, 1000000); store_coins_u64(ev_cb, 5000);
  po_cb.store_long(0xc0ffee21, 32).store_long(1, 64); store_std_addr(po_cb, user); store_coins_u64(po_cb, 5000);
  auto in_body = in_cb.finalize(), ev_body = ev_cb.finalize(), po_body = po_cb.finalize();

  auto build_swap_to_vault = [&](SchemaTraceBuilder &tb) {
    auto p = tb.send(tb.send(tb.root(user), native_vault, 0xc0ffee00u, in_body),
                     pool, 0xc0ffee20u, op_qid_body(0xc0ffee20u));
    tb.ext_out(p, 0xc0ffee30u, ev_body);
    return tb.send(p, out_vault, 0xc0ffee21u, po_body);
  };
  TieredLookupSource::InterfaceMap jw_ifaces;
  add_jw_iface(jw_ifaces, vault_jw, out_vault, master_out);
  add_jw_iface(jw_ifaces, user_jw, user, master_out);

  auto run_swap = [&](bool jetton_out, bool out_aborted, bool observer_first = false) {
    SchemaTraceBuilder tb;
    auto ov = build_swap_to_vault(tb);
    if (observer_first) tb.send(ov, addr_with(0x2A), 0xc0ffee36u, op_qid_body(0xc0ffee36u), 50000000, false, false);
    if (jetton_out) add_jetton_transfer(tb, ov, out_vault, vault_jw, user_jw, user, 5000, out_aborted);
    else tb.send(ov, user, 0xc0ffee32u, op_qid_body(0xc0ffee32u), 50000000, out_aborted, false);
    return tb.run("coffee-swap", jw_ifaces);
  };
  check("coffee_dex/swap_jetton_payout_aborted_fails",
        action_success(run_swap(true, true), "jetton_swap") == std::optional<bool>(false));
  check("coffee_dex/swap_non_bounceable_ton_payout_abort_stays_ok",
        action_success(run_swap(false, true), "jetton_swap") == std::optional<bool>(true));
  {
    SchemaTraceBuilder tb;
    tb.send(build_swap_to_vault(tb), addr_with(0x28), 0xc0ffee36u, op_qid_body(0xc0ffee36u), 50000000, false, false);
    check("coffee_dex/swap_foreign_notif_rejected", !has_action(tb.run("coffee-foreign-notif"), "jetton_swap"));
  }
  for (bool jetton_out : {false, true}) {
    auto r = run_swap(jetton_out, false, true);
    const Action *sw = find_action(r, "jetton_swap");
    const Value *out = sw ? sw->data.field("dex_outgoing_transfer") : nullptr;
    check(jetton_out ? "coffee_dex/swap_notif_before_jetton_payout_preserves_swap"
                     : "coffee_dex/swap_notif_before_ton_payout_preserves_swap",
          sw && sw->success && out && val_long(*out, "amount") == 5000);
  }

  // Native TON deposit excess uses CoffeePayoutInternal amount (1234) instead of msg.value.
  {
    vm::CellBuilder dep_p, pool_p, req_cb, succ_cb, ex_po;
    store_std_addr(dep_p, user); dep_p.store_long(0, 1);
    pool_p.store_long(0b00, 2).store_long(0b01, 2).store_long(0, 8)
        .store_bytes(master_out.addr.as_slice()).store_long(0, 4);
    req_cb.store_long(0xc0ffee27, 32).store_long(1, 64); store_coins_u64(req_cb, 1000000);
    req_cb.store_ref(dep_p.finalize()).store_ref(pool_p.finalize());
    store_std_addr(req_cb, user); req_cb.store_ref(vm::CellBuilder().finalize());
    succ_cb.store_long(0xc0ffee33, 32).store_long(1, 64);
    for (std::uint64_t v : {998766ULL, 0ULL, 777ULL, 1000ULL, 1777ULL, 10000ULL, 10000ULL}) store_coins_u64(succ_cb, v);
    ex_po.store_long(0xc0ffee21, 32).store_long(1, 64); store_std_addr(ex_po, user); store_coins_u64(ex_po, 1234);
    SchemaTraceBuilder tb;
    auto p1 = tb.send(tb.send(tb.root(user), native_vault, 0xc0ffee04u, op_qid_body(0xc0ffee04u)),
                      pool, 0xc0ffee27u, req_cb.finalize());
    auto p2 = tb.send(tb.send(p1, addr_with(0x29), 0xc0ffee22u, op_qid_body(0xc0ffee22u)),
                      pool, 0xc0ffee29u, op_qid_body(0xc0ffee29u));
    tb.send(p2, user_jw, 0x178d4519u, op_qid_body(0x178d4519u));
    tb.ext_out(p2, 0xc0ffee33u, succ_cb.finalize());
    tb.send(tb.send(p2, native_vault, 0xc0ffee21u, ex_po.finalize()),
            user, 0xc0ffee32u, op_qid_body(0xc0ffee32u), 50000000, false, false);
    auto dep_res = tb.run("coffee-dep-ton-excess");
    const Action *dep = find_action(dep_res, "dex_deposit_liquidity");
    const Value *ex = dep ? dep->data.field("vault_excesses") : nullptr;
    check("coffee_dex/deposit_native_excess_uses_payout_amount",
          dep && ex && ex->items && ex->items->size() == 1 && val_long((*ex->items)[0], "amount") == 1234);
  }
}

// GetGems v4r1/v3r3 auction/sale ops, dual-payout selection, and jetton guards.
void test_getgems_v4r1_auction_and_sale_ops() {
  const std::string kSale = "0:" + std::string(64, '5');
  const std::string kDeployer = "0:" + std::string(64, '6');
  const std::string kSaleV3r3 = "JCIfpXHlQuBVx3vt/b9SfHr0YM/cfzRMRQeHtM+h600=";
  const std::string kSaleV4r1 = "a5WmQYucnSNZBF0edVm41UmuDlBvJMqrWPowyPsf64Y=";

  auto add_sale = [&](TraceContext &ctx, const std::string &hash, std::int64_t price = 1000000000) {
    ctx.trace.interfaces[kSale] = Value::make_dict(
        {{"NftSale", Value::make_dict({{"address", Value::make_str(kSale)}, {"marketplace_address", Value::make_str(kMarketplace)},
                                       {"nft_address", Value::make_str(kNft)}, {"nft_owner_address", Value::make_str(kOwner)},
                                       {"full_price", Value::make_int64(price)}, {"code_hash", Value::make_str(hash)}})}});
    add_nft_item(ctx, kNft);
  };
  auto add_auction = [&](TraceContext &ctx, const std::string &hash, std::int64_t last_bid,
                         std::optional<std::string> lm = std::nullopt,
                         std::optional<std::string> jw = std::nullopt, std::optional<std::string> jm = std::nullopt) {
    add_nft_auction(ctx, hash, kOwner, last_bid, std::move(lm), std::move(jw), std::move(jm));
  };
  auto count_top_row = [](const ClassifyResult &res, const char *btype,
                          const std::string &msg_hash = "", std::optional<std::uint32_t> op = {}) {
    std::size_t n = 0;
    for (const ActionRow &row : res.action_rows) {
      const Block *b = row.block;
      if (!row.parent_action_id.empty() || !b || b->btype != btype) continue;
      if (!msg_hash.empty() && (b->event_nodes.empty() || !b->event_nodes.front()->msg ||
                                b->event_nodes.front()->msg->msg_hash != msg_hash)) continue;
      if (op && (!b->opcode || *b->opcode != *op)) continue;
      n++;
    }
    return n;
  };
  auto build_finish = [&](TraceContext &ctx, const std::string &p) {
    Transaction *fin = add_transaction(ctx, p + "-c", 11, kAuction, kOwner, kAuction,
                                       0xF373ACE5u, 100000000, false, op_qid_body(0xF373ACE5u, 7));
    link_child(add_root(ctx, p + "-r", kOwner), fin);
    link_child(fin, add_transaction(ctx, p + "-n", 12, kNft, kAuction, kNft,
                                    0x5fcc3d14u, 50000000, false, nft_transfer_body(kBidder)));
    link_child(fin, add_transaction(ctx, p + "-p", 13, kOwner, kAuction, kOwner, std::nullopt, 4750000000LL));
  };
  auto build_listing = [&](TraceContext &ctx, const std::string &p, const std::string &target,
                           td::Ref<vm::Cell> state_data) {
    Transaction *n1 = add_transaction(ctx, p + "-n1", 11, kNft, kOwner, kNft, 0x5fcc3d14u, 100000000, false, nft_transfer_body(kDeployer));
    Transaction *own = add_transaction(ctx, p + "-o", 12, kDeployer, kNft, kDeployer, 0x05138d91u, 80000000);
    Transaction *dep = add_transaction(ctx, p + "-d", 13, target, kDeployer, target, std::nullopt, 50000000);
    dep->orig_status = "uninit";
    dep->messages.front()->init_state = MsgContent{
        p + "-init", boc_base64(vm::CellBuilder().store_long(0, 3).store_long(1, 1)
                                    .store_ref(std::move(state_data)).store_long(0, 1).finalize())};
    link_child(add_root(ctx, p + "-r", kOwner), n1); link_child(n1, own); link_child(own, dep);
    link_child(own, add_transaction(ctx, p + "-n2", 14, kNft, kDeployer, kNft, 0x5fcc3d14u, 50000000, false, nft_transfer_body(target)));
  };

  // (a) v4r1 finish -> purchase + finish_auction; mismatched last_member rejected.
  for (bool mismatch : {false, true}) {
    TraceContext ctx;
    add_auction(ctx, kV4r1, 5000000000LL,
                mismatch ? std::optional<std::string>("0:" + std::string(64, '9')) : std::nullopt);
    build_finish(ctx, mismatch ? "v4fm" : "v4f");
    finish_trace(ctx, mismatch ? "v4-fin-mismatch" : "v4-fin-ok");
    auto res = classify_production(ctx);
    Block *nt = produced_by(res, "nft_transfer");
    const Value *ip = nt ? nt->data.field("is_purchase") : nullptr;
    check(mismatch ? "getgems/auction_mismatched_last_member_not_purchase" : "getgems/v4r1_finish_and_purchase",
          mismatch ? (!produced_by(res, "getgems_nft_purchase") && ip && ip->t == VType::Bool && !ip->boolean)
                   : (produced_by(res, "getgems_nft_purchase") && produced_by(res, "nft_finish_auction")));
  }

  // (b) v4r1 cancel / bidless finish, and v3r3 numeric cancel (rejected on v4r1).
  for (const auto &[name, hash, op, want] :
       std::vector<std::tuple<const char *, std::string, std::uint32_t, std::string>>{
           {"v4r1_cancel", kV4r1, 0xB820E9C2u, "nft_cancel_auction"},
           {"v4r1_bidless_finish", kV4r1, 0xF373ACE5u, "nft_finish_auction"},
           {"v3r3_numeric_cancel", kV3r3, 1u, "nft_cancel_auction"},
           {"v3_op_rejected_on_v4", kV4r1, 1u, ""}}) {
    TraceContext ctx;
    add_auction(ctx, hash, 0);
    Transaction *cmd = add_transaction(ctx, "ac-c", 11, kAuction, kOwner, kAuction, op, 100000000, false, op_qid_body(op, 7));
    link_child(add_root(ctx, "ac-r", kOwner), cmd);
    link_child(cmd, add_transaction(ctx, "ac-n", 12, kNft, kAuction, kNft, 0x5fcc3d14u, 50000000, false, nft_transfer_body(kOwner)));
    finish_trace(ctx, name);
    Block *act = produced_by(classify_production(ctx), "nft_cancel_auction");
    check(std::string("getgems/") + name, want.empty() ? !act : (act && act->btype == want));
  }

  // (c) Dual seller payouts in reversed out_msgs order pick higher created_lt profit and keep royalty separate.
  for (bool direct : {false, true}) {
    TraceContext ctx;
    add_auction(ctx, direct ? kV4r1 : kV3r3, direct ? 10000000000LL : 5000000000LL);
    const std::string &caller = direct ? kBidder : kOwner;
    Transaction *cmd = add_transaction(ctx, "dp-c", 11, kAuction, caller, kAuction,
                                       direct ? std::optional<std::uint32_t>{} : std::optional<std::uint32_t>{2u},
                                       direct ? 10000000000LL : 100000000LL, false,
                                       direct ? td::Ref<vm::Cell>{} : op_qid_body(2u, 7));
    const std::int64_t profit = direct ? 9300000000LL : 4750000000LL;
    Transaction *roy = add_transaction(ctx, "dp-roy", 12, kOwner, kAuction, kOwner, std::nullopt, 250000000LL);
    Transaction *pay = add_transaction(ctx, "dp-pay", 13, kOwner, kAuction, kOwner, std::nullopt, profit);
    link_child(add_root(ctx, "dp-r", caller), cmd); link_child(cmd, pay); link_child(cmd, roy);
    link_child(cmd, add_transaction(ctx, "dp-nft", 14, kNft, kAuction, kNft, 0x5fcc3d14u, 50000000, false, nft_transfer_body(kBidder)));
    finish_trace(ctx, direct ? "direct-dual" : "v3r3-dual");
    auto res = classify_production(ctx);
    Block *purch = produced_by(res, "getgems_nft_purchase");
    check(direct ? "getgems/direct_auction_picks_profit_over_royalty"
                 : "getgems/v3r3_finish_picks_profit_over_royalty",
          purch && field_num(purch, "payout_amount", profit) &&
              (direct || produced_by(res, "nft_finish_auction")) &&
              count_top_row(res, "ton_transfer", "dp-roy-message") == 1);
  }

  // (d) v4r1 sale price update (0xfd135f7b): empty dict, zero price+dict, wrong version, truncated.
  for (const auto &[name, hash, price, has_dict, trunc, want_ok] :
       std::vector<std::tuple<const char *, std::string, std::uint64_t, bool, bool, bool>>{
           {"v4r1_sale_update_empty_dict", kSaleV4r1, 2500000000ULL, false, false, true},
           {"v4r1_sale_update_zero_price_with_dict", kSaleV4r1, 0ULL, true, false, true},
           {"v4r1_sale_update_rejected_on_v3r3", kSaleV3r3, 1000ULL, false, false, false},
           {"v4r1_sale_update_truncated_rejected", kSaleV4r1, 1000ULL, false, true, false}}) {
    vm::CellBuilder cb;
    cb.store_long(0xFD135F7Bu, 32);
    if (!trunc) {
      cb.store_long(1, 64); store_coins_u64(cb, price); cb.store_long(has_dict ? 1 : 0, 1);
      if (has_dict) {
        vm::CellBuilder e; store_coins_u64(e, 500); store_std_addr(e, addr_with(0x55)); cb.store_ref(e.finalize());
      }
    }
    TraceContext ctx;
    add_sale(ctx, hash);
    link_child(add_root(ctx, "su-r", kOwner),
               add_transaction(ctx, "su-u", 11, kSale, kOwner, kSale, 0xFD135F7Bu, 50000000, false, cb.finalize()));
    finish_trace(ctx, name);
    Block *act = produced_by(classify_production(ctx), "nft_update_sale");
    const Value *mp = act ? act->data.field("new_marketplace_fee") : nullptr;
    const Value *ry = act ? act->data.field("new_royalty_amount") : nullptr;
    check(std::string("getgems/") + name,
          want_ok ? (act && field_num(act, "new_full_price", static_cast<std::int64_t>(price)) &&
                     mp && mp->is_null() && ry && ry->is_null())
                  : !act);
  }

  // (e) Sale text cancel ("cancel" exact -> owner) vs case/space/recipient negatives.
  for (const auto &[name, text, recipient, want] :
       std::vector<std::tuple<const char *, std::string, std::string, bool>>{
           {"sale_text_cancel_matches", "cancel", kOwner, true},
           {"sale_text_cancel_case_sensitive", "Cancel", kOwner, false},
           {"sale_text_cancel_trailing_space_rejected", "cancel ", kOwner, false},
           {"sale_text_cancel_wrong_recipient_rejected", "cancel", kBidder, false}}) {
    TraceContext ctx;
    add_sale(ctx, kSaleV4r1);
    Transaction *cmd = add_transaction(ctx, "sc-c", 11, kSale, kOwner, kSale, 0u, 50000000, false, comment_body(text));
    link_child(add_root(ctx, "sc-r", kOwner), cmd);
    link_child(cmd, add_transaction(ctx, "sc-n", 12, kNft, kSale, kNft, 0x5fcc3d14u, 30000000, false, nft_transfer_body(recipient)));
    finish_trace(ctx, name);
    check(std::string("getgems/") + name, (produced_by(classify_production(ctx), "nft_cancel_sale") != nullptr) == want);
  }

  // (f) Fixprice sale op 2 buy: absorbs call on success, rejects mismatch/abort/bounce/failed_nft/op555.
  for (const auto &[name, op, recipient, buy_aborted, buy_bounced, nft_aborted, want_purch] :
       std::vector<std::tuple<const char *, std::uint32_t, std::string, bool, bool, bool, bool>>{
           {"fixprice_op2_buy_produces_purchase", 2u, kBidder, false, false, false, true},
           {"fixprice_op2_sender_mismatch_not_purchase", 2u, kMarketplace, false, false, false, false},
           {"fixprice_op2_aborted_not_purchase", 2u, kBidder, true, false, false, false},
           {"fixprice_op2_bounced_not_purchase", 2u, kBidder, false, true, false, false},
           {"fixprice_op2_failed_nft_not_purchase", 2u, kBidder, false, false, true, false},
           {"fixprice_op555_not_purchase", 555u, kBidder, false, false, false, false}}) {
    TraceContext ctx;
    add_sale(ctx, kSaleV4r1);
    Transaction *buy = add_transaction(ctx, "b2-c", 11, kSale, kBidder, kSale, op, 1100000000LL, buy_aborted, op_qid_body(op, 7));
    if (buy_bounced) buy->messages.front()->bounced = true;
    link_child(add_root(ctx, "b2-r", kBidder), buy);
    link_child(buy, add_transaction(ctx, "b2-p", 12, kOwner, kSale, kOwner, std::nullopt, 950000000LL));
    link_child(buy, add_transaction(ctx, "b2-n", 14, kNft, kSale, kNft, 0x5fcc3d14u, 50000000, nft_aborted, nft_transfer_body(recipient)));
    finish_trace(ctx, name);
    auto res = classify_production(ctx);
    Block *purch = produced_by(res, "getgems_nft_purchase");
    Block *nt = produced_by(res, "nft_transfer");
    const Value *ip = nt ? nt->data.field("is_purchase") : nullptr;
    const Value *pr = nt ? nt->data.field("price") : nullptr;
    check(std::string("getgems/") + name,
          want_purch ? (purch && field_num(purch, "payout_amount", 950000000LL) &&
                        field_num(purch, "price", 1000000000LL) && count_top_row(res, "call_contract", "", 2u) == 0)
                     : (!purch && (!nft_aborted || (ip && !ip->boolean && (!pr || pr->is_null()) &&
                                                    count_top_row(res, "call_contract", "", 2u) == 1))));
  }

  // (g) Jetton auction rejected; TON v4r1 max_bid=0 & jetton-only sale handled.
  auto v4_auction_data = [&](std::uint64_t min_bid, std::uint64_t max_bid) {
    vm::CellBuilder fees, constant, cb;
    store_std_addr(fees, parse_std_addr(kMarketplace)); store_std_addr(fees, parse_std_addr(kOwner));
    fees.store_long(5, 32).store_long(100, 32).store_long(0, 32).store_long(100, 32);
    store_std_addr(constant, parse_std_addr(kMarketplace));
    store_coins_u64(constant, min_bid); store_coins_u64(constant, max_bid);
    cb.store_long(0, 4); store_coins_u64(cb, 0); cb.store_long(0, 32).store_long(1800000000, 32);
    store_std_addr(cb, parse_std_addr(kOwner));
    return cb.store_long(0, 64).store_ref(fees.finalize()).store_ref(constant.finalize()).finalize();
  };
  const std::string kJw = "0:" + std::string(64, '7'), kJm = "0:" + std::string(64, '8');
  for (int mode = 0; mode < 2; mode++) {
    TraceContext ctx;
    add_nft_item(ctx, kAuction, true, false, kFragmentCollection);
    auto colliding = std::move(*ctx.trace.interfaces[kAuction].fields);
    add_auction(ctx, kV4r1, 50000000, std::nullopt, mode == 0 ? std::optional<std::string>(kJw) : std::nullopt,
                mode == 1 ? std::optional<std::string>(kJm) : std::nullopt);
    for (auto &kv : colliding) ctx.trace.interfaces[kAuction].fields->push_back(std::move(kv));
    link_child(add_root(ctx, "jb-r", kBidder),
               add_transaction(ctx, "jb-t", 11, kAuction, kBidder, kAuction, std::nullopt, 1000000000LL));
    finish_trace(ctx, mode == 0 ? "jbid-jw" : "jbid-jm");
    auto res = classify_production(ctx);
    check(mode == 0 ? "getgems/jetton_auction_wallet_only_no_bid" : "getgems/jetton_auction_master_only_no_bid",
          !produced_by(res, "getgems_auction_bid") && !produced_by(res, "auction_bid"));
  }
  for (bool is_jetton : {true, false}) {
    TraceContext ctx;
    add_auction(ctx, kV4r1, 0, std::nullopt, is_jetton ? std::optional<std::string>(kJw) : std::nullopt);
    build_listing(ctx, is_jetton ? "jl" : "tl", kAuction, v4_auction_data(1000000000ULL, 0));
    finish_trace(ctx, is_jetton ? "jetton-list" : "ton-list");
    auto res = classify_production(ctx);
    Block *act = produced_by(res, "nft_put_on_sale");
    check(is_jetton ? "getgems/jetton_auction_no_put_on_auction"
                    : "getgems/ton_auction_v4_put_on_auction_with_zero_max_bid",
          is_jetton ? (produced_count(res, "nft_transfer") == 2 && !act)
                    : (act && act->btype == "nft_put_on_auction" &&
                       field_num(act, "min_bid", 1000000000LL) && field_num(act, "max_bid", 0)));
  }
  {
    TraceContext c1, c2, c3;
    add_auction(c1, kV4r1, 50000000, std::nullopt, std::nullopt, kJm);
    build_finish(c1, "jfin"); finish_trace(c1, "jetton-finish");
    auto r1 = classify_production(c1);
    Block *nt1 = produced_by(r1, "nft_transfer");
    check("getgems/jetton_auction_no_purchase_or_finish",
          !produced_by(r1, "getgems_nft_purchase") && !produced_by(r1, "nft_finish_auction") &&
              !produced_by(r1, "nft_cancel_auction") && nt1 && nt1->data.field("is_purchase") &&
              !nt1->data.field("is_purchase")->boolean);

    vm::CellBuilder fees, cb;
    store_std_addr(fees, parse_std_addr(kMarketplace)); store_std_addr(fees, parse_std_addr(kOwner));
    fees.store_long(5000, 17).store_long(5000, 17);
    cb.store_long(0, 1); store_std_addr(cb, parse_std_addr(kMarketplace));
    store_std_addr(cb, parse_std_addr(kOwner)); store_coins_u64(cb, 0);
    add_sale(c2, kSaleV4r1, 0);
    build_listing(c2, "jsale", kSale, cb.store_long(0, 32).store_long(0, 64).store_ref(fees.finalize()).finalize());
    finish_trace(c2, "jetton-only-sale-list");
    Block *act = produced_by(classify_production(c2), "nft_put_on_sale");
    check("getgems/v4r1_jetton_only_sale_full_price_null",
          act && act->btype == "nft_put_on_sale" && act->data.field("full_price") &&
              act->data.field("full_price")->is_null());

    add_sale(c3, kSaleV4r1, 0);
    Transaction *buy = add_transaction(c3, "js-b", 11, kSale, kBidder, kSale, std::nullopt, 100000000);
    link_child(add_root(c3, "js-r", kBidder), buy);
    link_child(buy, add_transaction(c3, "js-n", 12, kNft, kSale, kNft, 0x5fcc3d14u, 50000000, false, nft_transfer_body(kBidder)));
    finish_trace(c3, "jetton-only-sale-transfer");
    Block *nt3 = produced_by(classify_production(c3), "nft_transfer");
    const Value *ip3 = nt3 ? nt3->data.field("is_purchase") : nullptr;
    const Value *pr3 = nt3 ? nt3->data.field("price") : nullptr;
    check("getgems/v4r1_jetton_only_sale_transfer_price_null",
          nt3 && ip3 && ip3->t == VType::Bool && ip3->boolean && (!pr3 || pr3->is_null()));
  }
}

// Self-triggered nominator op 0x2 with payout < in_val and gas refund last keeps the stake payout only.
void test_nominator_op2_self_triggered_refund() {
  const auto pool = addr_with(0xC1, -1), nom = addr_with(0xC3, 0);
  auto op2_body = vm::CellBuilder().store_long(2, 32).store_long(0, 64).store_long(10, 8).finalize();
  SchemaTraceBuilder tb;
  auto p = tb.send(tb.root(nom), pool, 2u, op2_body, 10000000000LL);
  tb.send(p, nom, std::nullopt, {}, 5000000000LL);
  tb.send(p, nom, std::nullopt, {}, 9800000000LL);
  TieredLookupSource::InterfaceMap ifaces;
  schema::NominatorPoolData np{}; np.address = pool;
  ifaces[pool].push_back(np);
  auto r = tb.run("nominator-op2-self", ifaces);
  std::size_t n = 0;
  std::int64_t amt = 0;
  for (const Action &a : r.rows) {
    if (a.type == "stake_withdrawal" && a.amount.num.not_null()) { n++; amt = a.amount.num->to_long(); }
  }
  check("nominator_op2/self_triggered_keeps_stake_drops_refund", n == 1 && amt == 5000000000LL);
}

// A JVault claim fails when any reward jetton_transfer aborts or a second reward
// JettonTransfer aborts before emitting JettonInternalTransfer.
void test_jvault_claim_failed_transfer_fails() {
  const auto user = addr_with(0xE1), stake_w = addr_with(0xE2), pool = addr_with(0xE3);
  const auto pool_jw = addr_with(0xE4), user_jw = addr_with(0xE5), master = addr_with(0xE6);
  const auto pool_jw2 = addr_with(0xE7), user_jw2 = addr_with(0xE8);
  auto claim_body = vm::CellBuilder().store_long(0x78D9F109, 32).store_long(1, 64).store_long(0, 1).finalize();
  TieredLookupSource::InterfaceMap ifaces;
  add_jw_iface(ifaces, pool_jw, pool, master);
  add_jw_iface(ifaces, user_jw, user, master);

  {
    SchemaTraceBuilder tb;
    auto p = tb.send(tb.send(tb.root(user), stake_w, 0x78D9F109u, claim_body),
                     pool, 0x44BC1FE3u, op_qid_body(0x44BC1FE3u));
    add_jetton_transfer(tb, p, pool, pool_jw, user_jw, user, 5000, true);
    tb.send(p, stake_w, 0xAE9307CEu, op_qid_body(0xAE9307CEu));
    check("jvault_claim/failed_transfer_fails",
          action_success(tb.run("jvault-claim-fail", ifaces), "jvault_claim") == std::optional<bool>(false));
  }
  {
    SchemaTraceBuilder tb;
    auto p = tb.send(tb.send(tb.root(user), stake_w, 0x78D9F109u, claim_body),
                     pool, 0x44BC1FE3u, op_qid_body(0x44BC1FE3u));
    add_jetton_transfer(tb, p, pool, pool_jw, user_jw, user, 5000, false);
    tb.send(p, pool_jw2, 0x0f8a7ea5u, jetton_msg_body(0x0f8a7ea5u, 3000, user, &pool, true), 50000000, true);
    tb.send(p, stake_w, 0xAE9307CEu, op_qid_body(0xAE9307CEu));
    check("jvault_claim/partial_payout_aborted_raw_jetton_transfer_fails",
          action_success(tb.run("jvault-claim-partial-fail", ifaces), "jvault_claim") == std::optional<bool>(false));
  }
  {
    SchemaTraceBuilder tb;
    auto p = tb.send(tb.send(tb.root(user), stake_w, 0x78D9F109u, claim_body),
                     pool, 0x44BC1FE3u, op_qid_body(0x44BC1FE3u));
    add_jetton_transfer(tb, p, pool, pool_jw, user_jw, user, 5000, false);
    add_jetton_transfer(tb, p, pool, pool_jw2, user_jw2, user, 3000, false);
    tb.send(p, stake_w, 0xAE9307CEu, op_qid_body(0xAE9307CEu));
    check("jvault_claim/unindexed_raw_jetton_transfer_rejected",
          !has_action(tb.run("jvault-claim-unindexed", ifaces), "jvault_claim"));
  }
}

// Unreadable LayerZero execute/callback bodies must not pass via null == null.
void test_layerzero_null_body_rejected() {
  const auto a1 = addr_with(0x41), a2 = addr_with(0x42), a3 = addr_with(0x43);
  const auto a4 = addr_with(0x44), a5 = addr_with(0x45);
  auto op_only = [](std::uint32_t op) { return vm::CellBuilder().store_long(op, 32).finalize(); };
  {
    SchemaTraceBuilder tb;
    auto t0 = tb.root(a1, 0xdd4ea3b4u, std::nullopt, op_only(0xdd4ea3b4u));
    auto t4 = tb.send(tb.send(tb.send(tb.send(t0, a2, 0x536feb09u, op_only(0x536feb09u)),
                                      a3, 0x4002b790u, op_only(0x4002b790u)),
                              a4, 0x5de68393u, op_only(0x5de68393u)),
                      a2, 0x421c1a25u, op_only(0x421c1a25u));
    tb.send(t4, a5, 0xe33b9873u, op_only(0xe33b9873u));
    tb.send(t4, a5, 0xa2b5fbaeu, op_only(0xa2b5fbaeu));
    check("layerzero/send_unreadable_callback_body_rejected",
          !has_action(tb.run("lz-send-null-body"), "layerzero_send"));
  }
  {
    SchemaTraceBuilder tb;
    auto t0 = tb.root(a1, 0x22f3ac09u, addr_str(a5), op_only(0x22f3ac09u));
    auto t3 = tb.send(tb.send(tb.send(t0, a2, 0x97df404cu, op_only(0x97df404cu)),
                              a1, 0xb7680bc6u, op_only(0xb7680bc6u)),
                      a3, 0x0c7b8418u, op_only(0x0c7b8418u));
    tb.send(t3, a1, 0xcaae25a1u, op_only(0xcaae25a1u));
    check("layerzero/receive_unreadable_execute_body_rejected",
          !has_action(tb.run("lz-recv-null-body"), "layerzero_receive"));
  }
}

// Invalid UTF-8 in a DNSText record leaves record_value null without dropping change_dns.
void test_dns_text_invalid_utf8_preserves_change_dns() {
  const auto owner = addr_with(0x51), item = addr_with(0x52), coll = addr_with(0x53);
  auto rec = vm::CellBuilder().store_long(0x1eda, 16).store_long(1, 8).store_long(2, 8)
                 .store_bytes(td::Slice("\xFF\xFE", 2)).finalize();
  auto body = vm::CellBuilder().store_long(0x4eb1f0f9u, 32).store_long(42, 64)
                  .store_zeroes(256).store_ref(rec).finalize();
  SchemaTraceBuilder tb;
  tb.send(tb.root(owner), item, 0x4eb1f0f9u, body);
  TieredLookupSource::InterfaceMap ifaces;
  schema::NFTItemDataV2 ni{};
  ni.address = item; ni.init = true; ni.index = td::make_refint(1);
  ni.collection_address = coll; ni.owner_address = owner;
  ifaces[item].push_back(ni);
  auto res = tb.run("dns-text-invalid-utf8", ifaces);
  const Action *act = find_action(res, "change_dns");
  const Value *rec_v = act ? act->data.field("record_value") : nullptr;
  check("dns/invalid_utf8_text_keeps_change_dns_null_value",
        act && act->success && val_str(act->data, "value_schema") == "DNSText" && (!rec_v || rec_v->is_null()));
}

// Vesting sends report actual outgoing value (mode 128) and skip the trailing response reply structurally.
void test_vesting_send_message_actual_value_and_response_filter() {
  const auto sender = addr_with(0x61), vesting = addr_with(0x62), target = addr_with(0x63);
  const std::string kVestingHash = "tItTGr7DtxRjgpH3137W3J9qJynvyiBHcTc3TUrotZA=";
  TieredLookupSource::InterfaceMap ifaces;
  auto lookup_vesting = [&](const std::string &kind, const std::vector<Value> &args) {
    return (kind == "code_hash" && !args.empty() && args[0].str == addr_str(vesting))
               ? Value::make_str(kVestingHash) : Value::null();
  };
  auto run_vesting = [&](std::uint64_t qid, std::uint8_t mode, const block::StdAddress &dst,
                         std::uint64_t emb_val, std::int64_t sent_val, std::uint32_t sent_op,
                         const td::Ref<vm::Cell> &sent_body, bool emit_sent,
                         std::string *sent_tx = nullptr, std::string *resp_tx = nullptr) {
    vm::CellBuilder inner;
    inner.store_long(0, 1).store_long(0b110, 3).store_long(0, 2);
    store_std_addr(inner, dst); store_coins_u64(inner, emb_val);
    inner.store_long(0, 9).store_zeroes(96).store_long(0, 1).store_long(1, 1).store_ref(sent_body);
    auto send_body = vm::CellBuilder().store_long(0xA7733ACDu, 32).store_long(qid, 64)
                         .store_long(mode, 8).store_ref(inner.finalize()).finalize();
    SchemaTraceBuilder tb;
    auto v = tb.send(tb.root(sender), vesting, 0xA7733ACDu, send_body);
    if (emit_sent) {
      auto s = tb.send(v, dst, sent_op, sent_body, sent_val);
      if (sent_tx) *sent_tx = tb.tx_hash_b64(s);
    }
    auto r = tb.send(v, sender, 0xF7733ACDu, op_qid_body(0xF7733ACDu, qid), 39160000LL);
    if (resp_tx) *resp_tx = tb.tx_hash_b64(r);
    return tb.run("vesting-" + std::to_string(qid), ifaces, lookup_vesting);
  };
  auto check_vest = [&](const char *name, const SchemaClassifyResult &res, bool want_ok, std::int64_t want_amt) {
    const Action *act = find_action(res, "vesting_send_message");
    check(name, act && act->success == want_ok && act->amount.num.not_null() && act->amount.num->to_long() == want_amt);
  };
  check_vest("vesting/mode_128_reports_actual_sent_value",
             run_vesting(7, 128, target, 0, 900000000000LL, 0x11223344u,
                         vm::CellBuilder().store_long(0x11223344u, 32).finalize(), true), true, 900000000000LL);
  check_vest("vesting/response_reply_excluded_from_sent_match",
             run_vesting(8, 3, sender, 123456789ULL, 0, 0xF7733ACDu, op_qid_body(0xF7733ACDu, 8), false), false, 123456789LL);
  check_vest("vesting/send_with_response_opcode_to_other_dst_succeeds",
             run_vesting(9, 3, target, 100000000000ULL, 100000000000LL, 0xF7733ACDu, op_qid_body(0xF7733ACDu, 9), true),
             true, 100000000000LL);
  std::string sent_tx, resp_tx;
  auto res = run_vesting(10, 3, sender, 100000000000ULL, 100000000000LL, 0xF7733ACDu,
                         op_qid_body(0xF7733ACDu, 10), true, &sent_tx, &resp_tx);
  const Action *act = find_action(res, "vesting_send_message");
  auto has_tx = [](const Action *a, const std::string &h) {
    return a && std::find(a->tx_hashes.begin(), a->tx_hashes.end(), h) != a->tx_hashes.end();
  };
  bool has_sent_call = false;
  for (const Action &a : res.rows)
    if (a.type == "call_contract" && a.parent_action_id.empty() && has_tx(&a, sent_tx)) has_sent_call = true;
  check("vesting/send_with_response_opcode_to_sender_keeps_sent_value",
        act && act->success && act->amount.num.not_null() && act->amount.num->to_long() == 100000000000LL &&
            has_tx(act, resp_tx) && !has_tx(act, sent_tx) && has_sent_call);
}

// Cocoon payouts are sent non-bounceable: only aborted bounceable payouts fail.
void test_cocoon_payout_bounce_failure() {
  const auto relay = addr_with(0x71), proxy = addr_with(0x72), owner = addr_with(0x73);
  vm::CellBuilder req_cb;
  req_cb.store_long(0x7610E6EBu, 32).store_long(99, 64); store_std_addr(req_cb, relay);
  auto req_body = req_cb.finalize();
  for (bool bounce : {false, true}) {
    SchemaTraceBuilder tb;
    auto p = tb.send(tb.root(relay), proxy, 0x7610E6EBu, req_body, 200000000);
    tb.send(p, owner, 0xC59A7CD3u, op_qid_body(0xC59A7CD3u, 99), 5000000000LL, true, bounce);
    tb.send(p, relay, 0x2565934Cu, op_qid_body(0x2565934Cu, 99), 190000000, false, false);
    check(bounce ? "cocoon/aborted_bounceable_payout_fails"
                 : "cocoon/aborted_non_bounceable_payout_stays_ok",
          action_success(tb.run("cocoon-pay"), "cocoon_proxy_payout") == std::optional<bool>(!bounce));
  }
}

// Unsubscribe detects plugin -> Wallet V4 auto-cancels and beneficiary-initiated
// two-child V1 cancels while preserving W -> P -> B, W -> P, and V4 -> V4 directions.
void test_unsubscribe_directions() {
  const std::string kV4r1Hash = "ZN1UgFUixb6KnbWc6gEFzPDQh4bKeb64y3nogKjXMi0=";
  const std::string kV4r2Hash = "/rX/aCDi/w2Ug+fg1iyBfYRniftK5YDIeIZtlZ2r1cA=";
  const std::string kPluginHash = "SJQpY4J8UUf+k1zSLoi6QYAR/mVuq3i3nFxjQ9hNQho=";
  const std::string kW = "0:" + std::string(64, '1'), kP = "0:" + std::string(64, '2'), kB = "0:" + std::string(64, '3');
  struct Case {
    const char *name;
    std::string src, dst;
    std::vector<std::string> children;
    std::map<std::string, std::string> hashes;
    std::string sub, plug, ben;
  };
  for (const Case &c : std::vector<Case>{
           {"v1_wallet_plugin_beneficiary", kW, kP, {kB}, {{kW, kV4r2Hash}, {kP, kPluginHash}, {kB, kV4r2Hash}}, kW, kP, kB},
           {"v2_manual_wallet_to_plugin", kW, kP, {}, {{kW, kV4r2Hash}, {kP, kPluginHash}}, kW, kP, ""},
           {"v2_auto_plugin_to_v4r1", kP, kW, {}, {{kW, kV4r1Hash}, {kP, kPluginHash}}, kW, kP, ""},
           {"v2_auto_plugin_to_v4r2", kP, kW, {}, {{kW, kV4r2Hash}, {kP, kPluginHash}}, kW, kP, ""},
           {"v4_to_v4_not_inverted", kW, kB, {}, {{kW, kV4r2Hash}, {kB, kV4r2Hash}}, kW, kB, ""},
           {"v1_beneficiary_two_child_wb", kB, kP, {kW, kB}, {{kW, kV4r2Hash}, {kP, kPluginHash}}, kW, kP, kB},
           {"v1_beneficiary_two_child_bw", kB, kP, {kB, kW}, {{kW, kV4r2Hash}, {kP, kPluginHash}}, kW, kP, kB}}) {
    TraceContext ctx;
    for (const auto &[addr, h] : c.hashes) ctx.trace.code_hashes[addr] = Value::make_str(h);
    Transaction *dstr = add_transaction(ctx, "u-d", 20, c.dst, c.src, c.dst, 0x64737472u, 50000000);
    link_child(add_root(ctx, "u-r", c.src), dstr);
    for (std::size_t i = 0; i < c.children.size(); ++i) {
      link_child(dstr, add_transaction(ctx, "u-c" + std::to_string(i), 30 + static_cast<std::int64_t>(i) * 10,
                                       c.children[i], c.dst, c.children[i], 0x64737472u, 10000000));
    }
    finish_trace(ctx, c.name);
    Block *u = produced_by(classify_production(ctx), "unsubscribe");
    const Value *ben = u ? u->data.field("beneficiary") : nullptr;
    check(std::string("unsubscribe/") + c.name,
          u && field_str(u, "subscriber", c.sub) && field_str(u, "subscription", c.plug) &&
              (c.ben.empty() ? (!ben || ben->is_null()) : field_str(u, "beneficiary", c.ben)));
  }
}

// An activating NFT item transaction with an ext-out log emits only one nft_mint
// from the inbound message (contract_deploy deduplication is covered by goldens).
void test_nft_mint_ignores_ext_out_log() {
  TraceContext ctx;
  Transaction *tx =
      add_transaction(ctx, "nft_mint_log", 100, kNft, kCollection, kNft, 0x11223344u, 1000);
  tx->orig_status = "nonexist"; tx->end_status = "active";
  auto log = std::make_unique<Message>();
  log->msg_hash = "nft_mint_log-extout"; log->tx_hash = tx->hash; log->tx_lt = 100;
  log->created_lt = 101; log->direction = "out"; log->source = kNft;
  log->opcode = 0x55667788; log->tx = tx;
  tx->messages.push_back(std::move(log));
  add_nft_item(ctx, kNft);
  finish_trace(ctx, "nft_mint_log");
  ClassifyResult r = classify_production(ctx);
  std::size_t mints = 0;
  const Block *mint = nullptr;
  for (const ActionRow &row : r.action_rows) {
    if (row.block->btype == "nft_mint") { ++mints; mint = row.block; }
  }
  check("deploy_inbound/nft_mint_ignores_ext_out_log",
        !r.failure && mints == 1 && field_str(mint, "source", kCollection) &&
            field_str(mint, "address", kNft) && field_num(mint, "opcode", 0x11223344));
}

BuildOutcome build_limit_ton(BuildEnv &) {
  BuildOutcome out = BuildOutcome::accepted(); out.btype = "ton_transfer";
  out.data = Value::make_dict({{"source", Value::make_account_raw(kBidder)},
                               {"destination", Value::make_account_raw(kAuction)},
                               {"value", Value::make_amount(td::make_refint(1000))}});
  return out;
}

BuildOutcome build_limit_bid(BuildEnv &) {
  BuildOutcome out = BuildOutcome::accepted(); out.btype = "auction_bid";
  out.data = Value::make_dict({{"bidder", Value::make_account_raw(kBidder)},
                               {"auction", Value::make_account_raw(kAuction)},
                               {"amount", Value::make_amount(td::make_refint(1000))}});
  return out;
}

// MatchDepthExceeded rejects only the offending attempt so later matchers still
// run; MatchBudgetExceeded stops the matcher loop while preserving earlier rows.
void test_depth_and_budget_limit_isolation() {
  auto btype_m = [](const char *name, int idx, const char *in_bt, const char *out_bt) {
    CompiledMatcher m = test_matcher(name, idx);
    m.produces = {out_bt}; m.anchor_btypes = {in_bt}; m.nodes[0].btype = in_bt;
    return m;
  };
  for (bool budget : {false, true}) {
    TraceContext ctx = make_host_test_context(budget ? "budget-limit" : "depth-limit");
    CompiledMatcher mid = btype_m("mid", 1, "ton_transfer", "ton_transfer");
    mid.nodes[0].global_id = 42; mid.nodes[0].has_where_expr = true;
    std::vector<CompiledMatcher> ms{btype_m("first", 0, "call_contract", "ton_transfer"),
                                    std::move(mid), btype_m("last", 2, "ton_transfer", "auction_bid")};
    ClassifySetup setup;
    setup.included = {0, 1, 2};
    setup.build_fns = {{0, build_limit_ton}, {1, build_limit_ton}, {2, build_limit_bid}};
    setup.where_fns[42] = [budget](const WhereEnv &) -> EvalResult {
      if (budget) throw MatchBudgetExceeded();
      throw MatchDepthExceeded();
    };
    FixtureLookupSource lookup(&ctx.trace.interfaces, &ctx.trace.code_hashes);
    ClassifyResult r = classify_trace(ctx, ms, setup, lookup);
    check(budget ? "match_limits/budget_limit_preserves_prior_row_no_fallback"
                 : "match_limits/depth_limit_continues_to_later_matcher",
          !r.failure && r.fallback_rows.empty() && r.action_rows.size() == 1 &&
              r.action_rows[0].block->btype == (budget ? "ton_transfer" : "auction_bid"));
  }
}

// Crowded DeDust deposit keys (>2 legs) are skipped per key rather than
// aborting pairing for unrelated deposit contracts in the same trace.
void test_dedust_mixed_key_deposit_pairing() {
  const Value ton = Value::make_asset_ton();
  const Value jetton = Value::make_asset_jetton(kCollection);
  const Value wallet = Value::make_account_raw(kMarketplace);
  auto make_block = [](BlockArena &arena, const char *btype, const EventNode *node,
                       Value::Fields fields) {
    Block *b = arena.make(btype);
    b->event_nodes = {node};
    b->data = Value::make_dict(std::move(fields));
    return b;
  };
  auto make_v1 = [&](BlockArena &arena, const char *btype, const std::string &escrow,
                     const Value &asset, std::int64_t amount, const Value &user_wallet,
                     const EventNode *node) {
    return make_block(arena, btype, node,
                      {{"deposit_contract", Value::make_account_raw(escrow)},
                       {"target_asset_1", ton}, {"target_asset_2", jetton}, {"asset_1", asset},
                       {"amount_1", Value::make_amount(td::make_refint(amount))},
                       {"user_jetton_wallet_1", user_wallet}, {"asset_2", Value::null()},
                       {"amount_2", Value::make_amount_none()},
                       {"user_jetton_wallet_2", Value::null()}});
  };
  auto make_v2 = [&](BlockArena &arena, const char *btype, const std::string &escrow,
                     bool has_a1, bool has_a2, std::int64_t amt1, std::int64_t amt2,
                     const EventNode *node) {
    return make_block(
        arena, btype, node,
        {{"deposit_contract", Value::make_account_raw(escrow)},
         {"asset_1", has_a1 ? ton : Value::null()}, {"sender_wallet_1", Value::null()},
         {"amount_1", amt1 >= 0 ? Value::make_amount(td::make_refint(amt1)) : Value::null()},
         {"asset_2", has_a2 ? jetton : Value::null()},
         {"sender_wallet_2", has_a2 ? wallet : Value::null()},
         {"amount_2", amt2 >= 0 ? Value::make_amount(td::make_refint(amt2)) : Value::null()}});
  };
  for (bool two_partials : {true, false}) {
    const char *tag = two_partials ? "2p1f" : "1p2f";
    Transaction txs[5];
    EventNode nodes[5];
    for (int i = 0; i < 5; ++i) {
      txs[i].lt = (i + 1) * 10;
      nodes[i].tx = &txs[i];
      nodes[i].is_tick_tock = true;
    }
    {
      BlockArena arena;
      std::set<Block *> removed;
      constexpr auto *kPart = "dedust_deposit_liquidity_partial";
      constexpr auto *kFinal = "dedust_deposit_liquidity";
      Block *a1 = make_v1(arena, kPart, kAuction, ton, 100, Value::null(), &nodes[0]);
      Block *a2 = make_v1(arena, two_partials ? kPart : kFinal, kAuction, jetton, 200, wallet, &nodes[1]);
      Block *a3 = make_v1(arena, kFinal, kAuction, jetton, 300, wallet, &nodes[2]);
      Block *bp = make_v1(arena, kPart, kOwner, ton, 400, Value::null(), &nodes[3]);
      Block *bf = make_v1(arena, kFinal, kOwner, jetton, 500, wallet, &nodes[4]);
      std::vector<Block *> blocks{a1, bp, a2, bf, a3};
      post_process_dedust_liquidity(blocks, removed);
      check(std::string("dedust_pairing/v1_") + tag,
            blocks.size() == 4 && removed.size() == 1 && removed.count(bp) == 1 &&
                bf->event_nodes.size() == 2 && a1->event_nodes.size() == 1 &&
                a2->event_nodes.size() == 1 && a3->event_nodes.size() == 1 &&
                !bf->data.field("asset_1")->is_null() && !bf->data.field("asset_2")->is_null());
    }
    {
      BlockArena arena;
      std::set<Block *> removed;
      constexpr auto *kPart = "dedust_v2_deposit_liquidity_partial";
      constexpr auto *kFinal = "dedust_v2_deposit_liquidity";
      Block *a1 = make_v2(arena, kPart, kAuction, true, false, 10, -1, &nodes[0]);
      Block *a2 = make_v2(arena, two_partials ? kPart : kFinal, kAuction, false, true, -1, 20, &nodes[1]);
      Block *a3 = make_v2(arena, kFinal, kAuction, false, true, 10, 30, &nodes[2]);
      Block *bp = make_v2(arena, kPart, kOwner, false, true, -1, 999, &nodes[3]);
      Block *bf = make_v2(arena, kFinal, kOwner, true, false, 400, 777, &nodes[4]);
      std::vector<Block *> blocks{a1, bf, a2, bp, a3};
      post_process_dedust_v2_liquidity(blocks, removed);
      check(std::string("dedust_pairing/v2_") + tag,
            blocks.size() == 4 && removed.size() == 1 && removed.count(bp) == 1 &&
                bf->event_nodes.size() == 2 && !bf->data.field("asset_2")->is_null() &&
                field_str(bf, "sender_wallet_2", wallet.str) && field_num(bf, "amount_2", 777));
    }
  }
}

// Non-golden DeDust regressions: reversed v1 target/wallet pairing, unpaired v2
// pool asset recovery, partial Join guard, equal-fee claim routing, direct mint.
void test_dedust_deposit_and_claim_regressions() {
  auto store_coins = [](vm::CellBuilder &cb, std::uint32_t v) {
    v == 0 ? cb.store_long(0, 4) : cb.store_long(2, 4).store_long(v, 16);
  };
  auto store_addr = [](vm::CellBuilder &cb, std::uint8_t b) {
    cb.store_long(0b100, 3).store_long(0, 8);
    for (int i = 0; i < 32; ++i) cb.store_long(b, 8);
  };
  auto is_asset = [](const Block *b, const char *k, bool ton, const std::string &a = {}) {
    const Value *v = b != nullptr ? b->data.field(k) : nullptr;
    return v != nullptr && v->t == VType::Asset && v->is_ton == ton && (ton || v->str == a);
  };
  auto add_pool = [](TraceContext &ctx, const std::string &pool) {
    Value x = Value::make_dict({{"is_ton", Value::make_bool(true)}, {"address", Value::null()}});
    Value y = Value::make_dict({{"is_ton", Value::make_bool(false)}, {"address", Value::make_str(kCollection)}});
    ctx.trace.interfaces[pool] = Value::make_dict({{"DedustPool", Value::make_dict({{"assets", Value::make_list({x, y})}})}});
  };
  auto add_jw = [](TraceContext &ctx, const std::string &addr, const std::string &owner) {
    ctx.trace.interfaces[addr] = Value::make_dict({{"JettonWallet", Value::make_dict(
        {{"address", Value::make_str(addr)}, {"owner", Value::make_str(owner)}, {"jetton", Value::make_str(kCollection)}})}});
  };
  auto add_ext_out = [](Transaction *tx, const std::string &id, std::uint32_t op, const td::Ref<vm::Cell> &body) {
    auto m = std::make_unique<Message>();
    m->msg_hash = id + "-log"; m->tx_hash = tx->hash; m->tx_lt = tx->lt; m->created_lt = tx->lt + 1;
    m->direction = "out"; m->source = tx->account; m->opcode = static_cast<std::int32_t>(op);
    m->content = MsgContent{id + "-log-body", boc_base64(body)}; m->tx = tx;
    tx->messages.push_back(std::move(m));
  };
  auto make_it = [&](std::uint32_t amt, std::uint8_t from, std::uint32_t fwd) {
    vm::CellBuilder cb; cb.store_long(0x178d4519, 32).store_long(1, 64);
    store_coins(cb, amt); store_addr(cb, from); store_addr(cb, from);
    store_coins(cb, fwd); cb.store_zeroes(1);
    return cb.finalize();
  };
  td::Ref<vm::Cell> empty = vm::CellBuilder().finalize();
  vm::CellBuilder dep_cb; dep_cb.store_long(0xc9a015da, 32);
  store_coins(dep_cb, 500); store_coins(dep_cb, 900); store_coins(dep_cb, 1); dep_cb.store_long(0, 16);
  td::Ref<vm::Cell> dep_payload = dep_cb.finalize();
  vm::CellBuilder join_cb; join_cb.store_long(0x25251ee0, 32).store_long(1, 64).store_ref(empty);
  store_coins(join_cb, 500); store_coins(join_cb, 900); store_addr(join_cb, 0xCC);
  td::Ref<vm::Cell> join_body = join_cb.finalize();
  vm::CellBuilder ev_cb; ev_cb.store_long(0x35df2e12, 32);
  store_coins(ev_cb, 500); store_coins(ev_cb, 900); store_coins(ev_cb, 700);
  store_addr(ev_cb, 0xCC); store_addr(ev_cb, 0xCC); ev_cb.store_ref(empty);
  td::Ref<vm::Cell> ev_body = ev_cb.finalize();

  // Reversed-order v1 pair: jetton partial first, TON final second.
  {
    BlockArena arena;
    Transaction tx0, tx1; tx0.lt = 10; tx1.lt = 20;
    EventNode n0, n1; n0.tx = &tx0; n1.tx = &tx1; n0.is_tick_tock = n1.is_tick_tock = true;
    const Value ton = Value::make_asset_ton(), jetton = Value::make_asset_jetton(kCollection);
    const Value wj = Value::make_account_raw(kMarketplace), none = Value::make_account_none();
    auto v1_leg = [&](const char *bt, const EventNode *n, Value a1, Value m1, Value w1, Value a2, Value m2, Value w2) {
      Block *b = arena.make(bt); b->event_nodes = {n};
      b->data = Value::make_dict({{"deposit_contract", Value::make_account_raw(kOwner)},
          {"target_asset_1", ton}, {"target_amount_1", Value::make_amount(td::make_refint(100))},
          {"target_asset_2", jetton}, {"target_amount_2", Value::make_amount(td::make_refint(200))},
          {"asset_1", a1}, {"amount_1", m1}, {"user_jetton_wallet_1", w1},
          {"asset_2", a2}, {"amount_2", m2}, {"user_jetton_wallet_2", w2}});
      return b;
    };
    Block *bp = v1_leg("dedust_deposit_liquidity_partial", &n0, Value::null(), Value::null(), none,
                       jetton, Value::make_amount(td::make_refint(200)), wj);
    Block *bf = v1_leg("dedust_deposit_liquidity", &n1, ton, Value::make_amount(td::make_refint(100)),
                       none, Value::null(), Value::null(), wj);
    std::vector<Block *> blocks{bp, bf};
    std::set<Block *> removed;
    post_process_dedust_liquidity(blocks, removed);
    const Value *w2 = bf->data.field("user_jetton_wallet_2");
    check("dedust_v1/reversed_pair_targets_and_wallets",
          blocks.size() == 1 && removed.count(bp) == 1 && is_asset(bf, "asset_1", false, kCollection) &&
              is_asset(bf, "target_asset_1", false, kCollection) && field_num(bf, "amount_1", 200) &&
              field_num(bf, "target_amount_1", 200) && field_str(bf, "user_jetton_wallet_1", kMarketplace) &&
              is_asset(bf, "asset_2", true) && is_asset(bf, "target_asset_2", true) &&
              field_num(bf, "amount_2", 100) && field_num(bf, "target_amount_2", 100) &&
              w2 != nullptr && w2->t == VType::Account && w2->addr_none);
  }
  // Unpaired v2 final recovers [X, Y] from pool.assets; partial rejects with Join and stays open without it.
  struct V2Case { const char *name; bool with_pool, with_join; };
  for (const V2Case &vc : {V2Case{"unpaired_final_pool_assets", true, true},
                           {"partial_rejected_with_join", false, true},
                           {"open_partial_without_join", false, false}}) {
    TraceContext ctx;
    vm::CellBuilder pay_cb; pay_cb.store_long(0xa5a7cbf8, 32).store_long(1, 64);
    store_coins(pay_cb, 500); pay_cb.store_ref(dep_payload);
    vm::CellBuilder cr_cb; cr_cb.store_long(0xdc5ddba1, 32).store_long(1, 64).store_ones(1);
    store_coins(cr_cb, 500);
    Transaction *t1 = add_transaction(ctx, "pay", 100, kAuction, kBidder, kAuction, 0xa5a7cbf8u, 500, false, pay_cb.finalize());
    Transaction *t2 = add_transaction(ctx, "cr", 110, kOwner, kAuction, kOwner, 0xdc5ddba1u, 10, false, cr_cb.finalize());
    link_child(t1, t2);
    if (vc.with_join) {
      Transaction *t3 = add_transaction(ctx, "jn", 120, kAuction, kOwner, kAuction, 0x25251ee0u, 10, false, join_body);
      link_child(t2, t3); add_ext_out(t3, "ev", 0x35df2e12u, ev_body);
    }
    if (vc.with_pool) add_pool(ctx, kAuction);
    finish_trace(ctx, std::string("dv2_") + vc.name);
    ClassifyResult r = classify_production(ctx);
    Block *fin = produced_by(r, "dedust_v2_deposit_final"), *par = produced_by(r, "dedust_v2_deposit_partial");
    bool ok = !r.failure && (vc.with_pool ? (fin != nullptr && is_asset(fin, "asset_1", true) &&
                                             is_asset(fin, "asset_2", false, kCollection) &&
                                             field_num(fin, "amount_1", 500) && field_num(fin, "amount_2", 900) &&
                                             field_num(fin, "lp_tokens_minted", 700))
                                          : (vc.with_join ? (fin == nullptr && par == nullptr)
                                                          : (fin == nullptr && par != nullptr &&
                                                             is_asset(par, "asset_1", true) &&
                                                             field_num(par, "amount_1", 500))));
    check(std::string("dedust_v2/") + vc.name, ok);
  }
  // Equal X == Y fee claim routes wallets by asset with pool, and falls back on pool miss.
  for (bool with_pool : {true, false}) {
    TraceContext ctx;
    vm::CellBuilder pf_cb; pf_cb.store_long(0x29ff1bcf, 32).store_long(1, 64);
    store_coins(pf_cb, 100); store_coins(pf_cb, 100); store_addr(pf_cb, 0xCC);
    vm::CellBuilder jt_cb; jt_cb.store_long(0x0f8a7ea5, 32).store_long(1, 64);
    store_coins(jt_cb, 100); store_addr(jt_cb, 0xCC); store_addr(jt_cb, 0xAA);
    jt_cb.store_zeroes(1); store_coins(jt_cb, 0); jt_cb.store_zeroes(1);
    vm::CellBuilder po_cb; po_cb.store_long(0x3216ca09, 32).store_long(1, 64);
    store_coins(po_cb, 100); po_cb.store_long(0, 32).store_zeroes(1);
    Transaction *t1 = add_transaction(ctx, "cl", 100, kAuction, kBidder, kAuction, 0x5652f1dfu, 10);
    Transaction *t2 = add_transaction(ctx, "ca", 110, kOwner, kAuction, kOwner, 0x25f19752u, 10);
    Transaction *t3 = add_transaction(ctx, "pf", 120, kAuction, kOwner, kAuction, 0x29ff1bcfu, 10, false, pf_cb.finalize());
    Transaction *t4 = add_transaction(ctx, "jt", 130, kNft, kAuction, kNft, 0x0f8a7ea5u, 10, false, jt_cb.finalize());
    Transaction *t5 = add_transaction(ctx, "it", 140, kMarketplace, kNft, kMarketplace, 0x178d4519u, 10, false, make_it(100, 0xAA, 0));
    Transaction *t6 = add_transaction(ctx, "po", 150, kBidder, kAuction, kBidder, 0x3216ca09u, 100, false, po_cb.finalize());
    link_child(t1, t2); link_child(t2, t3); link_child(t3, t4); link_child(t4, t5); link_child(t3, t6);
    add_jw(ctx, kNft, kAuction); add_jw(ctx, kMarketplace, kBidder);
    if (with_pool) add_pool(ctx, kAuction);
    finish_trace(ctx, with_pool ? "dv2_claim_pool" : "dv2_claim_miss");
    ClassifyResult r = classify_production(ctx);
    Block *cl = produced_by(r, "dedust_v2_claim_fees");
    check(with_pool ? "dedust_v2/claim_equal_fees_pool_route" : "dedust_v2/claim_pool_miss_fallback",
          !r.failure && cl != nullptr &&
              (with_pool ? (is_asset(cl, "asset_x", true) && cl->data.field("user_wallet_x")->is_null() &&
                            field_str(cl, "dex_wallet_x", kAuction) && is_asset(cl, "asset_y", false, kCollection) &&
                            field_str(cl, "user_wallet_y", kMarketplace) && field_str(cl, "dex_jetton_wallet_y", kNft))
                         : (is_asset(cl, "asset_x", false, kCollection) && is_asset(cl, "asset_y", true))));
  }
  // Direct-mint v2 deposit accepts valid master->pool_jw and rejects foreign owner or source.
  struct MintCase { const char *name; const std::string *owner, *src; bool ok; };
  for (const MintCase &mc : {MintCase{"valid", &kAuction, &kCollection, true},
                             {"foreign_owner", &kOwner, &kCollection, false},
                             {"foreign_source", &kAuction, &kOwner, false}}) {
    TraceContext ctx;
    vm::CellBuilder pj_cb; pj_cb.store_long(0xcbc33949, 32).store_ref(dep_payload).store_ref(empty);
    vm::CellBuilder nt_cb; nt_cb.store_long(0x7362d09c, 32).store_long(1, 64);
    store_coins(nt_cb, 900); store_addr(nt_cb, 0xFF); nt_cb.store_ones(1).store_ref(pj_cb.finalize());
    vm::CellBuilder cr_cb; cr_cb.store_long(0xdc5ddba1, 32).store_long(1, 64).store_zeroes(1);
    store_coins(cr_cb, 900);
    Transaction *t1 = add_transaction(ctx, "it", 100, kNft, *mc.src, kNft, 0x178d4519u, 20, false, make_it(900, 0xFF, 10));
    Transaction *t2 = add_transaction(ctx, "nt", 110, kAuction, kNft, kAuction, 0x7362d09cu, 10, false, nt_cb.finalize());
    Transaction *t3 = add_transaction(ctx, "cr", 120, kOwner, kAuction, kOwner, 0xdc5ddba1u, 10, false, cr_cb.finalize());
    Transaction *t4 = add_transaction(ctx, "jn", 130, kAuction, kOwner, kAuction, 0x25251ee0u, 10, false, join_body);
    link_child(t1, t2); link_child(t2, t3); link_child(t3, t4); add_ext_out(t4, "ev", 0x35df2e12u, ev_body);
    add_pool(ctx, kAuction); add_jw(ctx, kNft, *mc.owner);
    finish_trace(ctx, std::string("dv2_mint_") + mc.name);
    ClassifyResult r = classify_production(ctx);
    Block *fin = produced_by(r, "dedust_v2_deposit_final");
    check(std::string("dedust_v2/direct_mint_") + mc.name,
          !r.failure && (mc.ok ? (fin != nullptr && is_asset(fin, "asset_1", true) &&
                                  is_asset(fin, "asset_2", false, kCollection) &&
                                  fin->data.field("sender_wallet_2")->is_null())
                               : fin == nullptr));
  }
}

// Aborted non-bounceable no_gas bids fail at the composite level while ton_transfer
// (top-level or expanded child) succeeds for display; 0-TON call_contract display
// rules require explicit bounce=false and absent compute_exit_code.
void test_execution_failure_and_primitive_display_success() {
  struct NoGasCase { const char *name; std::optional<bool> bounce; bool auction, child, ok; };
  for (const NoGasCase &c : {
           NoGasCase{"no_gas_bid", false, true, false, false},
           {"standalone_bounce_false", false, false, false, true},
           {"child_ton_transfer_bounce_false", false, false, true, true},
           {"standalone_bounce_absent", std::nullopt, false, false, false},
           {"standalone_bounce_true", true, false, false, false},
       }) {
    TraceContext ctx;
    Transaction *tx = add_transaction(ctx, c.name, 100, kAuction, kBidder, kAuction, std::nullopt, 2, true);
    tx->skipped_reason = "no_gas"; tx->messages[0]->bounce = c.bounce;
    if (c.auction) add_nft_auction(ctx, kV2);
    finish_trace(ctx, c.name);
    Action act;
    if (c.child) {
      ctx.root->parent = ctx.arena.make("nft_fixed_sale_purchase");
      check(std::string("display_success/") + c.name,
            ctx.root != nullptr && ctx.root->failed &&
                build_action(ActionRow{ctx.root, calc_action_id(ctx.root), "p", {}}, act) &&
                act.type == "ton_transfer" && act.success == c.ok && act.parent_action_id == "p");
      continue;
    }
    ClassifyResult r = classify_production(ctx);
    Block *bid = c.auction ? produced_by(r, "getgems_auction_bid") : nullptr;
    check(std::string("display_success/") + c.name,
          !r.failure && ctx.root != nullptr && ctx.root->failed && r.action_rows.size() == 1 &&
              build_action(r.action_rows[0], act) &&
              act.type == (c.auction ? "auction_bid" : "ton_transfer") && act.success == c.ok &&
              (!c.auction || (bid != nullptr && bid->failed && act.value.num.not_null() &&
                              act.value.num->to_dec_string() == "2")));
  }
  struct ZeroCall {
    const char *name; std::optional<bool> bounce; bool bounced; std::int64_t val;
    bool extra; std::optional<std::int64_t> exit; bool child, ok;
  };
  for (const ZeroCall &c : {
           ZeroCall{"layerzero_top_level", false, false, 0, false, std::nullopt, false, true},
           {"layerzero_expanded_child", false, false, 0, false, std::nullopt, true, true},
           {"bounce_true", true, false, 0, false, std::nullopt, false, false},
           {"bounce_absent", std::nullopt, false, 0, false, std::nullopt, false, false},
           {"exit_code_0", false, false, 0, false, 0, false, false},
           {"exit_code_nonzero", false, false, 0, false, 13, false, false},
           {"extra_currencies", false, false, 0, true, std::nullopt, false, false},
           {"bounced", false, true, 0, false, std::nullopt, false, false},
           {"nonzero_value", false, false, 1, false, std::nullopt, false, false},
       }) {
    TraceContext ctx;
    Transaction *tx = add_transaction(ctx, std::string("zc_") + c.name, 100, kAuction, kBidder,
                                      kAuction, 0xe33b9873u, c.val, true);
    tx->compute_exit_code = c.exit; tx->messages[0]->bounce = c.bounce;
    tx->messages[0]->bounced = c.bounced; tx->messages[0]->has_extra_currencies = c.extra;
    finish_trace(ctx, std::string("zc_") + c.name);
    if (c.child) ctx.root->parent = ctx.arena.make("layerzero_send");
    Action act;
    check(std::string("display_success/zero_call_") + c.name,
          ctx.root != nullptr && ctx.root->failed &&
              build_action(ActionRow{ctx.root, calc_action_id(ctx.root), c.child ? "p" : "", {}}, act) &&
              act.type == "call_contract" && act.success == c.ok &&
              act.parent_action_id == (c.child ? "p" : ""));
  }
}

// Strict `as T` rejects malformed bodies back to call_contract (jetton_burn,
// jetton_transfer, and list capture coffee_swap @peer_event), while soft `as? T`
// leaves `.body` null for fallback (jetton_transfer @internal).
void test_strict_and_soft_as_parse() {
  const auto owner = addr_with(0x61), src_jw = addr_with(0x62);
  const auto dst_jw = addr_with(0x63), receiver = addr_with(0x64), jmaster = addr_with(0x65);
  TieredLookupSource::InterfaceMap ifaces;
  add_jw_iface(ifaces, src_jw, owner, jmaster);
  add_jw_iface(ifaces, dst_jw, receiver, jmaster);

  // Truncated JettonBurn and JettonBurn omitting response_destination reject to call_contract.
  auto bad_burn = vm::CellBuilder().store_long(0x595f07bc, 32).finalize();
  vm::CellBuilder short_burn_cb;
  short_burn_cb.store_long(0x595f07bc, 32).store_long(42, 64);
  store_coins_u64(short_burn_cb, 9876);
  for (const auto &[name, body] : std::vector<std::pair<const char *, td::Ref<vm::Cell>>>{
           {"malformed_jetton_burn_rejected_to_call_contract", bad_burn},
           {"short_jetton_burn_rejected_to_call_contract", short_burn_cb.finalize()}}) {
    SchemaTraceBuilder tb_burn;
    tb_burn.send(tb_burn.root(owner), src_jw, 0x595f07bcu, body, 50000000, false, true);
    auto r_burn = tb_burn.run(name, ifaces);
    check(std::string("strict_as/") + name,
          !action_success(r_burn, "jetton_burn") && has_call_op(r_burn, 0x595f07bc));
  }

  // Truncated JettonTransfer and missing forward_payload ref reject to call_contract under strict `as`.
  auto bad_xfer = vm::CellBuilder().store_long(0x0f8a7ea5, 32).store_long(1, 64).finalize();
  vm::CellBuilder missing_ref_cb;
  missing_ref_cb.store_long(0x0f8a7ea5, 32).store_long(99, 64);
  store_coins_u64(missing_ref_cb, 333000);
  store_std_addr(missing_ref_cb, receiver);
  store_std_addr(missing_ref_cb, owner);
  missing_ref_cb.store_long(0, 1);
  store_coins_u64(missing_ref_cb, 1);
  missing_ref_cb.store_long(1, 1);  // Either=1, 0 refs
  for (const auto &[name, body] : std::vector<std::pair<const char *, td::Ref<vm::Cell>>>{
           {"truncated_jetton_transfer_rejected_to_call_contract", bad_xfer},
           {"missing_forward_ref_jetton_transfer_rejected_to_call_contract", missing_ref_cb.finalize()}}) {
    SchemaTraceBuilder tb_bad_jt;
    auto tx_bad_xfer = tb_bad_jt.send(tb_bad_jt.root(owner), src_jw, 0x0f8a7ea5u, body,
                                      50000000, false, true);
    tb_bad_jt.send(tx_bad_xfer, dst_jw, 0x178d4519u,
                   jetton_msg_body(0x178d4519u, 333000, owner, &owner, false, 1),
                   30000000, false, true);
    auto r_bad_jt = tb_bad_jt.run(name, ifaces);
    check(std::string("strict_as/") + name,
          !action_success(r_bad_jt, "jetton_transfer") && has_call_op(r_bad_jt, 0x0f8a7ea5));
  }

  auto bad_internal = vm::CellBuilder().store_long(0x178d4519, 32).finalize();
  SchemaTraceBuilder tb_jt;
  auto tx_xfer = tb_jt.send(tb_jt.root(owner), src_jw, 0x0f8a7ea5u,
                            jetton_msg_body(0x0f8a7ea5u, 777000, receiver, &owner, true, 0),
                            50000000, false, true);
  tb_jt.send(tx_xfer, dst_jw, 0x178d4519u, bad_internal, 30000000, false, true);
  auto r_jt = tb_jt.run("soft-as-malformed-internal", ifaces);
  const Action *jt = find_action(r_jt, "jetton_transfer");
  check("soft_as/malformed_jetton_internal_falls_back_to_transfer_amount",
        jt != nullptr && jt->success && jt->amount.num.not_null() &&
            jt->amount.num->to_dec_string() == "777000");

  // Strict `as T` on a list/many capture (coffee_swap @peer_event) rejects a malformed element.
  vm::CellBuilder in_cb, ev_cb, po_cb;
  in_cb.store_long(0xc0ffee00, 32).store_long(1, 64); store_coins_u64(in_cb, 1000);
  ev_cb.store_long(0xc0ffee30, 32).store_long(1, 64).store_long(0b00, 2);
  store_coins_u64(ev_cb, 1000); store_coins_u64(ev_cb, 500);
  po_cb.store_long(0xc0ffee21, 32).store_long(1, 64); store_std_addr(po_cb, owner); store_coins_u64(po_cb, 500);
  auto in_body = in_cb.finalize(), ev_body = ev_cb.finalize(), po_body = po_cb.finalize();
  auto bad_peer_ev = vm::CellBuilder().store_long(0xc0ffee30, 32).finalize();
  for (bool malformed_peer : {false, true}) {
    SchemaTraceBuilder tb_sw;
    auto p1 = tb_sw.send(tb_sw.send(tb_sw.root(owner), addr_with(0x66), 0xc0ffee00u, in_body),
                         addr_with(0x67), 0xc0ffee20u, op_qid_body(0xc0ffee20u));
    tb_sw.ext_out(p1, 0xc0ffee30u, ev_body);
    auto p2 = tb_sw.send(p1, addr_with(0x68), 0xc0ffee20u, op_qid_body(0xc0ffee20u));
    tb_sw.ext_out(p2, 0xc0ffee30u, malformed_peer ? bad_peer_ev : ev_body);
    auto ov = tb_sw.send(p2, addr_with(0x69), 0xc0ffee21u, po_body);
    tb_sw.send(ov, owner, 0xc0ffee32u, op_qid_body(0xc0ffee32u), 50000000, false, false);
    auto r_sw = tb_sw.run(malformed_peer ? "strict-as-many-bad" : "strict-as-many-ok");
    check(malformed_peer ? "strict_as/many_malformed_peer_event_rejected"
                         : "strict_as/many_valid_peer_event_accepted",
          malformed_peer ? !has_action(r_sw, "jetton_swap")
                         : (action_success(r_sw, "jetton_swap") == std::optional<bool>(true)));
  }
}

// Startup is fatal on a skipped matcher, so the compiled-in table must have none:
// a skip means a host name the engine does not provide.
void test_engine_prep_has_no_skips() {
  auto prepared = make_engine_prep();
  if (prepared.is_error()) {
    std::printf("prep error: %s\n", prepared.error().message().c_str());
  }
  check("prep/no_skips", prepared.is_ok());
}

}  // namespace

int run_classify_core_test() {
  g_fail = 0;
  test_exception_message_prefixes();
  test_directional_field_guard();
  test_tier2_rate_format();
  test_payload_encode_failure_skips_one_action();
  test_host_fn_exception_is_clean_rejection();
  test_host_fn_error_rejects_attempt_and_next_matcher_runs();
  test_host_fn_serious_exception_stays_trace_failure();
  test_auction_bid_raw_attempts();
  test_auction_bid_item_families_and_negatives();
  test_auction_outbid_attempts();
  test_ext_addr_str_pruned_cell_is_clean_rejection();
  test_out_messages_no_body_hash();
  test_compact_connections_drops_self_edge();
  test_find_frontier_terminates_on_self_edge();
  test_sibling_merge_under_shared_parent();
  test_childless_root_failure_serializes_root();
  test_schema_tick_tock();
  test_tier2_uncovered_workchain_miss_preserves_trace();
  test_tier2_telemint_lookup_for_trace_reference_without_transaction();
  test_fixed_sale_cancel_bounce_not_absorbed();
  test_dex_long_route_lookup_converges();
  test_create_pq_keys_validation();
  test_jetton_mint_notify_before_internal();
  test_nft_mint_ignores_ext_out_log();
  test_depth_and_budget_limit_isolation();
  test_dedust_mixed_key_deposit_pairing();
  test_dedust_deposit_and_claim_regressions();
  test_execution_failure_and_primitive_display_success();
  test_multisig_order_wallet_binding();
  test_accounts_exclude_unverified_body_and_failed_targets();
  test_jetton_burn_rejected_notification();
  test_jetton_transfer_failed_sender_validation();
  test_tonco_withdraw_liquidity_one_side();
  test_tgbtc_mint_failed_jetton_mint();
  test_coffee_mev_failed_calls_and_transfers();
  test_subscribe_actual_payment_amount_and_failure();
  test_stonfi_v2_jetton_payout_ignores_receiver_pton_transfer();
  test_coffee_dex_failed_jetton_payout();
  test_getgems_v4r1_auction_and_sale_ops();
  test_nominator_op2_self_triggered_refund();
  test_jvault_claim_failed_transfer_fails();
  test_layerzero_null_body_rejected();
  test_dns_text_invalid_utf8_preserves_change_dns();
  test_vesting_send_message_actual_value_and_response_filter();
  test_cocoon_payout_bounce_failure();
  test_unsubscribe_directions();
  test_strict_and_soft_as_parse();
  test_engine_prep_has_no_skips();
  std::printf("CLASSIFY-CORE-TEST %s\n", g_fail == 0 ? "ALL PASS" : "FAILURES");
  return g_fail == 0 ? 0 : 1;
}

}  // namespace mch
