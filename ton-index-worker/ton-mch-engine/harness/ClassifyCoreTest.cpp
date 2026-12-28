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

#include "td/utils/base64.h"
#include "td/utils/misc.h"
#include "vm/boc.h"
#include "vm/cells/CellBuilder.h"
#include "vm/excno.hpp"
#include <msgpack.hpp>

#include <cstdint>
#include <cstdio>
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

// The content URI is display metadata; the teleitem gate reads the item's
// Telemint interface, which Fragment fixtures carry unless `telemint` says otherwise.
void add_nft_item(TraceContext &ctx, const std::string &address, bool fragment = false,
                  bool dns = false, const std::string &collection = kCollection,
                  std::optional<bool> telemint = std::nullopt) {
  Value::Fields content{{"uri", Value::make_str(fragment ? "https://nft.fragment.com/item" : "")}};
  Value::Fields item{{"address", Value::make_str(address)},
                     {"init", Value::make_bool(true)},
                     {"index", Value::make_int64(42)},
                     {"collection_address", Value::make_str(collection)},
                     {"owner_address", Value::make_str(kOwner)},
                     {"content", Value::make_dict(std::move(content))},
                     {"code_hash", Value::make_str(dns ? "i1/8nr/TkGTY1fVuRlnIJrt1k5I/XKSHKL5NYK9vUfk=" : "")}};
  Value::Fields ifaces{{"NftItem", Value::make_dict(std::move(item))}};
  if (telemint.value_or(fragment)) {
    ifaces.emplace_back("Telemint", Value::make_dict(Value::Fields{}));
  }
  ctx.trace.interfaces[address] = Value::make_dict(std::move(ifaces));
}

void add_nft_auction(TraceContext &ctx, const std::string &code_hash) {
  Value::Fields auction{{"mp_addr", Value::make_str(kMarketplace)},
                        {"nft_addr", Value::make_str(kNft)},
                        {"last_bid", Value::make_int64(0)},
                        {"nft_owner", Value::make_str(kOwner)},
                        {"code_hash", Value::make_str(code_hash)}};
  ctx.trace.interfaces[kAuction] =
      Value::make_dict({{"NftAuction", Value::make_dict(std::move(auction))}});
  add_nft_item(ctx, kNft);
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
                                {"v3r2", &kV3r2, 0x12345678, 3, false},
                                {"v3r3", &kV3r3, 3, 4, false},
                                {"v4r1_plain", &kV4r1, std::nullopt, 5, false},
                                {"v4r1_zero", &kV4r1, 0, 6, false},
                                {"v4r1_bid", &kV4r1, 0x344EF025, 7, false},
                                {"v4r1_fund", &kV4r1, 0x9AF07447, 8, false}};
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
  for (const auto &[name, fragment, dns] :
       std::vector<std::tuple<const char *, bool, bool>>{
           {"dns", false, true}, {"fragment", true, false}}) {
    TraceContext ctx;
    add_transaction(ctx, name, 100, kNft, kBidder, kNft, 0, 10);
    add_nft_item(ctx, kNft, fragment, dns, fragment ? kFragmentCollection : kCollection);
    finish_trace(ctx, name);
    ClassifyResult result = classify_production(ctx);
    Block *bid = produced_by(result, "auction_bid");
    check(std::string("auction_bid/item/") + name, !result.failure && bid != nullptr);
  }

  struct Negative {
    const char *name;
    std::string hash;
    std::string source;
    std::optional<std::uint32_t> opcode;
  };
  const std::vector<Negative> negatives{{"wrong_family", "unknown", kBidder, std::nullopt},
                                        {"v1_owner", kV1, kOwner, std::nullopt},
                                        {"v3r3_admin", kV3r3, kBidder, 555},
                                        {"v4r1_body", kV4r1, kBidder, 0x12345678}};
  for (const Negative &test : negatives) {
    TraceContext ctx;
    add_transaction(ctx, test.name, 100, kAuction, test.source, kAuction, test.opcode, 10);
    add_nft_auction(ctx, test.hash);
    finish_trace(ctx, test.name);
    ClassifyResult result = classify_production(ctx);
    check(std::string("auction_bid/negative/") + test.name,
          !result.failure && produced_count(result, "auction_bid") +
                                 produced_count(result, "getgems_auction_bid") == 0);
  }

  // A Fragment content URI without a Telemint interface is not a teleitem.
  TraceContext ctx;
  add_transaction(ctx, "fragment_uri_foreign_collection", 100, kNft, kBidder, kNft, 0, 10);
  add_nft_item(ctx, kNft, true, false, kCollection, /*telemint=*/false);
  finish_trace(ctx, "fragment_uri_foreign_collection");
  ClassifyResult result = classify_production(ctx);
  check("auction_bid/item/fragment_uri_foreign_collection",
        !result.failure && produced_count(result, "auction_bid") +
                               produced_count(result, "getgems_auction_bid") == 0);
}

void add_outbid_child(TraceContext &ctx, Transaction *parent, const std::string &name,
                      std::int64_t lt, bool fragment) {
  const auto body = fragment ? td::Ref<vm::Cell>{}
                             : comment_body("Your bid has been outbid by another user");
  Transaction *child = add_transaction(ctx, name, lt, kOwner, fragment ? kNft : kAuction,
                                       kOwner, fragment ? std::optional<std::uint32_t>{0x557CEA20}
                                                        : std::nullopt,
                                       7, false, body);
  link_child(parent, child);
}

void test_auction_outbid_attempts() {
  for (bool fragment : {false, true}) {
    const std::string family = fragment ? "fragment" : "getgems";
    TraceContext ctx;
    Transaction *root = add_transaction(ctx, family + "_bid", 100,
                                        fragment ? kNft : kAuction, kBidder,
                                        fragment ? kNft : kAuction, std::nullopt, 10);
    add_outbid_child(ctx, root, family + "_refund_1", 110, fragment);
    if (fragment) add_nft_item(ctx, kNft, true, false, kFragmentCollection);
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
  test_engine_prep_has_no_skips();
  std::printf("CLASSIFY-CORE-TEST %s\n", g_fail == 0 ? "ALL PASS" : "FAILURES");
  return g_fail == 0 ? 0 : 1;
}

}  // namespace mch
