// --ghost-external-test: exercises wallet-request opcode recovery, gasless
// marker construction and ghost synthesis over synthetic wallet bodies. No
// fixture corpus, database or node is needed.
#include "GhostExternalTest.h"

#include "ActionBuild.h"
#include "BlockTree.h"
#include "ClassifyCore.h"
#include "GenMatchers.h"
#include "GhostExternal.h"
#include "TraceModel.h"
#include "WalletRequest.h"
#include "fixtures/FixtureLookupSource.h"

#include "td/utils/base64.h"
#include "vm/boc.h"
#include "vm/cells/CellBuilder.h"

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace mch {
namespace {

constexpr std::uint8_t kSendMode = 3;
constexpr const char *kTgWalletHashA = "kUmuUcHkaJcQzr94MCl7Fqz7rbNjqSClN4k+f/7sp2g=";
constexpr const char *kTgWalletHashB = "4wkRQgvvEZHAnc5Yud8rTKTC2cODzDtqkRcDSf+nDiw=";

int g_fail = 0;

void check(const std::string &name, bool ok) {
  std::printf("%s %s\n", ok ? "PASS" : "FAIL", name.c_str());
  if (!ok) g_fail++;
}

std::string addr(char c) { return "0:" + std::string(64, c); }

std::optional<std::uint32_t> data_opcode(const Block *b) {
  const Value *v = b != nullptr ? b->data.field("opcode") : nullptr;
  return (v != nullptr && v->t == VType::Int && v->num.not_null())
             ? std::optional<std::uint32_t>(static_cast<std::uint32_t>(v->num->to_long()))
             : std::nullopt;
}

td::Ref<vm::Cell> payload_with_grams(std::uint32_t opcode, std::uint64_t grams,
                                     const td::Ref<vm::Cell> &custom_body = {}) {
  td::Ref<vm::Cell> body = custom_body.not_null() ? custom_body
                                                  : vm::CellBuilder().store_long(opcode, 32).finalize();
  return vm::CellBuilder().store_zeroes(1).store_ones(1).store_zeroes(4)
      .store_long(0b100, 3).store_long(0, 8).store_zeroes(256)
      .store_long(8, 4).store_long(static_cast<std::int64_t>(grams), 64)
      .store_zeroes(1 + 4 + 4 + 64 + 32 + 1).store_ones(1).store_ref(body).finalize();
}

// JettonTransfer body; optionally embeds a 32-bit tag at bit offset 512..543
// inside response_destination or appends padding + a ref for v3 ghost tests.
td::Ref<vm::Cell> jetton_transfer_body(std::uint8_t amount,
                                       std::optional<std::uint32_t> resp_tag = std::nullopt,
                                       unsigned pad_bits = 0,
                                       const td::Ref<vm::Cell> &extra_ref = {}) {
  vm::CellBuilder b;
  b.store_long(0x0f8a7ea5, 32).store_long(7, 64).store_long(1, 4).store_long(amount, 8)
      .store_long(0b100, 3).store_long(0, 8).store_zeroes(256);
  if (resp_tag) {
    b.store_long(0b100, 3).store_long(0, 8).store_zeroes(126).store_long(*resp_tag, 32).store_zeroes(98);
  } else {
    b.store_zeroes(2);
  }
  b.store_zeroes(1).store_long(0, 4).store_zeroes(1);
  if (pad_bits > 0) b.store_zeroes(pad_bits);
  if (extra_ref.not_null()) b.store_ref(extra_ref);
  return b.finalize();
}

// A minimal MessageRelaxed accepted by parse_payload: int_msg_info, addr_none
// source/destination, zero CurrencyCollection and fees, no StateInit, body
// (just the opcode) in a ref.
td::Ref<vm::Cell> payload(std::uint32_t opcode) {
  vm::CellBuilder body;
  body.store_long(opcode, 32);
  vm::CellBuilder msg;
  msg.store_zeroes(1)         // int_msg_info$0
      .store_ones(1)          // ihr_disabled
      .store_zeroes(2)        // bounce, bounced
      .store_zeroes(2)        // src:addr_none
      .store_zeroes(2)        // dest:addr_none
      .store_zeroes(4)        // grams:VarUInteger 16 = 0
      .store_zeroes(1)        // extra currencies absent
      .store_zeroes(4)        // ihr_fee = 0
      .store_zeroes(4)        // fwd_fee = 0
      .store_zeroes(64 + 32)  // created_lt, created_at
      .store_zeroes(1)        // StateInit absent
      .store_ones(1)          // body is in a ref
      .store_ref(body.finalize());
  return msg.finalize();
}

void store_signed_request_header(vm::CellBuilder &body, std::uint32_t opcode) {
  body.store_zeroes(512)  // signature
      .store_long(opcode, 32)
      .store_long(0x11223344, 32)   // subwallet_id
      .store_long(0x55667788, 32)   // valid_until
      .store_long(0x99AABBCC, 32);  // seqno
}

td::Ref<vm::Cell> send_one_body(const td::Ref<vm::Cell> &message) {
  vm::CellBuilder body;
  store_signed_request_header(body, kTgWalletSendOneMessageExternal);
  body.store_long(kSendMode, 8).store_ref(message);
  return body.finalize();
}

// Five messages over two chunks: the head spends one ref on the terminal chunk
// and carries item 0; the terminal chunk carries items 1..4. Traversal must
// still yield messages in their original order.
td::Ref<vm::Cell> five_message_bulk_body(const std::vector<td::Ref<vm::Cell>> &messages,
                                         std::uint8_t declared_length) {
  vm::CellBuilder tail;
  tail.store_zeroes(1);  // no next chunk
  for (std::size_t i = 1; i < 5; ++i) {
    tail.store_long(kSendMode, 8).store_ref(messages[i]);
  }
  vm::CellBuilder head;
  head.store_ones(1).store_ref(tail.finalize());
  head.store_long(kSendMode, 8).store_ref(messages[0]);
  vm::CellBuilder body;
  store_signed_request_header(body, kTgWalletSendBulkMessagesExternal);
  body.store_long(declared_length, 8).store_ones(1).store_ref(head.finalize());
  return body.finalize();
}

td::Ref<vm::Cell> header_only_body(std::uint32_t opcode) {
  vm::CellBuilder body;
  store_signed_request_header(body, opcode);
  return body.finalize();
}

std::string boc_base64(const td::Ref<vm::Cell> &cell) {
  auto serialized = vm::std_boc_serialize(cell);
  if (serialized.is_error()) return {};
  return td::base64_encode(td::Slice(serialized.ok()));
}

// A lone external-in message on one transaction, as the ghost path sees it.
struct SynthesisCase {
  Transaction tx;
  Message external;
  EventTree tree;

  explicit SynthesisCase(const td::Ref<vm::Cell> &body) {
    tx.hash = "tx-hash";
    tx.lt = 100;
    tx.now = 200;
    tx.account = "0:" + std::string(64, 'A');
    external.msg_hash = "external-hash";
    external.tx_hash = tx.hash;
    external.tx_lt = tx.lt;
    external.direction = "in";
    external.content = MsgContent{"body-hash", boc_base64(body)};
    external.tx = &tx;
    auto root = std::make_unique<EventNode>();
    root->msg = &external;
    root->tx = &tx;
    tree.root = root.get();
    tree.nodes.push_back(std::move(root));
  }

  std::size_t synthesize() { return synthesize_ghost_children(tree, tree.root); }
};

std::vector<std::uint32_t> child_opcodes(const SynthesisCase &c) {
  std::vector<std::uint32_t> out;
  for (const EventNode *child : c.tree.root->children) {
    if (child == nullptr || child->msg == nullptr || !child->msg->opcode32()) continue;
    out.push_back(*child->msg->opcode32());
  }
  return out;
}

Block *child_with_type(Block *block, const std::string &btype) {
  for (Block *child : block->children_blocks) {
    if (child->btype == btype) return child;
  }
  return nullptr;
}

struct CountingLookup final : LookupSource {
  FixtureLookupSource inner;
  std::size_t *fetches;
  CountingLookup(const Trace &t, std::size_t *n) : inner(&t.interfaces, &t.code_hashes), fetches(n) {}
  Value fetch(const std::string &kind, const std::vector<Value> &args) const override {
    if (fetches && kind == "code_hash") ++(*fetches);
    return inner.fetch(kind, args);
  }
};

std::pair<TraceContext, ClassifyResult> classify_leaf(SynthesisCase &c,
                                                      std::optional<std::string> code_hash,
                                                      std::size_t *fetches = nullptr) {
  TraceContext ctx;
  ctx.trace.trace_id = "wallet-request-leaf";
  ctx.tree = std::move(c.tree);
  ctx.root = init_block(ctx.arena, ctx.tree.root);
  if (code_hash && c.external.destination) ctx.trace.code_hashes[*c.external.destination] = Value::make_str(*code_hash);
  CountingLookup lookup(ctx.trace, fetches);
  ClassifyResult res = classify_trace(ctx, {}, {}, lookup);
  return {std::move(ctx), std::move(res)};
}

Transaction *add_tx(TraceContext &ctx, const std::string &id, std::int64_t lt,
                    const std::string &acct, std::optional<std::string> src,
                    std::optional<std::string> dst, std::uint32_t op, std::int64_t val,
                    const td::Ref<vm::Cell> &body, bool aborted = false) {
  auto tx = std::make_unique<Transaction>();
  tx->hash = id + "-tx"; tx->lt = lt; tx->now = 200; tx->mc_block_seqno = 300;
  tx->account = acct; tx->descr = "ord"; tx->orig_status = tx->end_status = "active";
  tx->aborted = aborted;
  auto m = std::make_unique<Message>();
  m->msg_hash = id + "-msg"; m->tx_hash = tx->hash; m->tx_lt = lt; m->direction = "in";
  m->source = std::move(src); m->destination = std::move(dst);
  m->opcode = static_cast<std::int32_t>(op); m->value = val;
  m->content = MsgContent{id + "-body", boc_base64(body)}; m->tx = tx.get();
  tx->messages.push_back(std::move(m));
  Transaction *raw = tx.get();
  ctx.trace.transactions.push_back(std::move(tx));
  return raw;
}

ClassifyResult classify_real(TraceContext &ctx) {
  fill_trace_aggregates(ctx.trace);
  ctx.tree = to_tree(ctx.trace);
  ctx.root = init_block(ctx.arena, ctx.tree.root);
  const auto &matchers = gen_matchers_ir();
  FixtureLookupSource lookup(&ctx.trace.interfaces, &ctx.trace.code_hashes);
  return classify_trace(ctx, matchers, prepare_classify(matchers), lookup);
}

void test_send_one() {
  SynthesisCase c(send_one_body(payload(0x01020304)));
  check("tg_external/send_one/count", c.synthesize() == 1);
  check("tg_external/send_one/opcode", child_opcodes(c) == std::vector<std::uint32_t>{0x01020304});
  check("tg_external/send_one/root_failed", c.tree.root->forced_failed);
  check("tg_external/send_one/ghost_child",
        c.tree.root->children.size() == 1 && c.tree.root->children[0]->ghost &&
            c.tree.root->children[0]->forced_failed);
}

void test_bulk_chunk_order_and_validated_count() {
  const std::vector<std::uint32_t> expected = {0x10000000, 0x10000001, 0x10000002, 0x10000003,
                                               0x10000004};
  std::vector<td::Ref<vm::Cell>> messages;
  for (std::uint32_t opcode : expected) messages.push_back(payload(opcode));
  {
    SynthesisCase c(five_message_bulk_body(messages, /*declared_length=*/5));
    check("tg_external/bulk/count", c.synthesize() == expected.size());
    check("tg_external/bulk/chunk_order", child_opcodes(c) == expected);
  }
  for (std::uint8_t bad_len : {std::uint8_t{1}, std::uint8_t{4}, std::uint8_t{6}}) {
    SynthesisCase c(five_message_bulk_body(messages, bad_len));
    check("tg_external/bulk/mismatch_" + std::to_string(bad_len),
          c.synthesize() == 0 && c.tree.root->children.empty());
  }
}

void test_v5r1_action_cap() {
  auto make_v5r1 = [](std::size_t count) {
    td::Ref<vm::Cell> list = vm::CellBuilder().finalize();
    td::Ref<vm::Cell> msg = payload(0x20000001);
    for (std::size_t i = 0; i < count; ++i) {
      list = vm::CellBuilder().store_long(0x0ec3c86d, 32).store_long(kSendMode, 8)
                 .store_ref(list).store_ref(msg).finalize();
    }
    return vm::CellBuilder().store_long(0x7369676e, 32).store_zeroes(96)
        .store_ones(1).store_ref(list).finalize();
  };
  SynthesisCase ok(make_v5r1(255)), over(make_v5r1(256));
  check("v5r1/cap_255_accepted", ok.synthesize() == 255 && ok.tree.root->children.size() == 255);
  check("v5r1/cap_256_rejected_no_partial", over.synthesize() == 0 && over.tree.root->children.empty());
}

void test_no_payload_requests_and_malformed_bodies() {
  {
    SynthesisCase c(header_only_body(kTgWalletChangePublicKeyExternal));
    check("tg_external/change_key/no_ghosts", c.synthesize() == 0 && c.tree.root->children.empty());
  }
  {
    SynthesisCase c(header_only_body(kTgWalletSendOneMessageExternal));
    check("tg_external/send_one_truncated/no_ghosts",
          c.synthesize() == 0 && c.tree.root->children.empty());
  }
  {
    vm::CellBuilder short_body;
    short_body.store_zeroes(127);
    SynthesisCase c(short_body.finalize());
    check("tg_external/truncated_header/no_ghosts",
          c.synthesize() == 0 && c.tree.root->children.empty());
  }
  {
    SynthesisCase c(header_only_body(0xDEADBEEF));
    check("tg_external/unknown_request/no_ghosts",
          c.synthesize() == 0 && c.tree.root->children.empty());
  }
}

void test_opcode_recovery_and_gasless_markers() {
  const std::string source = addr('A'), destination = addr('B');

  // Approved internal (hash A, activating) & external (hash B) WalletTg requests.
  {
    SynthesisCase c(header_only_body(kTgWalletSendOneMessageInternal));
    c.tx.orig_status = "nonexist"; c.tx.end_status = "active";
    c.external.opcode = 0x01020304; c.external.source = source;
    c.external.destination = destination; c.external.value = 5;
    BlockArena pre_arena;
    Block *pre = init_block(pre_arena, c.tree.root);
    check("wallet_request/tg_internal/stored_before_classify",
          get_tg_wallet_request_opcode(&c.external) == kTgWalletSendOneMessageInternal &&
              pre->opcode == 0x01020304u && child_with_type(pre, "gasless_request") == nullptr);
    auto [ctx, res] = classify_leaf(c, std::string(kTgWalletHashA));
    Block *marker = child_with_type(ctx.root, "gasless_request");
    Block *deploy = child_with_type(ctx.root, "contract_deploy");
    check("wallet_request/tg_internal/recovered_and_marker_order",
          !res.failure && ctx.root->btype == "call_contract" &&
              ctx.root->opcode == kTgWalletSendOneMessageInternal &&
              data_opcode(ctx.root) == kTgWalletSendOneMessageInternal &&
              marker != nullptr && deploy != nullptr && ctx.root->children_blocks.size() == 2 &&
              ctx.root->children_blocks[0] == marker && ctx.root->children_blocks[1] == deploy &&
              deploy->opcode == 0x01020304u && data_opcode(deploy) == 0x01020304u &&
              marker->data.field("opcode") == nullptr);
  }
  {
    SynthesisCase c(header_only_body(kTgWalletSendOneMessageExternal));
    c.external.opcode = 0x05060708; c.external.destination = destination;
    auto [ctx, res] = classify_leaf(c, std::string(kTgWalletHashB));
    check("wallet_request/tg_external/ok",
          !res.failure && ctx.root->btype == "call_contract" &&
              ctx.root->opcode == kTgWalletSendOneMessageExternal &&
              data_opcode(ctx.root) == kTgWalletSendOneMessageExternal &&
              child_with_type(ctx.root, "gasless_request") == nullptr);
  }
  // Wallet v5 marker needs no code hash; WalletTg with sint prefix dedups to one marker.
  {
    SynthesisCase v5(vm::CellBuilder().store_long(kWalletV5SignedRequestInternal, 32).finalize());
    v5.external.opcode = kWalletV5SignedRequestInternal;
    v5.external.source = source; v5.external.destination = destination;
    BlockArena arena;
    check("wallet_request/v5/marker",
          get_tg_wallet_request_opcode(&v5.external) == std::nullopt &&
              child_with_type(init_block(arena, v5.tree.root), "gasless_request") != nullptr);

    SynthesisCase sint(header_only_body(kTgWalletSendOneMessageInternal));
    sint.external.opcode = kWalletV5SignedRequestInternal;
    sint.external.source = source; sint.external.destination = destination;
    auto [ctx, res] = classify_leaf(sint, std::string(kTgWalletHashA));
    std::size_t markers = 0;
    for (const Block *ch : ctx.root->children_blocks) markers += ch->btype == "gasless_request";
    check("wallet_request/sint_prefix_no_dup_marker",
          !res.failure && ctx.root->opcode == kTgWalletSendOneMessageInternal && markers == 1);
  }
  // Rejected recovery: bad/missing code_hash (1 lookup) and envelope mismatches (0 lookups).
  struct RejectCase {
    const char *name; td::Ref<vm::Cell> body; std::uint32_t op; const char *dir;
    bool src, dst, bounced; std::optional<std::string> hash; std::size_t fetches;
  };
  td::Ref<vm::Cell> log_body = vm::CellBuilder().store_long(0x9c610de3, 32).store_zeroes(480)
                                   .store_long(kTgWalletSendOneMessageExternal, 32).finalize();
  td::Ref<vm::Cell> nft_assigned_body = vm::CellBuilder().store_long(0x05138d91, 32).store_zeroes(480)
                                            .store_long(kTgWalletSendOneMessageInternal, 32).finalize();
  for (const RejectCase &rc : {
           RejectCase{"missing_code_hash", header_only_body(kTgWalletSendOneMessageInternal),
                      0x01020304, "in", true, true, false, std::nullopt, 1},
           {"wrong_code_hash", header_only_body(kTgWalletSendOneMessageInternal), 0x01020304,
            "in", true, true, false, "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", 1},
           {"ext_tag_with_source_rejected", header_only_body(kTgWalletSendOneMessageExternal),
            0x11111111, "in", true, true, false, kTgWalletHashA, 0},
           {"int_tag_without_source_rejected", header_only_body(kTgWalletSendOneMessageInternal),
            0x22222222, "in", false, true, false, kTgWalletHashA, 0},
           {"bounced_rejected", header_only_body(kTgWalletSendOneMessageInternal), 0x33333333,
            "in", true, true, true, kTgWalletHashA, 0},
           {"dedust_log_collision_safe", log_body, 0x9c610de3, "out", true, false, false,
            kTgWalletHashA, 0},
           {"nft_ownership_assigned_rejected", nft_assigned_body, 0x05138d91, "in", true, true,
            false, kTgWalletHashA, 0},
       }) {
    SynthesisCase c(rc.body);
    c.external.direction = rc.dir; c.external.opcode = static_cast<std::int32_t>(rc.op);
    if (rc.src) c.external.source = source;
    if (rc.dst) c.external.destination = destination;
    c.external.bounced = rc.bounced;
    std::size_t fetches = 0;
    auto [ctx, res] = classify_leaf(c, rc.hash, &fetches);
    check(std::string("wallet_request/") + rc.name,
          !res.failure && fetches == rc.fetches && ctx.root->opcode == rc.op &&
              data_opcode(ctx.root) == rc.op && child_with_type(ctx.root, "gasless_request") == nullptr);
  }
  // Pending/emulated deploy fallback: empty lookup uses msg->init_state only on activating txs.
  {
    auto r_tg_code = vm::std_boc_deserialize(
        td::base64_decode("te6ccgEBAQEAGgAAMP8AIJgh10mDCLnyQN+Ahfgz0O0eIO1T2Q==").ok());
    td::Ref<vm::Cell> tg_code = r_tg_code.ok();
    td::Ref<vm::Cell> other_code = vm::CellBuilder().store_long(0x12345678, 32).finalize();
    auto make_state_init = [](const td::Ref<vm::Cell> &code) {
      vm::CellBuilder b;
      b.store_zeroes(2);  // split_depth=0, special=0
      if (code.not_null()) b.store_ones(1).store_ref(code);
      else b.store_zeroes(1);
      return b.store_zeroes(2).finalize();  // data=0, library=0
    };
    struct InitCase { const char *name; const char *orig; td::Ref<vm::Cell> code; bool ok; };
    for (const InitCase &ic : {
             InitCase{"init_state_deploy_ok", "uninit", tg_code, true},
             {"init_state_active_rejected", "active", tg_code, false},
             {"init_state_other_code_rejected", "uninit", other_code, false},
             {"init_state_no_code_ref_rejected", "uninit", {}, false},
         }) {
      SynthesisCase c(header_only_body(kTgWalletSendOneMessageInternal));
      c.tx.orig_status = ic.orig; c.tx.end_status = "active";
      c.external.opcode = 0x01020304; c.external.source = source;
      c.external.destination = destination;
      c.external.init_state = MsgContent{"init-hash", boc_base64(make_state_init(ic.code))};
      std::size_t fetches = 0;
      auto [ctx, res] = classify_leaf(c, std::nullopt, &fetches);
      const std::uint32_t want_op = ic.ok ? kTgWalletSendOneMessageInternal : 0x01020304u;
      check(std::string("wallet_request/") + ic.name,
            !res.failure && fetches == 1 && ctx.root->opcode == want_op &&
                data_opcode(ctx.root) == want_op &&
                (child_with_type(ctx.root, "gasless_request") != nullptr) == ic.ok);
    }
  }
  // JettonTransfer with a WalletTg tag in response_destination classifies cleanly with no marker.
  {
    const std::string sender = addr('1'), sjw = addr('2'), rjw = addr('3'), master = addr('4');
    TraceContext ctx;
    ctx.trace.trace_id = "jetton-transfer-wallet-tag-collision";
    Transaction *tx1 = add_tx(ctx, "jt1", 100, sjw, sender, sjw, 0x0f8a7ea5, 100000000,
                              jetton_transfer_body(1, kTgWalletSendOneMessageInternal));
    auto out = std::make_unique<Message>();
    out->msg_hash = "jt2-msg"; out->tx_hash = tx1->hash; out->tx_lt = 100; out->created_lt = 101;
    out->direction = "out"; out->source = sjw; out->destination = rjw; out->tx = tx1;
    tx1->messages.push_back(std::move(out));
    td::Ref<vm::Cell> it = vm::CellBuilder().store_long(0x178d4519, 32).store_long(7, 64)
                               .store_long(1, 4).store_long(1, 8).store_long(0b100, 3)
                               .store_long(0, 8).store_zeroes(258).store_long(0, 4).store_zeroes(1).finalize();
    add_tx(ctx, "jt2", 102, rjw, sjw, rjw, 0x178d4519, 50000000, it)->messages[0]->created_lt = 101;
    ctx.trace.interfaces[rjw] = Value::make_dict(
        {{"JettonWallet", Value::make_dict({{"address", Value::make_str(rjw)},
                                            {"owner", Value::make_str(addr('0'))},
                                            {"jetton", Value::make_str(master)}})}});
    ClassifyResult res = classify_real(ctx);
    bool has_jt = false, has_gasless = false;
    for (const ActionRow &row : res.action_rows) {
      has_jt |= row.block->btype == "jetton_transfer" && !row.block->failed;
      has_gasless |= row.block->btype == "gasless_request";
    }
    check("wallet_request/jetton_transfer_collision_safe", !res.failure && has_jt && !has_gasless);
  }
}

// An aborted ChangePublicKey external classifies through the real matcher table
// into no change_wallet_key action: only a successful rotation is one.
void test_aborted_external_change_key() {
  TraceContext ctx;
  ctx.trace.trace_id = "failed-change-key-trace";
  const std::string wallet = addr('B');
  add_tx(ctx, "failed-ck", 100, wallet, std::nullopt, wallet, 0x01020304, 0,
         header_only_body(kTgWalletChangePublicKeyExternal), /*aborted=*/true);
  ctx.trace.code_hashes[wallet] = Value::make_str(kTgWalletHashA);
  ClassifyResult result = classify_real(ctx);
  bool found = false;
  for (const ActionRow &row : result.action_rows) {
    found |= row.block != nullptr && row.block->btype == "change_wallet_key";
  }
  check("wallet_request/change_key/aborted_leaf_failed", ctx.root != nullptr && ctx.root->failed);
  check("wallet_request/change_key/recovered_opcode",
        ctx.root != nullptr && ctx.root->opcode == kTgWalletChangePublicKeyExternal);
  check("wallet_request/change_key/aborted_no_action", !found);
}

void test_ghost_grams_guard_and_jetton_owner_and_root_skip() {
  // Grams guard: 2^63 overflows int64 and is skipped; INT64_MAX survives with idx=1.
  {
    td::Ref<vm::Cell> overflow = payload_with_grams(0x11111111, std::uint64_t{1} << 63);
    td::Ref<vm::Cell> max_ok = payload_with_grams(
        0x22222222, static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()));
    SynthesisCase c(vm::CellBuilder().store_zeroes(512 + 96).store_ref(overflow).store_ref(max_ok).finalize());
    const std::string want_hash =
        td::base64_encode(td::Slice(td::base64_encode(max_ok->get_hash().as_slice()) + "1"));
    check("ghost_guards/grams_overflow_skipped_index_preserved",
          c.synthesize() == 1 && c.tree.root->children.size() == 1 &&
              c.tree.root->children[0]->msg->value == std::numeric_limits<std::int64_t>::max() &&
              c.tree.root->children[0]->msg->msg_hash == want_hash);
  }
  // fallback_jetton_transfer owner match / mismatch / missing, plus root ext-in exclusion.
  const std::string sender = addr('A'), wallet = addr('0'), foreign = addr('F'), master = addr('9');
  const td::Ref<vm::Cell> child_msg = payload_with_grams(0x0f8a7ea5, 10000000, jetton_transfer_body(42));
  const td::Ref<vm::Cell> root_body = jetton_transfer_body(7, std::nullopt, /*pad_bits=*/250, child_msg);
  for (const auto &[label, owner_opt, expect_asset] :
       std::vector<std::tuple<const char *, std::optional<std::string>, bool>>{
           {"owner_match", sender, true},
           {"owner_mismatch", foreign, false},
           {"owner_missing", std::nullopt, false},
       }) {
    TraceContext ctx;
    ctx.trace.trace_id = std::string("ghost-guards-") + label;
    add_tx(ctx, "ghost-guards", 100, sender, std::nullopt, sender, 0x0f8a7ea5, 0, root_body, /*aborted=*/true);
    Value::Fields jw{{"address", Value::make_str(wallet)}, {"jetton", Value::make_str(master)}};
    if (owner_opt) jw.emplace_back("owner", Value::make_str(*owner_opt));
    ctx.trace.interfaces[wallet] = Value::make_dict({{"JettonWallet", Value::make_dict(std::move(jw))}});
    fill_trace_aggregates(ctx.trace);
    ctx.tree = to_tree(ctx.trace);
    ctx.root = init_block(ctx.arena, ctx.tree.root);

    std::vector<CompiledMatcher> none;
    ClassifySetup empty_setup;
    FixtureLookupSource lookup(&ctx.trace.interfaces, &ctx.trace.code_hashes);
    ClassifyResult res = classify_trace(ctx, none, empty_setup, lookup);
    Action act;
    const bool ok = !res.failure && res.action_rows.size() == 1 &&
                    res.action_rows[0].block->btype == "jetton_transfer" &&
                    res.action_rows[0].block->is_ghost_block && res.action_rows[0].block->failed &&
                    build_action(res.action_rows[0], act) && !act.success &&
                    act.accounts == std::vector<std::string>{sender} &&
                    (expect_asset ? (act.asset.t == VType::Str && act.asset.str == master)
                                  : act.asset.is_null());
    check(std::string("ghost_guards/ghost_jetton_") + label, ok);
  }
  // Forced-ghost TON transfer must never get the uninit/no_gas display success override.
  {
    SynthesisCase c(send_one_body(payload_with_grams(0, 1000000)));
    c.tx.aborted = true;
    c.tx.end_status = "uninit";
    c.tx.skipped_reason = "no_gas";
    const std::size_t n = c.synthesize();
    BlockArena arena;
    Block *root = init_block(arena, c.tree.root);
    Block *ghost = (n == 1 && root->next_blocks.size() == 1) ? root->next_blocks.front() : nullptr;
    Action act;
    check("display_success/ghost_ton_transfer_stays_failed",
          ghost != nullptr && ghost->btype == "ton_transfer" && ghost->is_ghost_block &&
              ghost->failed && build_action(ghost, act) && !act.success);
  }
}

}  // namespace

int run_ghost_external_test() {
  g_fail = 0;
  test_send_one();
  test_bulk_chunk_order_and_validated_count();
  test_v5r1_action_cap();
  test_no_payload_requests_and_malformed_bodies();
  test_opcode_recovery_and_gasless_markers();
  test_aborted_external_change_key();
  test_ghost_grams_guard_and_jetton_owner_and_root_skip();
  std::printf("GHOST-EXTERNAL-TEST %s\n", g_fail == 0 ? "ALL PASS" : "FAILURES");
  return g_fail == 0 ? 0 : 1;
}

}  // namespace mch
