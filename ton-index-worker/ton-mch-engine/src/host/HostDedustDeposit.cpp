// Final reconstructs label roles via previous_block / children_blocks
// navigation and returns Null to reject. Partial is the topup-child guard.
// Any parse/nav failure is a Null reject (intentional).
#include "host/HostImpls.h"

#include "host/BlockViews.h"
#include "host/DexPton.h"
#include "host/DexRecords.h"
#include "host/HostAdapter.h"
#include "host/HostCommon.h"

#include "BlockTree.h"
#include "BuildRuntime.h"
#include "ExprRuntime.h"
#include "MsgParse.h"
#include "btypes_gen.h"
#include "parse/PSlice.h"

#include "vm/cellslice.h"

#include <algorithm>
#include <cstdint>
#include <exception>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace mch {

namespace {

constexpr std::uint32_t kJettonTransfer = 0x0f8a7ea5;
constexpr std::uint32_t kJettonInternalTransfer = 0x178d4519;
constexpr std::uint32_t kJettonNotify = 0x7362d09c;
constexpr std::uint32_t kDepositTONToVault = 0xd55e4686;
constexpr std::uint32_t kTopUp = 0x54240fe5;
constexpr std::uint32_t kDepositLiquidityToPool = 0xb56b9598;
constexpr std::uint32_t kReturnExcessFromVault = 0x6b0b787f;
constexpr std::uint32_t kDedustPayout = 0x474f86cf;
constexpr std::uint32_t kRejection = 0xe1a36cd4;

struct Leg {
  const Block *deposit{nullptr};       // vault-facing call the cores parse
  std::vector<const Block *> jt_calls; // raw user JettonTransfer calls
  bool jt_none{false};                 // jt_calls must come from consumed
};

Leg resolve_leg(const Block *leg) {
  Leg out;
  if (is_call_op(leg, kDepositTONToVault)) {
    out.deposit = leg;
    return out;  // jt_calls = []
  }
  if (leg != nullptr && leg->btype == mch::btype::kJettonTransfer) {
    out.deposit = first_call(leg->children_blocks, kJettonNotify);
    for (const Block *b : leg->children_blocks) {
      if (is_call_op(b, kJettonTransfer)) {
        out.jt_calls.push_back(b);
      }
    }
    return out;
  }
  out.deposit = leg;
  out.jt_none = true;
  return out;
}

// DedustDepositLiquidityToPool(body): owner_addr, asset0, asset0_amount,
// asset1, asset1_amount. proof + field4 are refs (in order).
struct PoolDeposit {
  Value owner;
  Value asset0, asset1;
  td::RefInt256 asset0_amount, asset1_amount;
};
td::Result<PoolDeposit> parse_pool_deposit(const td::Ref<vm::Cell> &body) {
  TRY_RESULT(v, parse_message_body("DedustDepositLiquidityToPool", body));
  const Value *field4_cell = v.field("field4");
  const Value *field4 = field4_cell != nullptr ? field4_cell->field("ref") : nullptr;
  if (field4 == nullptr) {
    return td::Status::Error("pool deposit: field4.ref missing");
  }
  const Value *asset0 = field4->field("asset0");
  const Value *asset1 = field4->field("asset1");
  if (asset0 == nullptr || asset1 == nullptr) {
    return td::Status::Error("pool deposit: asset missing");
  }
  EvalResult converted0 = rt_builtin_asset_of(*asset0);
  EvalResult converted1 = rt_builtin_asset_of(*asset1);
  if (converted0.faulted || converted1.faulted) {
    return td::Status::Error(converted0.faulted ? converted0.message : converted1.message);
  }
  PoolDeposit pd;
  pd.owner = *v.field("owner");
  pd.asset0 = std::move(converted0.value);
  pd.asset0_amount = field4->field("asset0_amount")->num;
  pd.asset1 = std::move(converted1.value);
  pd.asset1_amount = field4->field("asset1_amount")->num;
  return pd;
}

}  // namespace

EvalResult dedust_deposit_final_data(BuildEnv &env, const std::vector<Value> &args) {
  auto decoded = decode_consumed_or_none(args);
  if (!decoded) {
    return rt_ok(Value::null());
  }
  std::vector<const Block *> consumed = std::move(decoded->blocks);
  const Block *block = consumed.front();

  // anchor <- topup <- ask <- deposit leg (null on any missing link -> Null reject).
  const Block *p1 = block->previous_block;
  const Block *p2 = p1 != nullptr ? p1->previous_block : nullptr;
  const Block *leg = p2 != nullptr ? p2->previous_block : nullptr;
  if (leg == nullptr) {
    return rt_ok(Value::null());
  }
  Leg lg = resolve_leg(leg);
  std::vector<const Block *> jt_calls = lg.jt_calls;
  if (lg.jt_none) {
    jt_calls.clear();
    for (const Block *b : consumed) {
      if (is_call_op(b, kJettonTransfer)) {
        jt_calls.push_back(b);
      }
    }
  }

  // lp_transfer / rejection: consumed[1:] whose previous_block is the anchor.
  const Block *lp_transfer = nullptr;
  const Block *rejection = nullptr;
  for (std::size_t i = 1; i < consumed.size(); i++) {
    const Block *b = consumed[i];
    if (lp_transfer == nullptr && is_call_op(b, kJettonInternalTransfer) &&
        b->previous_block == block) {
      lp_transfer = b;
    }
    if (rejection == nullptr && is_call_op(b, kRejection) && b->previous_block == block) {
      rejection = b;
    }
  }
  // Both TON and jetton excess legs hang off a DedustReturnExcessFromVault:
  // TON excess is a DedustPayout child, jetton excess is a jetton_transfer child.
  std::vector<const Block *> returns;
  for (const Block *b : consumed) {
    if (is_call_op(b, kReturnExcessFromVault)) {
      returns.push_back(b);
    }
  }
  auto in_returns = [&](const Block *p) {
    return std::find(returns.begin(), returns.end(), p) != returns.end();
  };
  std::vector<const Block *> ton_excesses;
  std::vector<const Block *> jetton_excesses;
  for (const Block *b : consumed) {
    if (is_call_op(b, kDedustPayout) && in_returns(b->previous_block)) {
      ton_excesses.push_back(b);
    }
    if (b->btype == mch::btype::kJettonTransfer && in_returns(b->previous_block)) {
      jetton_excesses.push_back(b);
    }
  }

  auto r_anchor_body = block_body(block);
  if (r_anchor_body.is_error()) {
    return rt_ok(Value::null());
  }
  auto r_pd = parse_pool_deposit(r_anchor_body.move_as_ok());
  if (r_pd.is_error()) {
    return rt_ok(Value::null());
  }
  PoolDeposit pd = r_pd.move_as_ok();
  Value sender = pd.owner;
  const Message *anchor_msg = block_msg(block);
  Value deposit_contract = account_from_opt(anchor_msg != nullptr ? anchor_msg->source
                                                                  : std::nullopt);

  Value lpool;
  Value lp_tokens;
  if (lp_transfer != nullptr) {
    auto r_body = block_body(lp_transfer);
    if (r_body.is_error()) {
      return rt_ok(Value::null());
    }
    auto r = parse_message_body("JettonInternalTransfer", r_body.ok());
    if (r.is_error()) {
      return rt_ok(Value::null());
    }
    const Value *amt = r.ok().field("amount");
    lpool = account_from_opt(anchor_msg != nullptr ? anchor_msg->destination : std::nullopt);
    lp_tokens = amt != nullptr ? to_amount(*amt) : Value::make_amount_none();
  } else if (rejection != nullptr) {
    const Message *rm = block_msg(rejection);
    lpool = account_from_opt(rm != nullptr ? rm->source : std::nullopt);
    lp_tokens = Value::null();
  } else {
    return rt_ok(Value::null());  // unrecognized outcome -> Null reject
  }

  // actual asset/amount from the deposit leg head.
  Value actual_asset = Value::make_asset_ton();
  Value actual_amount = Value::make_amount_none();
  if (is_call_op(lg.deposit, kDepositTONToVault)) {
    auto r_body = block_body(lg.deposit);
    if (r_body.is_error()) {
      return rt_ok(Value::null());
    }
    auto r_ctx = open_body(r_body.ok());
    if (r_ctx.is_error()) {
      return rt_ok(Value::null());
    }
    auto ctx = r_ctx.move_as_ok();
    auto &cs = ctx.cs;
    if (!cs.have(32 + 64) || !cs.advance(32 + 64)) {
      return rt_ok(Value::null());
    }
    auto r_amt = load_var_uint16(cs);
    if (r_amt.is_error()) {
      return rt_ok(Value::null());
    }
    actual_amount = Value::make_amount(r_amt.move_as_ok());
  } else {
    if (lg.deposit == nullptr) {
      return rt_ok(Value::null());  // missing deposit -> Null reject
    }
    auto r_body = block_body(lg.deposit);
    if (r_body.is_error()) {
      return rt_ok(Value::null());
    }
    auto r = parse_message_body("JettonNotify", r_body.ok());
    if (r.is_error()) {
      return rt_ok(Value::null());
    }
    const Value *ja = r.ok().field("jetton_amount");
    actual_amount = ja != nullptr ? to_amount(*ja) : Value::make_amount_none();
    const Message *dm = block_msg(lg.deposit);
    if (dm == nullptr || !dm->source) {
      return rt_ok(Value::null());
    }
    Value jw = env.lookups->get("jetton_wallet", std::vector<Value>{Value::make_str(*dm->source)});
    auto master = wallet_jetton_master_str(jw);
    if (!master) {
      return rt_ok(Value::null());  // wallet with no jetton master -> Null reject
    }
    actual_asset = Value::make_asset_jetton(*master);
  }

  // user_jetton_wallet_0: the jetton deposit whose wallet's jetton == actual_asset.
  Value user_jw_0 = Value::make_account_none();
  Value user_jw_1 = Value::make_account_none();  // never resolvable
  std::string actual_master = actual_asset.t == VType::Asset && !actual_asset.is_ton
                                  ? actual_asset.str
                                  : std::string{};
  for (const Block *jdep : jt_calls) {
    const Message *jm = block_msg(jdep);
    if (jm == nullptr || !jm->source) {
      continue;
    }
    // Keep only transfers whose source equals sender.
    Value jsrc = account_from_opt(jm->source);
    if (sender.t != VType::Account || sender.addr_none || jsrc.t != VType::Account ||
        jsrc.addr_none || !same_account(jsrc, sender)) {
      continue;
    }
    if (!jm->destination) {
      continue;
    }
    Value jw = env.lookups->get("jetton_wallet",
                                std::vector<Value>{Value::make_str(*jm->destination)});
    auto jw_master = wallet_jetton_master_str(jw);
    if (!jw_master) {
      continue;
    }
    if (!actual_master.empty() && *jw_master == actual_master) {
      user_jw_0 = account_from_opt(*jm->destination);
    }
  }

  // vault_excesses: TON excesses first, then jetton excesses whose receiver
  // equals sender, each as (asset, amount) from the leg's data.
  std::vector<Value> excesses;
  for (const Block *te : ton_excesses) {
    const Message *tm = block_msg(te);
    if (tm == nullptr) {
      continue;
    }
    Value dst = account_from_opt(tm->destination);
    if (dst.t == VType::Account && !dst.addr_none && sender.t == VType::Account &&
        !sender.addr_none && same_account(dst, sender)) {
      Value amt = msg_value_amount(tm);
      excesses.push_back(excess_pair(Value::make_asset_ton(), std::move(amt)));
    }
  }
  for (const Block *je : jetton_excesses) {
    Value recv = data_field(je, "receiver");
    if (recv.t == VType::Account && !recv.addr_none && sender.t == VType::Account &&
        !sender.addr_none && same_account(recv, sender)) {
      excesses.push_back(excess_pair(data_field(je, "asset"), data_field(je, "amount")));
    }
  }

  bool success = !lp_tokens.is_null();
  // DedustDepositLiquidityToPool carries the escrow's get_balances offered to the pool in pool asset order.
  const bool in_slot_2 = !pp_eq(actual_asset, pd.asset0) && pp_eq(actual_asset, pd.asset1);
  Value::Fields d;
  d.emplace_back("sender", sender);
  d.emplace_back("pool_address", std::move(lpool));
  d.emplace_back("deposit_contract", std::move(deposit_contract));
  d.emplace_back("lp_tokens_minted", lp_tokens);
  d.emplace_back("asset_1", in_slot_2 ? Value::null() : actual_asset);
  d.emplace_back("asset_2", in_slot_2 ? actual_asset : Value::null());
  d.emplace_back("amount_1", in_slot_2 ? Value::null() : actual_amount);
  d.emplace_back("amount_2", in_slot_2 ? actual_amount : Value::null());
  d.emplace_back("target_asset_1", pd.asset0);
  d.emplace_back("target_amount_1", amount_or_zero(pd.asset0_amount));
  d.emplace_back("target_asset_2", pd.asset1);
  d.emplace_back("target_amount_2", amount_or_zero(pd.asset1_amount));
  d.emplace_back("user_jetton_wallet_1", in_slot_2 ? user_jw_1 : user_jw_0);
  d.emplace_back("user_jetton_wallet_2", in_slot_2 ? user_jw_0 : user_jw_1);
  d.emplace_back("vault_excesses", Value::make_list(std::move(excesses)));
  d.emplace_back("success", Value::make_bool(success));
  return rt_ok(Value::make_obj(std::move(d)));
}

EvalResult dedust_deposit_partial_data(BuildEnv &env, const std::vector<Value> &args) {
  (void)env;
  auto decoded = decode_consumed_or_none(args);
  if (!decoded) {
    return rt_ok(Value::null());
  }
  std::vector<const Block *> consumed = std::move(decoded->blocks);
  // Guard: final-deposit opcodes after the topup reject.
  const Block *topup = first_call(consumed, kTopUp);
  if (topup == nullptr) {
    return rt_ok(Value::null());
  }
  for (const Block *n : topup->next_blocks) {
    if (is_call_op(n, kDepositLiquidityToPool) || is_call_op(n, kRejection)) {
      return rt_ok(Value::null());  // Unexpected call contract after deposit top up
    }
    if (is_call_op(n, kReturnExcessFromVault)) {
      const Message *m = block_msg(n);
      if (m != nullptr && m->direction == "in") {
        return rt_ok(Value::null());  // Immediate refund from busy escrow is not an open partial
      }
    }
  }
  return rt_ok(Value::make_obj({}));
}

// Pair partial and final DeDust liquidity blocks after the matcher walk.

namespace {

// Sort children by trace-derived keys, using the pointer only as a total-order
// tiebreaker, then remove duplicate block references.
void sort_unique_children(std::vector<Block *> &children_blocks) {
  std::sort(children_blocks.begin(), children_blocks.end(),
            [](const Block *a, const Block *b) {
              if (a->min_lt != b->min_lt) return a->min_lt < b->min_lt;
              if (a->btype != b->btype) return a->btype < b->btype;
              std::string ha = a->anchor_tx_hash(), hb = b->anchor_tx_hash();
              if (ha != hb) return ha < hb;
              return a < b;
            });
  children_blocks.erase(std::unique(children_blocks.begin(), children_blocks.end()),
                        children_blocks.end());
}

void absorb(std::vector<Block *> &blocks, std::set<Block *> &removed,
            Block *into, Block *from) {
  blocks.erase(std::remove(blocks.begin(), blocks.end(), from), blocks.end());
  removed.insert(from);
  into->event_nodes.insert(into->event_nodes.end(), from->event_nodes.begin(),
                           from->event_nodes.end());
  into->children_blocks.insert(into->children_blocks.end(), from->children_blocks.begin(),
                               from->children_blocks.end());
  sort_unique_children(into->children_blocks);
  into->calculate_min_max_lt();
}

// Merge the partial (first) + final deposit records. Consistency failures
// leave this pair unmerged without affecting other actions (do not fail the
// whole trace).
Value combine_deposits(const Value &first, const Value &final_d) {
  Value tf1 = pp_field(first, "target_asset_1"), tf2 = pp_field(first, "target_asset_2");
  Value tg1 = pp_field(final_d, "target_asset_1"), tg2 = pp_field(final_d, "target_asset_2");
  bool same = (pp_eq(tf1, tg1) && pp_eq(tf2, tg2)) || (pp_eq(tf1, tg2) && pp_eq(tf2, tg1));
  if (!same) throw std::runtime_error("combine_deposits: target assets mismatch");

  struct Tup { Value asset, amount, wallet; };
  std::vector<Tup> tuples;
  auto scan = [&](const Value &d, bool merge) {
    for (int i = 1; i <= 2; i++) {
      std::string si = std::to_string(i);
      Value asset = pp_field(d, "asset_" + si);
      if (asset.is_null()) continue;
      Value amount = pp_field(d, "amount_" + si);
      Value wallet = pp_field(d, "user_jetton_wallet_" + si);
      if (merge) {
        int idx = -1;
        for (std::size_t j = 0; j < tuples.size(); j++) {
          if (pp_eq(tuples[j].asset, asset)) { idx = static_cast<int>(j); break; }
        }
        if (idx >= 0) {
          if (!pp_eq(tuples[idx].wallet, wallet)) {
            throw std::runtime_error("combine_deposits: user wallet mismatch");
          }
          EvalResult s = rt_add(tuples[idx].amount, amount);
          if (s.faulted) throw std::runtime_error("combine_deposits: amount add faulted");
          tuples[idx].amount = s.value;
          if (!wallet.is_null()) tuples[idx].wallet = wallet;
          continue;
        }
      }
      tuples.push_back({asset, amount, wallet});
    }
  };
  scan(first, false);
  scan(final_d, true);

  if (tuples.size() != 2) throw std::runtime_error("combine_deposits: expected 2 unique assets");
  bool ut = (pp_eq(tuples[0].asset, tf1) && pp_eq(tuples[1].asset, tf2)) ||
            (pp_eq(tuples[0].asset, tf2) && pp_eq(tuples[1].asset, tf1));
  if (!ut) throw std::runtime_error("combine_deposits: assets don't match target");

  Value::Fields out;
  if (final_d.fields) out = *final_d.fields;
  for (int i = 0; i < 2; i++) {
    std::string si = std::to_string(i + 1);
    set_field(out, "asset_" + si, tuples[i].asset);
    set_field(out, "amount_" + si, tuples[i].amount);
    set_field(out, "user_jetton_wallet_" + si, tuples[i].wallet);
  }
  Value ta1 = pp_field(final_d, "target_amount_1"), ta2 = pp_field(final_d, "target_amount_2");
  const bool match_tg1 = pp_eq(tuples[0].asset, tg1);
  set_field(out, "target_asset_1", tuples[0].asset);
  set_field(out, "target_amount_1", match_tg1 ? ta1 : ta2);
  set_field(out, "target_asset_2", tuples[1].asset);
  set_field(out, "target_amount_2", match_tg1 ? ta2 : ta1);
  return Value::make_dict(std::move(out));
}

std::string account_key(const Value &c) {
  return c.t == VType::Account ? (c.addr_none ? std::string("addr_none") : c.str) : c.describe();
}

std::string deposit_contract_key(const Block *b) {
  return account_key(pp_field(b->data, "deposit_contract"));
}

std::string v2_deposit_key(const Block *b) {
  return account_key(pp_field(b->data, "pool")) + "|" + deposit_contract_key(b);
}

}  // namespace

void post_process_dedust_liquidity(std::vector<Block *> &blocks, std::set<Block *> &removed) {
  std::vector<Block *> firsts;
  std::map<std::string, int> used;
  std::map<std::string, Block *> final_by_key;
  for (Block *b : blocks) {
    if (b->btype == mch::btype::kDedustDepositLiquidityPartial) {
      firsts.push_back(b);
      used[deposit_contract_key(b)]++;
    } else if (b->btype == mch::btype::kDedustDepositLiquidity) {
      final_by_key.emplace(deposit_contract_key(b), b);
      used[deposit_contract_key(b)]++;
    }
  }
  for (Block *first : firsts) {
    const std::string key = deposit_contract_key(first);
    if (used.at(key) > 2) continue;
    auto it = final_by_key.find(key);
    Block *final_b = (it != final_by_key.end()) ? it->second : nullptr;
    if (final_b == nullptr) continue;
    Value merged;
    try {
      merged = combine_deposits(first->data, final_b->data);
    } catch (const std::exception &) {
      continue;  // Leave only this pair unmerged; other actions remain.
    }
    final_b->data = std::move(merged);
    absorb(blocks, removed, final_b, first);
  }
}

// Pair V2 partial and final deposits by (pool, escrow). Fill missing asset,
// sender wallet, and amount fields on matching asset slots without overwriting
// event/Join amounts, then absorb the partial.
void post_process_dedust_v2_liquidity(std::vector<Block *> &blocks,
                                      std::set<Block *> &removed) {
  std::vector<Block *> partials, finals;
  std::map<std::string, int> used;
  std::map<std::string, Block *> partial_by_key;
  for (Block *b : blocks) {
    if (b->btype == mch::btype::kDedustV2DepositLiquidityPartial) {
      partials.push_back(b);
      const std::string key = v2_deposit_key(b);
      partial_by_key.emplace(key, b);
      used[key]++;
    } else if (b->btype == mch::btype::kDedustV2DepositLiquidity) {
      finals.push_back(b);
      used[v2_deposit_key(b)]++;
    }
  }
  if (partials.empty()) return;
  for (Block *final_b : finals) {
    const std::string key = v2_deposit_key(final_b);
    if (used.at(key) > 2) continue;
    auto it = partial_by_key.find(key);
    if (it == partial_by_key.end()) continue;
    Block *partial = it->second;
    partial_by_key.erase(it);

    Value::Fields out;
    if (final_b->data.fields) out = *final_b->data.fields;
    for (int i = 1; i <= 2; i++) {
      const std::string si = std::to_string(i);
      Value partial_asset = pp_field(partial->data, "asset_" + si);
      if (partial_asset.is_null()) continue;
      Value final_asset = pp_field(final_b->data, "asset_" + si);
      if (!final_asset.is_null() && !pp_eq(final_asset, partial_asset)) continue;
      if (final_asset.is_null()) {
        set_field(out, "asset_" + si, std::move(partial_asset));
      }
      if (pp_field(final_b->data, "sender_wallet_" + si).is_null()) {
        Value partial_wallet = pp_field(partial->data, "sender_wallet_" + si);
        if (!partial_wallet.is_null()) {
          set_field(out, "sender_wallet_" + si, std::move(partial_wallet));
        }
      }
      if (pp_field(final_b->data, "amount_" + si).is_null()) {
        set_field(out, "amount_" + si, pp_field(partial->data, "amount_" + si));
      }
    }
    final_b->data = Value::make_dict(std::move(out));
    // Extend event_nodes without appending initiating_event_node or
    // deduplicating. Keep aligned with the V1 pass: both feed action account
    // and transaction-hash derivation.
    absorb(blocks, removed, final_b, partial);
  }
}
}  // namespace mch
