#include "ExprRuntime.h"

#include "BlockTree.h"
#include "parse/PSlice.h"

#include "td/utils/base64.h"
#include "td/utils/misc.h"
#include "vm/boc.h"
#include "vm/cellslice.h"
#include "vm/excno.hpp"

#include <algorithm>
#include <cctype>

namespace mch {

namespace {

// Render MsgParse's "extern:<len>:<hex>" address as "len;hex".
Value extern_address_string(const std::string &s) {
  static const std::string kPrefix = "extern:";
  if (s.compare(0, kPrefix.size(), kPrefix) != 0) {
    return Value::null();
  }
  auto sep = s.find(':', kPrefix.size());
  if (sep == std::string::npos) {
    return Value::null();
  }
  std::string out = s.substr(kPrefix.size());
  out[sep - kPrefix.size()] = ';';
  return Value::make_str(std::move(out));
}

// Render the ABI addr_extern cell directly, including widths above RefInt256.
Value extern_address_object(const Value &v) {
  const Value *bits = v.field("bits");
  const Value *value = v.field("value");
  if (v.t != VType::Obj || bits == nullptr || bits->t != VType::Int || bits->num.is_null() ||
      bits->num->sgn() < 0 || td::cmp(bits->num, td::make_refint(511)) > 0 || value == nullptr ||
      value->t != VType::Cell || value->cell.is_null()) {
    return Value::null();
  }

  int len = static_cast<int>(bits->num->to_long());
  vm::CellSlice cs;
  try {
    cs = vm::load_cell_slice(value->cell);
  } catch (const vm::VmError &) {
    return Value::null();
  } catch (const vm::VmVirtError &) {
    return Value::null();
  }
  if (cs.size() != static_cast<unsigned>(len) || cs.size_refs() != 0) {
    return Value::null();
  }

  static const char kHexDigits[] = "0123456789abcdef";
  std::string hex;
  hex.reserve(static_cast<std::size_t>(len) / 4 + 1);
  int head = len % 4;
  if (head != 0) {
    hex.push_back(kHexDigits[cs.fetch_ulong(head)]);
  }
  for (int rem = len - head; rem > 0; rem -= 4) {
    hex.push_back(kHexDigits[cs.fetch_ulong(4)]);
  }
  std::size_t first = hex.find_first_not_of('0');
  hex = first == std::string::npos ? std::string("0") : hex.substr(first);
  return Value::make_str(std::to_string(len) + ";" + hex);
}

// Present Amount with a null value inside. Float-backed Amounts cannot be
// constructed, so a null `num` is unambiguous.
bool amount_none(const Value &v) {
  return v.t == VType::Amount && v.num.is_null();
}

std::string to_lower(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return s;
}

// Integer carrier for Int and Amount; nullptr otherwise.
const td::RefInt256 *num_of(const Value &v) {
  return (v.t == VType::Int || v.t == VType::Amount) ? &v.num : nullptr;
}

bool asset_eq(const Value &l, const Value &r) {
  if (l.is_ton != r.is_ton || l.has_jetton != r.has_jetton) {
    return false;
  }
  return !l.has_jetton || l.str == r.str;
}

// Asset == string: case-insensitive compare of the jetton master's raw string.
// A TON asset has no jetton master, so it equals no string.
bool asset_eq_str(const Value &asset, const std::string &s) {
  return asset.has_jetton && to_lower(asset.str) == to_lower(s);
}

bool account_eq(const Value &l, const Value &r) {
  if (l.addr_none || r.addr_none) {
    return l.addr_none && r.addr_none;
  }
  return l.str == r.str;
}

bool account_eq_str(const Value &acc, const std::string &s) {
  if (acc.addr_none) {
    return false;
  }
  auto norm = normalize_raw_address(s);
  return norm.has_value() && acc.str == *norm;
}

// Language `==` semantics differ from the harness comparator `structural_equal`.
bool container_eq(const Value &l, const Value &r);

// Structural `==` on two values (including null at any nesting depth).
bool raw_eq(const Value &l, const Value &r) {
  if (rt_is_null(l) || rt_is_null(r)) {
    return rt_is_null(l) && rt_is_null(r);
  }
  if (amount_none(l) || amount_none(r)) {
    // Amount-none == Amount-none; != anything else.
    return amount_none(l) && amount_none(r);
  }
  if (l.t == VType::Block || r.t == VType::Block) {
    return l.t == VType::Block && r.t == VType::Block && l.block == r.block;
  }
  const td::RefInt256 *ln = num_of(l);
  const td::RefInt256 *rn = num_of(r);
  if (ln != nullptr && rn != nullptr) {
    return cmp(*ln, *rn) == 0;
  }
  if (l.t == VType::Str && r.t == VType::Str) {
    return l.str == r.str;
  }
  if (l.t == VType::Bool && r.t == VType::Bool) {
    return l.boolean == r.boolean;
  }
  if (l.t == VType::Bytes && r.t == VType::Bytes) {
    return l.str == r.str;
  }
  if (l.t == VType::Asset && r.t == VType::Asset) {
    return asset_eq(l, r);
  }
  if (l.t == VType::Asset && r.t == VType::Str) {
    return asset_eq_str(l, r.str);
  }
  if (l.t == VType::Str && r.t == VType::Asset) {
    return asset_eq_str(r, l.str);
  }
  if (l.t == VType::Account && r.t == VType::Account) {
    return account_eq(l, r);
  }
  if (l.t == VType::Account && r.t == VType::Str) {
    return account_eq_str(l, r.str);
  }
  if (l.t == VType::Str && r.t == VType::Account) {
    return account_eq_str(r, l.str);
  }
  return container_eq(l, r);
}

// Symmetric `==` on containers, recursing through raw_eq. List: same length,
// element-wise. Dict/Obj: same map kind + exact key-set + per-key equal.
// Cell: root-hash equal. Any other/mismatched pairing is unequal.
bool container_eq(const Value &l, const Value &r) {
  if (l.t == VType::List && r.t == VType::List) {
    const auto &xs = *l.items;
    const auto &ys = *r.items;
    if (xs.size() != ys.size()) return false;
    for (std::size_t i = 0; i < xs.size(); i++) {
      if (!raw_eq(xs[i], ys[i])) return false;
    }
    return true;
  }
  if ((l.t == VType::Dict || l.t == VType::Obj) && l.t == r.t) {
    if (!l.fields || !r.fields || l.fields->size() != r.fields->size()) return false;
    for (const auto &kv : *l.fields) {
      const Value *rv = r.field(kv.first);
      if (rv == nullptr || !raw_eq(kv.second, *rv)) return false;
    }
    return true;
  }
  if (l.t == VType::Cell && r.t == VType::Cell) {
    if (l.cell.is_null() || r.cell.is_null()) return l.cell.is_null() && r.cell.is_null();
    return l.cell->get_hash() == r.cell->get_hash();
  }
  return false;
}

EvalResult eq_result(const Value &l, const Value &r, bool want_eq) {
  bool eq = raw_eq(l, r);
  return rt_ok(Value::make_bool(want_eq ? eq : !eq));
}

// Ordered comparison: null on either side -> false; Int/Int and Str/Str
// orderable, everything else faults. `sense` picks the operator from cmp().
EvalResult ord_result(const Value &l, const Value &r, const char *op) {
  if (rt_is_null(l) || rt_is_null(r)) {
    return rt_ok(Value::make_bool(false));
  }
  int c;
  // Int/Int and Str/Str only. Ordering an Amount is a fault.
  if (l.t == VType::Int && r.t == VType::Int) {
    c = cmp(l.num, r.num);
  } else if (l.t == VType::Str && r.t == VType::Str) {
    c = l.str.compare(r.str);
  } else {
    return rt_fault("cannot order " + l.describe() + " and " + r.describe());
  }
  bool res = op[0] == '<' ? (op[1] == '=' ? c <= 0 : c < 0) : (op[1] == '=' ? c >= 0 : c > 0);
  return rt_ok(Value::make_bool(res));
}

// Integer arithmetic coercion: Amount/Int -> its value, else fault.
// Amount-none faults here (containable) rather than crashing matching.
bool coerce_int(const Value &v, td::RefInt256 &out, std::string &err) {
  if (amount_none(v)) {
    err = "arithmetic operand is Amount(None)";
    return false;
  }
  if (v.t == VType::Amount || v.t == VType::Int) {
    out = v.num;
    return true;
  }
  err = "arithmetic operand must be an integer or Amount, got " + v.describe();
  return false;
}

EvalResult arith(const Value &l, const Value &r, char op) {
  if (rt_is_null(l) || rt_is_null(r)) {
    return rt_ok(Value::null());
  }
  td::RefInt256 a, b;
  std::string err;
  if (!coerce_int(l, a, err) || !coerce_int(r, b, err)) {
    return rt_fault(err);
  }
  if (op == '+') return rt_ok(Value::make_int(a + b));
  if (op == '-') return rt_ok(Value::make_int(a - b));
  return rt_ok(Value::make_int(a * b));
}

}  // namespace

EvalResult rt_fault(const std::string &msg) { return EvalResult{true, Value::null(), msg}; }

EvalResult rt_name(const Env &env, const std::string &id) {
  auto it = env.find(id);
  if (it == env.end()) {
    return rt_fault("name '" + id + "' is not bound");
  }
  return rt_ok(it->second);
}

namespace {

// Block `.msg` envelope as an Obj. Field set is the subset the trace loader
// decodes; a field the loader does not carry (e.g. fwd_fee) faults. Keep
// where_exprs to the envelope set below.
Value msg_envelope(const Message *m) {
  auto opt_str = [](const std::optional<std::string> &s) {
    return s ? Value::make_str(*s) : Value::null();
  };
  auto opt_int = [](const std::optional<std::int64_t> &n) {
    return n ? Value::make_int64(*n) : Value::null();
  };
  Value::Fields tx_fields;
  if (m->tx != nullptr) {
    tx_fields = {
        {"hash", Value::make_str(m->tx->hash)},
        {"lt", Value::make_int64(m->tx->lt)},
        {"now", Value::make_int64(m->tx->now)},
        {"account", Value::make_str(m->tx->account)},
        {"aborted", Value::make_bool(m->tx->aborted)},
        {"orig_status", Value::make_str(m->tx->orig_status)},
        {"end_status", Value::make_str(m->tx->end_status)},
        {"state_hash_before", m->tx->state_hash_before.empty() ? Value::null()
                                                               : Value::make_str(m->tx->state_hash_before)},
        {"compute_exit_code", opt_int(m->tx->compute_exit_code)},
        {"network_global_id", opt_int(m->tx->network_global_id)},
    };
  }
  Value::Fields fs = {
      {"msg_hash", Value::make_str(m->msg_hash)},
      {"tx_hash", Value::make_str(m->tx_hash)},
      {"tx_lt", Value::make_int64(m->tx_lt)},
      {"direction", Value::make_str(m->direction)},
      {"source", opt_str(m->source)},
      {"destination", opt_str(m->destination)},
      {"value", opt_int(m->value)},
      {"opcode", opt_int(m->opcode)},  // SIGNED, as stored (envelope != block data)
      {"created_lt", opt_int(m->created_lt)},
      {"created_at", opt_int(m->created_at)},
      {"bounce", m->bounce ? Value::make_bool(*m->bounce) : Value::null()},
      {"bounced", Value::make_bool(m->bounced)},
      {"transaction", m->tx != nullptr ? Value::make_obj(std::move(tx_fields)) : Value::null()},
  };
  return Value::make_obj(std::move(fs));
}

// Outgoing-message record: envelope scalars plus body_hash, no transaction.
Value out_message_record(const Message &m) {
  auto opt_str = [](const std::optional<std::string> &s) {
    return s ? Value::make_str(*s) : Value::null();
  };
  auto opt_int = [](const std::optional<std::int64_t> &n) {
    return n ? Value::make_int64(*n) : Value::null();
  };
  Value body_hash = Value::null();
  if (m.content && !m.content->body.empty() && !m.content->hash.empty()) {
    auto r_raw = td::base64_decode(td::Slice(m.content->hash));
    if (r_raw.is_ok()) {
      body_hash = Value::make_bytes(r_raw.move_as_ok());
    }
  }
  Value::Fields fs = {
      {"source", opt_str(m.source)},
      {"destination", opt_str(m.destination)},
      {"value", opt_int(m.value)},
      {"opcode", opt_int(m.opcode)},
      {"created_lt", opt_int(m.created_lt)},
      {"created_at", opt_int(m.created_at)},
      {"bounce", m.bounce ? Value::make_bool(*m.bounce) : Value::null()},
      {"bounced", Value::make_bool(m.bounced)},
      {"msg_hash", Value::make_str(m.msg_hash)},
      {"direction", Value::make_str(m.direction)},
      {"body_hash", std::move(body_hash)},
  };
  return Value::make_obj(std::move(fs));
}


// Only msg/body/data/failed/broken/btype are defined; `body` always faults
// in a where context (no prior parse).
EvalResult block_access(const Block *b, const std::string &field) {
  if (field == "msg") {
    if (b->event_nodes.empty()) {
      return rt_fault("block has no message envelope");
    }
    const Message *m = b->event_nodes.front()->msg;
    if (m == nullptr) {
      return rt_ok(Value::null());  // message missing -> null propagates
    }
    return rt_ok(msg_envelope(m));
  }
  if (field == "body") {
    return rt_fault("`.body` accessed on a capture that was not `parse`d");
  }
  if (field == "data") {
    return rt_ok(b->data);
  }
  if (field == "failed") {
    return rt_ok(Value::make_bool(b->failed));
  }
  if (field == "broken") {
    return rt_ok(Value::make_bool(b->broken));
  }
  if (field == "btype") {
    return rt_ok(Value::make_str(b->btype));
  }
  return rt_fault("unknown block accessor '" + field +
                  "' (expected msg/body/data/failed/broken/btype)");
}

}  // namespace

EvalResult rt_access(const Value &obj, const std::string &field) {
  if (rt_is_null(obj)) {
    return rt_ok(Value::null());  // null propagation
  }
  if (obj.t == VType::Block) {
    return block_access(obj.block, field);
  }
  if (obj.t == VType::Obj) {
    const Value *fv = obj.field(field);
    if (fv == nullptr) {
      return rt_fault("object has no field '" + field + "'");
    }
    return rt_ok(*fv);
  }
  if (obj.t == VType::Dict) {
    const Value *fv = obj.field(field);
    if (fv == nullptr) {
      return rt_fault("data has no field '" + field + "'");
    }
    return rt_ok(*fv);
  }
  if (obj.t == VType::List) {
    return rt_fault("field '" + field + "' on a list capture requires matcher context");
  }
  if (obj.t == VType::Amount) {
    // Amount.value unwraps to the raw integer. Amount-none (null num) yields null.
    if (field == "value") {
      return rt_ok(obj.num.is_null() ? Value::null() : Value::make_int(obj.num));
    }
    return rt_fault("unknown Amount accessor '" + field + "' (expected value)");
  }
  return rt_fault(obj.describe() + " has no attribute '" + field + "'");
}

EvalResult rt_dotfield(const WhereEnv &w, const std::string &name) {
  if (w.block == nullptr) {
    return rt_fault("dotfield without a candidate block");
  }
  const Value &data = w.block->data;
  if (data.is_null()) {
    return rt_ok(Value::null());  // null data -> null dotfield
  }
  if (data.t == VType::Dict) {
    const Value *fv = data.field(name);
    if (fv == nullptr) {
      return rt_fault("block data has no field '" + name + "'");
    }
    return rt_ok(*fv);
  }
  return rt_access(data, name);
}

EvalResult rt_lookup(const Lookups &lk, const std::string &name, const std::vector<Value> &args) {
  for (const auto &a : args) {
    if (rt_is_null(a)) {
      return rt_ok(Value::null());  // null-strict
    }
  }
  auto it = lk.find(name);
  if (it == lk.end()) {
    return rt_fault("lookup kind '" + name + "' is not registered");
  }
  return rt_ok(it->second);
}

EvalResult rt_neg(const Value &x) {
  if (rt_is_null(x)) {
    return rt_ok(Value::null());
  }
  if (x.t == VType::Int) {
    return rt_ok(Value::make_int(-x.num));
  }
  return rt_fault("unary '-' on " + x.describe());
}

EvalResult rt_require_bool(const Value &x) {
  if (x.t != VType::Bool) {
    return rt_fault("condition must be a bool, got " + x.describe());
  }
  return rt_ok(x);
}

EvalResult rt_not(const Value &x) {
  EvalResult b = rt_require_bool(x);
  if (b.faulted) {
    return b;
  }
  return rt_ok(Value::make_bool(!b.value.boolean));
}

EvalResult rt_eq(const Value &l, const Value &r) { return eq_result(l, r, true); }
EvalResult rt_ne(const Value &l, const Value &r) { return eq_result(l, r, false); }
EvalResult rt_lt(const Value &l, const Value &r) { return ord_result(l, r, "<"); }
EvalResult rt_le(const Value &l, const Value &r) { return ord_result(l, r, "<="); }
EvalResult rt_gt(const Value &l, const Value &r) { return ord_result(l, r, ">"); }
EvalResult rt_ge(const Value &l, const Value &r) { return ord_result(l, r, ">="); }
EvalResult rt_add(const Value &l, const Value &r) { return arith(l, r, '+'); }
EvalResult rt_sub(const Value &l, const Value &r) { return arith(l, r, '-'); }
EvalResult rt_mul(const Value &l, const Value &r) { return arith(l, r, '*'); }

// Per-builtin cores (null-strict for 1+ arg builtins). BOTH the interpreter
// dispatch (rt_call_builtin, vector args) and generated code (static direct
// calls go through these typed cores. Generated code
// emits rt_builtin_<name>(args...) directly, skipping the name-keyed dispatch
// and the per-call heap argument vector.
static bool bi_require_list(const Value &v, const std::vector<Value> *&out) {
  if (v.t != VType::List) return false;
  out = v.items.get();
  return true;
}

static bool bi_open_cell(const Value &v, vm::CellSlice &out) {
  if (v.t != VType::Cell || v.cell.is_null()) return false;
  try {
    out = vm::load_cell_slice(v.cell);
  } catch (const vm::VmError &) {
    return false;
  } catch (const vm::VmVirtError &) {
    return false;
  }
  return true;
}

EvalResult rt_builtin_account(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t == VType::Account) return rt_ok(x);
  if (x.t == VType::Str) {
    auto norm = normalize_raw_address(x.str);
    if (!norm) return rt_fault("account: invalid address " + x.str);
    return rt_ok(Value::make_account_raw(*norm));
  }
  return rt_fault("account: cannot build from " + x.describe());
}

EvalResult rt_builtin_amount(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t == VType::Amount || x.t == VType::Int) return rt_ok(Value::make_amount(x.num));
  return rt_fault("amount: cannot build from " + x.describe());
}

EvalResult rt_builtin_asset(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t == VType::Str) {
    auto norm = normalize_raw_address(x.str);
    if (!norm) return rt_fault("asset: invalid jetton master " + x.str);
    return rt_ok(Value::make_asset_jetton(*norm));
  }
  if (x.t == VType::Account && !x.addr_none) return rt_ok(Value::make_asset_jetton(x.str));
  return rt_fault("asset: cannot build from " + x.describe());
}

EvalResult rt_builtin_ton_asset() { return rt_ok(Value::make_asset_ton()); }

EvalResult rt_builtin_addr_none() { return rt_ok(Value::make_account_none()); }

EvalResult rt_builtin_b64(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t == VType::Bytes) return rt_ok(Value::make_str(td::base64_encode(x.str)));
  if (x.t == VType::Cell) {
    // Use native BOC bytes. The base64 string may differ across writers on
    // multi-ref trees, but every consumer decodes it back to the same cell
    // (root hash equal), and the dumps render such fields by cellhash.
    auto r = td_boc_serialize(x.cell);
    if (r.is_error()) return rt_fault("b64: cell serialization failed");
    return rt_ok(Value::make_str(td::base64_encode(r.move_as_ok())));
  }
  return rt_fault("b64: expects bytes or a cell, got " + x.describe());
}

EvalResult rt_builtin_asset_of(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t != VType::Obj) return rt_fault("asset_of: expects an ABI object, got " + x.describe());
  const Value *tag = x.field("$");
  if (tag == nullptr || tag->t != VType::Str) {
    return rt_fault("asset_of: ABI object '$' tag must be a string");
  }

  // ABI declaration arm names.
  static const std::string ton_tag = "AssetTon";
  static const std::string jetton_tag = "AssetJetton";
  if (tag->str == ton_tag) return rt_ok(Value::make_asset_ton());
  if (tag->str != jetton_tag) return rt_fault("asset_of: unknown ABI arm '" + tag->str + "'");

  const Value *workchain = x.field("workchain");
  const Value *hash = x.field("hash");
  if (workchain == nullptr || workchain->t != VType::Int || workchain->num.is_null()) {
    return rt_fault("asset_of: jetton workchain must be an integer");
  }
  vm::CellSlice hash_slice;
  if (hash == nullptr || !bi_open_cell(*hash, hash_slice)) {
    return rt_fault("asset_of: jetton hash must be a cell");
  }
  if (hash_slice.size() != 256 || hash_slice.size_refs() != 0) {
    return rt_fault("asset_of: jetton hash cell must have exactly 256 bits and no refs");
  }
  std::string hash_raw(32, '\0');
  if (!hash_slice.fetch_bytes(reinterpret_cast<unsigned char *>(hash_raw.data()), 32)) {
    return rt_fault("asset_of: jetton hash fetch failed");
  }
  std::string raw = workchain->num->to_dec_string() + ":" + td::hex_encode(td::Slice(hash_raw));
  auto canonical = normalize_raw_address(raw);
  if (!canonical) return rt_fault("asset_of: invalid jetton address " + raw);
  return rt_ok(Value::make_asset_jetton(*canonical));
}

EvalResult rt_builtin_tail_unwrap(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t != VType::Obj) return rt_fault("tail_unwrap: expects an ABI object, got " + x.describe());
  const Value *tag = x.field("$");
  if (tag == nullptr || tag->t != VType::Str) {
    return rt_fault("tail_unwrap: ABI object '$' tag must be a string");
  }

  enum class TailPolicy { Ref, Bits, Refs };
  // ABI declaration arm names and empty-inline policies.
  static const std::map<std::string, TailPolicy> tail_tags = {
      {"JettonForwardPayloadRef", TailPolicy::Ref},
      {"JettonForwardPayloadInline", TailPolicy::Bits},
      {"PTonForwardPayloadRef", TailPolicy::Ref},
      {"PTonForwardPayloadInline", TailPolicy::Refs},
  };
  auto policy = tail_tags.find(tag->str);
  if (policy == tail_tags.end()) return rt_fault("tail_unwrap: unknown ABI arm '" + tag->str + "'");

  const Value *value = x.field("value");
  if (value == nullptr || value->t != VType::Cell || value->cell.is_null()) {
    return rt_fault("tail_unwrap: ABI arm value must be a cell");
  }
  if (policy->second == TailPolicy::Ref) return rt_ok(*value);

  vm::CellSlice value_slice;
  if (!bi_open_cell(*value, value_slice)) return rt_fault("tail_unwrap: cannot open value cell");
  if (policy->second == TailPolicy::Bits && value_slice.size() == 0) {
    return rt_ok(Value::null());
  }
  if (policy->second == TailPolicy::Refs && value_slice.size_refs() == 0) {
    return rt_ok(Value::null());
  }
  return rt_ok(*value);
}

EvalResult rt_builtin_bytes_of(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t == VType::Bytes) return rt_ok(x);
  vm::CellSlice cell_slice;
  if (!bi_open_cell(x, cell_slice)) {
    return rt_fault("bytes_of: expects bytes or a cell, got " + x.describe());
  }
  if (cell_slice.size() % 8 != 0 || cell_slice.size_refs() != 0) {
    return rt_fault("bytes_of: cell must be byte-aligned and have no refs");
  }
  std::string raw(cell_slice.size() / 8, '\0');
  if (!raw.empty() &&
      !cell_slice.fetch_bytes(reinterpret_cast<unsigned char *>(raw.data()),
                              static_cast<int>(raw.size()))) {
    return rt_fault("bytes_of: cell byte fetch failed");
  }
  return rt_ok(Value::make_bytes(std::move(raw)));
}

EvalResult rt_builtin_first(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  const std::vector<Value> *xs = nullptr;
  if (!bi_require_list(x, xs)) return rt_fault("first expects a list, got " + x.describe());
  return rt_ok(xs->empty() ? Value::null() : xs->front());
}

EvalResult rt_builtin_last(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  const std::vector<Value> *xs = nullptr;
  if (!bi_require_list(x, xs)) return rt_fault("last expects a list, got " + x.describe());
  return rt_ok(xs->empty() ? Value::null() : xs->back());
}

EvalResult rt_builtin_at(const Value &xs, const Value &i) {
  if (rt_is_null(xs) || rt_is_null(i)) return rt_ok(Value::null());
  const std::vector<Value> *list = nullptr;
  if (!bi_require_list(xs, list)) return rt_fault("at expects a list, got " + xs.describe());
  if (i.t != VType::Int || i.num.is_null()) {
    return rt_fault("at index must be an integer, got " + i.describe());
  }
  if (i.num->sgn() < 0) return rt_ok(Value::null());
  if (td::cmp(i.num, td::make_refint(static_cast<std::int64_t>(list->size()))) >= 0) {
    return rt_ok(Value::null());
  }
  return rt_ok((*list)[static_cast<std::size_t>(i.num->to_long())]);
}

EvalResult rt_builtin_len(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  const std::vector<Value> *xs = nullptr;
  if (!bi_require_list(x, xs)) return rt_fault("len expects a list, got " + x.describe());
  return rt_ok(Value::make_int64(static_cast<std::int64_t>(xs->size())));
}

EvalResult rt_builtin_zip(const Value &a, const Value &b) {
  if (rt_is_null(a) || rt_is_null(b)) return rt_ok(Value::null());
  const std::vector<Value> *xs = nullptr;
  const std::vector<Value> *ys = nullptr;
  if (!bi_require_list(a, xs) || !bi_require_list(b, ys)) return rt_fault("zip expects two lists");
  std::vector<Value> out;
  std::size_t n = std::min(xs->size(), ys->size());
  out.reserve(n);
  for (std::size_t i = 0; i < n; i++) out.push_back(Value::make_list({(*xs)[i], (*ys)[i]}));
  return rt_ok(Value::make_list(std::move(out)));
}

EvalResult rt_builtin_concat(const Value &a, const Value &b) {
  if (rt_is_null(a) || rt_is_null(b)) return rt_ok(Value::null());
  const std::vector<Value> *xs = nullptr;
  const std::vector<Value> *ys = nullptr;
  if (!bi_require_list(a, xs) || !bi_require_list(b, ys)) {
    return rt_fault("concat expects two lists");
  }
  std::vector<Value> out;
  out.reserve(xs->size() + ys->size());
  out.insert(out.end(), xs->begin(), xs->end());
  out.insert(out.end(), ys->begin(), ys->end());
  return rt_ok(Value::make_list(std::move(out)));
}

// Case-sensitive substring test. Both arguments must be Str; a non-string faults
// rather than answering false. An empty needle is contained in everything (npos-free
// std::string::find semantics, identical to Python's `in`).
EvalResult rt_builtin_contains(const Value &a, const Value &b) {
  if (rt_is_null(a) || rt_is_null(b)) return rt_ok(Value::null());
  if (a.t != VType::Str) {
    return rt_fault("contains expects a string haystack, got " + a.describe());
  }
  if (b.t != VType::Str) {
    return rt_fault("contains expects a string needle, got " + b.describe());
  }
  return rt_ok(Value::make_bool(a.str.find(b.str) != std::string::npos));
}

EvalResult rt_builtin_get(const Value &record, const Value &key) {
  if (rt_is_null(record) || rt_is_null(key)) return rt_ok(Value::null());
  if (key.t != VType::Str) return rt_fault("get key must be a string");
  if (record.t != VType::Dict && record.t != VType::Obj) {
    return rt_fault("get expects a dict or object, got " + record.describe());
  }
  const Value *value = record.field(key.str);
  return rt_ok(value != nullptr ? *value : Value::null());
}

static EvalResult bi_message_envelope(const Value &x) {
  if (rt_is_null(x) || x.t == VType::Obj) return rt_ok(x);
  if (x.t == VType::Block) return block_access(x.block, "msg");
  return rt_fault("expected a block or message envelope, got " + x.describe());
}

EvalResult rt_builtin_tx_aborted(const Value &x) {
  EvalResult msg = bi_message_envelope(x);
  if (msg.faulted) return msg;
  const Value *tx = msg.value.field("transaction");
  if (tx == nullptr || rt_is_null(*tx)) return rt_ok(Value::null());
  EvalResult aborted = rt_access(*tx, "aborted");
  return aborted.faulted ? aborted : rt_require_bool(aborted.value);
}

EvalResult rt_builtin_exit_code(const Value &x) {
  EvalResult msg = bi_message_envelope(x);
  if (msg.faulted) return msg;
  const Value *tx = msg.value.field("transaction");
  if (tx == nullptr || rt_is_null(*tx)) return rt_ok(Value::null());
  const Value *ec = tx->field("compute_exit_code");
  return rt_ok(ec != nullptr ? *ec : Value::null());
}

EvalResult rt_builtin_out_messages(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t != VType::Block) {
    return rt_fault("out_messages expects a block, got " + x.describe());
  }
  const Block *b = x.block;
  if (b == nullptr || b->event_nodes.empty() || b->event_nodes.front()->msg == nullptr ||
      b->event_nodes.front()->msg->tx == nullptr) {
    return rt_ok(Value::make_list({}));
  }
  const Transaction *tx = b->event_nodes.front()->msg->tx;
  std::vector<Value> out;
  for (const auto &m : tx->messages) {
    if (m->direction != "out") continue;
    out.push_back(out_message_record(*m));
  }
  return rt_ok(Value::make_list(std::move(out)));
}

EvalResult rt_builtin_state_init(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t != VType::Block) {
    return rt_fault("state_init expects a block, got " + x.describe());
  }
  const Block *b = x.block;
  if (b == nullptr || b->event_nodes.empty() || b->event_nodes.front()->msg == nullptr ||
      !b->event_nodes.front()->msg->init_state) {
    return rt_ok(Value::null());
  }
  auto r_raw = td::base64_decode(td::Slice(b->event_nodes.front()->msg->init_state->body));
  if (r_raw.is_error()) return rt_ok(Value::null());
  auto r_root = vm::std_boc_deserialize(r_raw.move_as_ok());
  if (r_root.is_error()) return rt_ok(Value::null());
  auto r_slice = open_ref_cell(r_root.move_as_ok());
  if (r_slice.is_error()) return rt_ok(Value::null());
  vm::CellSlice slice = r_slice.move_as_ok();
  auto r_data = state_init_data_cell(slice);
  return rt_ok(r_data.is_ok() ? Value::make_cell(r_data.move_as_ok()) : Value::null());
}

EvalResult rt_builtin_muldiv(const Value &a, const Value &b, const Value &c) {
  if (rt_is_null(a) || rt_is_null(b) || rt_is_null(c)) return rt_ok(Value::null());
  td::RefInt256 ai, bi, ci;
  std::string err;
  if (!coerce_int(a, ai, err) || !coerce_int(b, bi, err) || !coerce_int(c, ci, err)) {
    return rt_fault("muldiv: " + err);
  }
  if (ci->sgn() == 0) {
    return rt_fault("muldiv: division by zero");
  }
  td::RefInt256 res = td::muldiv(ai, bi, ci);
  if (res.is_null() || !res->is_valid()) {
    return rt_fault("muldiv: overflow");
  }
  return rt_ok(Value::make_int(std::move(res)));
}

EvalResult rt_builtin_uint_hex(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (x.t != VType::Int || x.num.is_null() || x.num->sgn() < 0) {
    return rt_fault("uint_hex expects a nonnegative integer");
  }
  return rt_ok(Value::make_str(td::hex_string(x.num, false)));
}

// Exactly n bytes as lowercase hex, from bytes, a refless bit cell, or a
// nonnegative integer (big-endian, zero-padded).
EvalResult rt_builtin_hex(const Value &x, const Value &n) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  if (n.t != VType::Int || n.num.is_null() || n.num->sgn() <= 0 || !n.num->unsigned_fits_bits(16)) {
    return rt_fault("hex expects a positive byte count");
  }
  const auto size = static_cast<std::size_t>(n.num->to_long());
  std::string raw;
  vm::CellSlice cell_slice;
  if (x.t == VType::Bytes) {
    raw = x.str;
  } else if (bi_open_cell(x, cell_slice)) {
    if (cell_slice.size() != size * 8 || cell_slice.size_refs() != 0) {
      return rt_fault("hex: cell must hold exactly " + std::to_string(size) + " bytes and no refs");
    }
    raw.resize(size);
    cell_slice.fetch_bytes(reinterpret_cast<unsigned char *>(raw.data()), static_cast<int>(size));
  } else if (x.t == VType::Int && !x.num.is_null() && x.num->sgn() >= 0) {
    raw.resize(size);
    if (!x.num->export_bytes(reinterpret_cast<unsigned char *>(raw.data()), size, /*sgnd=*/false)) {
      return rt_fault("hex: integer does not fit in " + std::to_string(size) + " bytes");
    }
  } else {
    return rt_fault("hex expects bytes, a cell or a nonnegative integer, got " + x.describe());
  }
  if (raw.size() != size) return rt_fault("hex: expected " + std::to_string(size) + " bytes");
  return rt_ok(Value::make_str(td::hex_encode(raw)));
}

EvalResult rt_builtin_txid_le_hex(const Value &x) {
  if (rt_is_null(x)) return rt_ok(Value::null());
  unsigned char le[32] = {0};
  if (x.t != VType::Int || x.num.is_null() || x.num->sgn() < 0 ||
      !x.num->export_bytes_lsb(le, 32, /*sgnd=*/false)) {
    return rt_fault("txid_le_hex expects an unsigned 256-bit integer");
  }
  static const char *hexd = "0123456789abcdef";
  std::string out(64, '0');
  for (int i = 0; i < 32; i++) {
    out[2 * i] = hexd[le[i] >> 4];
    out[2 * i + 1] = hexd[le[i] & 0xF];
  }
  return rt_ok(Value::make_str(std::move(out)));
}

EvalResult rt_builtin_ext_addr_str(const Value &a) {
  if (rt_is_null(a)) return rt_ok(Value::null());
  if (a.t == VType::Account) {
    return rt_ok(a.addr_none ? Value::null() : Value::make_str(a.str));
  }
  Value rendered;
  if (a.t == VType::Str) rendered = extern_address_string(a.str);
  if (a.t == VType::Obj) rendered = extern_address_object(a);
  if (rt_is_null(rendered)) return rt_fault("ext_addr_str expects an address");
  return rt_ok(std::move(rendered));
}

EvalResult rt_builtin_addr_hash_hex(const Value &a) {
  if (rt_is_null(a)) return rt_ok(Value::null());
  if (a.t != VType::Account) return rt_fault("addr_hash_hex expects an account");
  if (a.addr_none) return rt_ok(Value::null());
  std::string hash = to_lower(a.str.substr(a.str.find(':') + 1));
  auto first = hash.find_first_not_of('0');
  return rt_ok(Value::make_str("0x" + (first == std::string::npos ? "0" : hash.substr(first))));
}

EvalResult rt_builtin_map(const Value &a, const Value &b) {
  if (rt_is_null(a) || rt_is_null(b)) return rt_ok(Value::null());
  const std::vector<Value> *xs = nullptr;
  if (!bi_require_list(a, xs)) return rt_fault("map expects a list, got " + a.describe());
  if (b.t != VType::Str) return rt_fault("map field must be a string, got " + b.describe());
  const std::string &f = b.str;
  std::vector<Value> out;
  out.reserve(xs->size());
  for (const auto &x : *xs) {
    if (rt_is_null(x)) {
      out.push_back(Value::null());
      continue;
    }
    if (x.t == VType::Dict || x.t == VType::Obj) {
      const Value *fv = x.field(f);
      if (fv == nullptr) return rt_fault("map: element has no field '" + f + "'");
      out.push_back(*fv);
    } else {
      return rt_fault("map: " + x.describe() + " has no field '" + f + "'");
    }
  }
  return rt_ok(Value::make_list(std::move(out)));
}

EvalResult rt_mapc(const Value &xs, const ElementFn &body) {
  if (rt_is_null(xs)) return rt_ok(Value::null());
  if (xs.t != VType::List) return rt_fault("map comprehension expects a list, got " + xs.describe());
  std::vector<Value> out;
  out.reserve(xs.items->size());
  for (const auto &el : *xs.items) {
    EvalResult r = body(el);
    if (r.faulted) return r;
    out.push_back(std::move(r.value));
  }
  return rt_ok(Value::make_list(std::move(out)));
}

EvalResult rt_quant(bool is_all, const Value &xs, const ElementFn &body) {
  if (rt_is_null(xs)) return rt_ok(Value::null());
  if (xs.t != VType::List) {
    return rt_fault(std::string(is_all ? "all" : "any") + " comprehension expects a list, got " +
                    xs.describe());
  }
  bool result = is_all;  // all of empty = true, any of empty = false
  for (const auto &el : *xs.items) {
    EvalResult r = body(el);
    if (r.faulted) return r;
    EvalResult b = rt_require_bool(r.value);
    if (b.faulted) return b;
    if (!is_all && b.value.boolean) {
      result = true;
      break;
    }
    if (is_all && !b.value.boolean) {
      result = false;
      break;
    }
  }
  return rt_ok(Value::make_bool(result));
}

EvalResult rt_find(const Value &xs, const ElementFn &pred) {
  if (rt_is_null(xs)) return rt_ok(Value::null());
  if (xs.t != VType::List) return rt_fault("find comprehension expects a list, got " + xs.describe());
  for (const auto &el : *xs.items) {
    EvalResult r = pred(el);
    if (r.faulted) return r;
    EvalResult b = rt_require_bool(r.value);
    if (b.faulted) return b;
    if (b.value.boolean) return rt_ok(el);
  }
  return rt_ok(Value::null());
}

EvalResult rt_sortc(const Value &xs, const ElementFn &key) {
  if (rt_is_null(xs)) return rt_ok(Value::null());
  if (xs.t != VType::List) {
    return rt_fault("stable_sort_by comprehension expects a list, got " + xs.describe());
  }
  struct Item {
    Value el;
    td::RefInt256 k;
  };
  std::vector<Item> items;
  items.reserve(xs.items->size());
  for (const auto &el : *xs.items) {
    EvalResult r = key(el);
    if (r.faulted) return r;
    if (rt_is_null(r.value)) return rt_fault("stable_sort_by key is null");
    if (r.value.t != VType::Int && r.value.t != VType::Amount) {
      return rt_fault("stable_sort_by key must be an integer or Amount, got " + r.value.describe());
    }
    if (r.value.num.is_null()) return rt_fault("stable_sort_by key is Amount(None)");
    items.push_back(Item{el, r.value.num});
  }
  std::stable_sort(items.begin(), items.end(),
                   [](const Item &a, const Item &b) { return cmp(a.k, b.k) < 0; });
  std::vector<Value> out;
  out.reserve(items.size());
  for (auto &it : items) out.push_back(std::move(it.el));
  return rt_ok(Value::make_list(std::move(out)));
}

EvalResult rt_call_builtin(const std::string &name, const std::vector<Value> &args) {
  static const std::map<std::string, int> arity = {
      {"account", 1}, {"amount", 1},  {"asset", 1}, {"ton_asset", 0},
      {"addr_none", 0}, {"b64", 1},   {"first", 1}, {"last", 1}, {"at", 2},
      {"asset_of", 1}, {"tail_unwrap", 1}, {"bytes_of", 1},
      {"len", 1},     {"zip", 2},     {"map", 2},
      {"concat", 2}, {"contains", 2},
      {"get", 2}, {"tx_aborted", 1}, {"exit_code", 1},
      {"uint_hex", 1}, {"ext_addr_str", 1},
      {"txid_le_hex", 1}, {"hex", 2},
      {"addr_hash_hex", 1}, {"out_messages", 1}, {"state_init", 1},
      {"muldiv", 3},
  };
  auto ar = arity.find(name);
  if (ar == arity.end()) {
    return rt_fault("unknown builtin or host fn '" + name + "'");
  }
  if (static_cast<int>(args.size()) != ar->second) {
    return rt_fault("builtin " + name + " arity mismatch");
  }
  // Dispatch to the shared per-builtin cores (null-strict handled inside each).
  if (name == "account") return rt_builtin_account(args[0]);
  if (name == "amount") return rt_builtin_amount(args[0]);
  if (name == "asset") return rt_builtin_asset(args[0]);
  if (name == "ton_asset") return rt_builtin_ton_asset();
  if (name == "addr_none") return rt_builtin_addr_none();
  if (name == "b64") return rt_builtin_b64(args[0]);
  if (name == "asset_of") return rt_builtin_asset_of(args[0]);
  if (name == "tail_unwrap") return rt_builtin_tail_unwrap(args[0]);
  if (name == "bytes_of") return rt_builtin_bytes_of(args[0]);
  if (name == "first") return rt_builtin_first(args[0]);
  if (name == "last") return rt_builtin_last(args[0]);
  if (name == "at") return rt_builtin_at(args[0], args[1]);
  if (name == "len") return rt_builtin_len(args[0]);
  if (name == "zip") return rt_builtin_zip(args[0], args[1]);
  if (name == "map") return rt_builtin_map(args[0], args[1]);
  if (name == "concat") return rt_builtin_concat(args[0], args[1]);
  if (name == "contains") return rt_builtin_contains(args[0], args[1]);
  if (name == "get") return rt_builtin_get(args[0], args[1]);
  if (name == "tx_aborted") return rt_builtin_tx_aborted(args[0]);
  if (name == "exit_code") return rt_builtin_exit_code(args[0]);
  if (name == "uint_hex") return rt_builtin_uint_hex(args[0]);
  if (name == "txid_le_hex") return rt_builtin_txid_le_hex(args[0]);
  if (name == "hex") return rt_builtin_hex(args[0], args[1]);
  if (name == "ext_addr_str") return rt_builtin_ext_addr_str(args[0]);
  if (name == "addr_hash_hex") return rt_builtin_addr_hash_hex(args[0]);
  if (name == "out_messages") return rt_builtin_out_messages(args[0]);
  if (name == "state_init") return rt_builtin_state_init(args[0]);
  if (name == "muldiv") return rt_builtin_muldiv(args[0], args[1], args[2]);
  return rt_fault("unreachable builtin " + name);
}

}  // namespace mch
