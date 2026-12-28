#include "host/HostImpls.h"

#include "host/HostCommon.h"

#include "BlockTree.h"
#include "BuildRuntime.h"
#include "HostRegistry.h"
#include "parse/PSlice.h"
#include "btypes_gen.h"

#include "block/block.h"
#include "td/utils/base64.h"
#include "td/utils/crypto.h"
#include "vm/cellslice.h"

#include <optional>
#include <set>
#include <string>
#include <vector>

namespace mch {

namespace {

constexpr std::uint32_t kTeleitemBidInfoOpcode = 0x38127DE1;
constexpr std::uint32_t kNftOwnershipAssigned = 0x05138D91;

// Raw-address Str -> normalized Account; anything else (null, non-address)
// becomes addr_none.
Value account_from_value(const Value &v) {
  if (v.t == VType::Str) {
    return account_from_opt(std::optional<std::string>(v.str));
  }
  if (v.t == VType::Account) {
    return v;
  }
  return Value::make_account_none();
}


const EventNode *first_node(const Block *b) {
  return (b == nullptr || b->event_nodes.empty()) ? nullptr : b->event_nodes.front();
}


// Full NftOwnershipAssigned + NftPayload parse for the telegram core.
struct OwnershipFull {
  td::RefInt256 query_id;
  Value prev_owner{Value::null()};   // Account (empty -> addr_none)
  bool has_payload{false};
  std::string payload_raw_boc;       // payload cell as BOC with crc32
  bool is_bid{false};
  td::RefInt256 bid;
};

td::Result<OwnershipFull> parse_ownership_full(const td::Ref<vm::Cell> &body) {
  TRY_RESULT(ctx, open_body(body));
  auto &cs = ctx.cs;
  OwnershipFull out;
  if (!cs.have(32 + 64)) {
    return td::Status::Error("ownership: header underflow");
  }
  cs.advance(32);
  out.query_id = refint_u64(cs.fetch_ulong(64));
  TRY_RESULT_ASSIGN(out.prev_owner, load_address_value(cs));
  // Payload parse is soft: any failure leaves nft_payload unset.
  if (!cs.have(1)) {
    return out;  // no bit -> nft_payload unset
  }
  bool in_ref = cs.fetch_ulong(1) != 0;
  PSlice ps;
  if (in_ref) {
    if (cs.size_refs() == 0) {
      return out;  // missing ref -> nft_payload unset
    }
    ps = pslice_from_cell(cs.fetch_ref());
  } else {
    ps.cs = cs;
    ps.refs = ctx.all_refs;
    ps.off = 0;
  }
  // payload_raw_boc is the payload cell as BOC with crc32.
  auto r_cell = pslice_to_cell(ps);
  if (r_cell.is_error()) {
    return out;
  }
  auto r_boc = td_boc_serialize_crc(r_cell.move_as_ok());
  if (r_boc.is_error()) {
    return out;
  }
  out.payload_raw_boc = r_boc.move_as_ok();
  out.has_payload = true;
  // op peek on a copy; TeleitemBidInfo when op == 0x38127DE1.
  if (ps.cs.size() >= 32) {
    vm::CellSlice tmp = ps.cs;
    auto op = static_cast<std::uint32_t>(tmp.fetch_ulong(32));
    if (op == kTeleitemBidInfoOpcode) {
      auto r_bid = load_var_uint16(tmp);
      if (r_bid.is_ok()) {
        out.bid = r_bid.move_as_ok();
        out.is_bid = true;
      }
    }
  }
  return out;
}


// Returns the `nft` dict Value. Missing metadata leaves name/type/meta unset
// while keeping verified index and collection identity.
EvalResult get_nft_data(BuildEnv &env, const Value &nft_address) {
  const std::string &addr_str = nft_address.str;
  Value nft = env.lookups->get("nft_item", std::vector<Value>{Value::make_str(addr_str)});

  Value::Fields d;
  d.emplace_back("address", nft_address);
  Value index = Value::null();
  Value collection = Value::null();
  bool exists = false;
  Value name = Value::null();
  Value type = Value::null();
  Value meta = Value::null();
  bool has_name_type = false;
  bool has_meta = false;

  if (!nft.is_null()) {
    exists = true;
    const Value *idx = nft.field("index");
    index = idx != nullptr ? *idx : Value::null();
    const Value *content = nft.field("content");
    if (content != nullptr && content->t == VType::Dict) {
      const Value *uri = content->field("uri");
      bool fragment = fragment_uri(uri);
      if (fragment) {
        // Last path segment minus 5 chars is name; previous segment is type.
        std::vector<std::string> toks;
        std::string cur;
        for (char c : uri->str) {
          if (c == '/') {
            toks.push_back(cur);
            cur.clear();
          } else {
            cur.push_back(c);
          }
        }
        toks.push_back(cur);
        std::string last = toks.back();
        std::string nm = last.size() >= 5 ? last.substr(0, last.size() - 5) : std::string{};
        std::string ty = toks.size() >= 2 ? toks[toks.size() - 2] : std::string{};
        name = Value::make_str(nm);
        type = Value::make_str(ty);
        has_name_type = true;
      } else {
        meta = *content;
        has_meta = true;
      }
    }
    const Value *coll = nft.field("collection_address");
    if (coll != nullptr && !coll->is_null()) {
      Value::Fields cf;
      cf.emplace_back("address", account_from_value(*coll));
      collection = Value::make_dict(std::move(cf));
    }
  }

  d.emplace_back("index", std::move(index));
  d.emplace_back("collection", std::move(collection));
  d.emplace_back("exists", Value::make_bool(exists));
  if (has_name_type) {
    d.emplace_back("name", std::move(name));
    d.emplace_back("type", std::move(type));
  }
  if (has_meta) {
    d.emplace_back("meta", std::move(meta));
  }
  return rt_ok(Value::make_dict(std::move(d)));
}

// Telemint item code (cell hash, cell depth) as deployed on chain
constexpr std::pair<const char *, int> kTelemintItemCodes[] = {
    {"p6Jhak1jmgdsL2fnzOBCP9Khwu5VCtZRwe2hbuE7yso=", 9},
    {"WwkpkWUPvEizKIsIrMdneyLkwl1IRYxW0qF/I+gGtrQ=", 8},
    {"i3EeaAlnLAM13GHR2h3MQFnJcySK9we9WGJFCF6nCzI=", 0},
    {"MNzX1bb89ZaMJ5Hh4xrXMvJnLymG4daXDrA8yiLSMlE=", 0},
};

// The item address is the one its collection derives for a telemint item code (empty initial state).
bool is_telemint_address(const std::string &item_str, const Value &idx, const std::string &coll_str) {
  td::RefInt256 index = idx.t == VType::Int   ? idx.num
                        : idx.t == VType::Str ? td::dec_string_to_int256(idx.str)
                                              : td::RefInt256{};
  auto r_item = block::StdAddress::parse(td::Slice(item_str));
  auto r_coll = block::StdAddress::parse(td::Slice(coll_str));
  if (index.is_null() || r_item.is_error() || r_coll.is_error()) {
    return false;
  }
  block::StdAddress collection = r_coll.move_as_ok();
  vm::CellBuilder config;
  if (!config.store_int256_bool(index, 256, false) || !config.store_long_bool(4, 3) ||
      !config.store_long_bool(collection.workchain, 8) || !config.store_bits_bool(collection.addr)) {
    return false;
  }
  vm::CellBuilder data;
  data.store_ref(config.finalize()).store_long(0, 1);
  auto data_cell = data.finalize();
  for (const auto &[hash_b64, depth] : kTelemintItemCodes) {
    std::string repr = {2, 1, 0b00110100, static_cast<char>(depth >> 8), static_cast<char>(depth & 0xff),
                        static_cast<char>(data_cell->get_depth() >> 8), static_cast<char>(data_cell->get_depth() & 0xff)};
    repr += td::base64_decode(td::Slice(hash_b64)).move_as_ok();
    repr += data_cell->get_hash().as_slice().str();
    td::Bits256 state_init_hash;
    td::sha256(repr, state_init_hash.as_slice());
    if (state_init_hash == r_item.ok().addr) {
      return true;
    }
  }
  return false;
}

bool is_telemint_item(const Value &nft) {
  const Value *addr = nft.field("address");
  const Value *idx = nft.field("index");
  const Value *coll = nft.field("collection");
  const Value *coll_addr = coll != nullptr && !coll->is_null() ? coll->field("address") : nullptr;
  if (addr == nullptr || idx == nullptr || coll_addr == nullptr) {
    return false;
  }
  return is_telemint_address(addr->str, *idx, coll_addr->str);
}

}  // namespace

EvalResult is_telemint_item_host(BuildEnv &, const std::vector<Value> &args) {
  auto addr_of = [](const Value &v) -> const std::string * {
    if (v.t == VType::Str && !v.str.empty()) return &v.str;
    if (v.t == VType::Account && !v.addr_none && !v.str.empty()) return &v.str;
    return nullptr;
  };
  const std::string *item_addr = addr_of(args[0]);
  const std::string *coll_addr = addr_of(args[2]);
  if (item_addr == nullptr || coll_addr == nullptr || args[1].is_null()) {
    return rt_ok(Value::make_bool(false));
  }
  return rt_ok(Value::make_bool(is_telemint_address(*item_addr, args[1], *coll_addr)));
}

// nft_item metadata projection (get_nft_data + Fragment URI split). Null when
// the item is unknown so `require` rejects.
EvalResult nft_transfer_data(BuildEnv &env, const std::vector<Value> &args) {
  Value addr = args[0];
  if (addr.is_null()) {
    return rt_ok(Value::null());
  }
  if (addr.t == VType::Str) {
    addr = account_from_value(addr);
  } else if (addr.t != VType::Account) {
    return rt_fault("nft_transfer_data: address");
  }
  EvalResult r = get_nft_data(env, addr);
  if (r.faulted) {
    return r;
  }
  const Value *exists_f = r.value.field("exists");
  if (exists_f == nullptr || exists_f->t != VType::Bool || !exists_f->boolean) {
    return rt_ok(Value::null());
  }
  return r;
}

// Soft ownership+payload parse and shared metadata projection. Null for an
// unknown NFT item. Payout sort/select lives in the matcher.
EvalResult telegram_nft_purchase_data(BuildEnv &env, const std::vector<Value> &args) {
  const Block *assigned = as_block(args[0]);
  if (assigned == nullptr) {
    return rt_fault("telegram: null assigned");
  }
  const EventNode *anode = first_node(assigned);
  const Message *amsg = anode != nullptr ? anode->msg : nullptr;
  auto r_body = block_body(assigned);
  if (r_body.is_error()) {
    return rt_fault("telegram: assigned body");
  }
  auto r_own = parse_ownership_full(r_body.move_as_ok());
  if (r_own.is_error()) {
    return rt_fault("telegram: ownership parse");
  }
  OwnershipFull own = r_own.move_as_ok();

  Value new_owner = account_from_opt(amsg != nullptr ? amsg->destination : std::nullopt);
  Value prev_owner = own.prev_owner.addr_none ? Value::null() : own.prev_owner;

  Value nft_address = account_from_opt(amsg != nullptr ? amsg->source : std::nullopt);
  EvalResult r_nftd = get_nft_data(env, nft_address);
  if (r_nftd.faulted) {
    return r_nftd;
  }
  Value nft = std::move(r_nftd.value);
  const Value *exists_f = nft.field("exists");
  if (exists_f == nullptr || exists_f->t != VType::Bool || !exists_f->boolean) {
    return rt_ok(Value::null());
  }
  // prev_owner is sender-controlled: trust it only for a Fragment bid, a mint or the item's collection
  const Value *coll = nft.field("collection");
  const Value *coll_addr = coll != nullptr && !coll->is_null() ? coll->field("address") : nullptr;
  bool fragment_bid = own.has_payload && own.is_bid && is_telemint_item(nft);
  if (!fragment_bid && !prev_owner.is_null() &&
      (coll_addr == nullptr || !same_account(prev_owner, *coll_addr))) {
    return rt_ok(Value::null());
  }

  Value payload = Value::null();
  if (own.has_payload) {
    payload = Value::make_bytes(std::move(own.payload_raw_boc));
  }

  Value::Fields ns;
  ns.emplace_back("query_id", Value::make_int(std::move(own.query_id)));
  ns.emplace_back("prev_owner", std::move(prev_owner));
  ns.emplace_back("new_owner", std::move(new_owner));
  ns.emplace_back("nft", std::move(nft));
  ns.emplace_back("payload", std::move(payload));
  ns.emplace_back("is_bid", Value::make_bool(fragment_bid));
  ns.emplace_back("bid", fragment_bid ? Value::make_int(std::move(own.bid)) : Value::null());
  return rt_ok(Value::make_obj(std::move(ns)));
}

// Purchase branch only: absorb the funding parent (produced.previous_block)
// unless it is a finish/stop sale-contract ton_transfer.
void nft_transfer_parent_absorb(Block *produced, const ShaperMatch &) {
  if (produced->data.is_null()) {
    return;
  }
  const Value *ip = produced->data.field("is_purchase");
  if (ip == nullptr || ip->t != VType::Bool || !ip->boolean) {
    return;
  }
  Block *prev = produced->previous_block;
  if (prev == nullptr) {
    return;
  }
  Block *parent = nullptr;
  if (prev->btype == mch::btype::kTonTransfer) {
    const Value *c = prev->data.field("comment");
    std::string cs = (c != nullptr && c->t == VType::Str) ? c->str : std::string{};
    bool has = c != nullptr && c->t == VType::Str;
    if (!(has && (cs == "finish" || cs == "stop"))) {
      parent = prev;
    }
  } else if (prev->btype == mch::btype::kCallContract) {
    const Value *src = prev->data.field("source");
    const Value *buy_cmd = produced->data.field("sale_buy_command");
    bool is_sale_buy = buy_cmd != nullptr && buy_cmd->t == VType::Bool && buy_cmd->boolean;
    if (src == nullptr || src->is_null() || is_sale_buy) {
      parent = prev;
    }
  }
  if (parent != nullptr) {
    produced->merge_blocks(std::vector<Block *>{parent});
    produced->compact_connections();
  }
}

// True when the block's inbound event nodes deploy exactly one distinct account.
// Repeated deployment nodes for the same normalized account still count once.
// Frozen-to-active transactions qualify here even though they do not create the
// separate contract_deploy side-effect block.
bool single_contract_deploy(const Block *b) {
  if (b == nullptr) {
    return false;
  }
  std::set<std::string> deployed;
  for (const EventNode *n : b->event_nodes) {
    if (n == nullptr || n->msg == nullptr || n->msg->direction != "in") {
      continue;
    }
    const Transaction *tx = n->tx;
    if (tx == nullptr || tx->orig_status == "active" || tx->end_status != "active") {
      continue;
    }
    deployed.insert(tx->account);
  }
  return deployed.size() == 1;
}

// The new owner took the NFT: its transaction on the ownership notice succeeded and sent nothing.
EvalResult nft_ownership_accepted(BuildEnv &env, const std::vector<Value> &args) {
  (void)env;
  const Block *b = as_block(args[0]);
  if (b == nullptr) {
    return rt_ok(Value::make_bool(false));
  }
  Value new_owner = data_field(b, "new_owner");
  for (const EventNode *n : b->event_nodes) {
    if (n->opcode() != kNftOwnershipAssigned || n->msg == nullptr ||
        !same_account(account_from_opt(n->msg->destination), new_owner)) {
      continue;
    }
    const Transaction *tx = n->tx;
    return rt_ok(Value::make_bool(tx != nullptr && n->children.empty() && !tx->aborted &&
                                  tx->compute_exit_code == 0));
  }
  return rt_ok(Value::make_bool(false));
}

// True when the message body root slice has a 32-bit opcode followed by exact ASCII tail bytes.
EvalResult msg_body_tail_eq(BuildEnv &, const std::vector<Value> &args) {
  const Block *b = as_block(args[0]);
  if (b == nullptr || args[1].t != VType::Str || args[2].t != VType::Bool) {
    return rt_ok(Value::make_bool(false));
  }
  auto r_cell = block_body(b);
  if (r_cell.is_error()) {
    return rt_ok(Value::make_bool(false));
  }
  auto r_cs = ordinary_cell_slice(r_cell.ok());
  if (r_cs.is_error()) {
    return rt_ok(Value::make_bool(false));
  }
  vm::CellSlice cs = r_cs.move_as_ok();
  const std::string &want = args[1].str;
  if (cs.size() != 32 + want.size() * 8 || (args[2].boolean && cs.size_refs() != 0) ||
      !cs.advance(32)) {
    return rt_ok(Value::make_bool(false));
  }
  std::string actual(want.size(), '\0');
  if (!cs.fetch_bytes(reinterpret_cast<unsigned char *>(actual.data()), want.size())) {
    return rt_ok(Value::make_bool(false));
  }
  return rt_ok(Value::make_bool(actual == want));
}

}  // namespace mch
