#include "BlockTree.h"

#include "MsgParse.h"
#include "WalletRequest.h"
#include "btypes_gen.h"

#include "td/utils/base64.h"
#include "vm/boc.h"
#include "vm/cellslice.h"

#include <algorithm>
#include <deque>
#include <limits>
#include <unordered_map>
#include <unordered_set>

namespace mch {

namespace {

// Encrypted-comment plain-transfer opcode.
constexpr std::uint32_t kEncryptedTonOpcode = 0x2167da4b;

// Parse the leaf's message body. `comment` is decoded (base64 when encrypted,
// else utf-8 backslashreplace with U+0000 stripped) exactly as
// ton_transfer_comment does; `encrypted` is the op == kEncryptedTonOpcode
// flag; `comment_encoded` is set only when a comment is present AND encrypted.
// Any BOC failure yields comment none, encrypted false.
struct LeafCommentInfo {
  std::optional<std::string> comment;
  bool encrypted{false};
  bool comment_encoded{false};
};

LeafCommentInfo leaf_comment_info(const EventNode *node) {
  LeafCommentInfo info;
  const Message *msg = node != nullptr ? node->msg : nullptr;
  if (msg == nullptr || !msg->content) {
    return info;
  }
  auto r_raw = td::base64_decode(td::Slice(msg->content->body));
  if (r_raw.is_error()) {
    return info;
  }
  auto r_cell = vm::std_boc_deserialize(r_raw.move_as_ok());
  if (r_cell.is_error()) {
    return info;
  }
  td::Ref<vm::Cell> cell = r_cell.move_as_ok();
  info.comment = ton_transfer_comment(cell);
  // Peek the first 32 bits for the encrypted-comment opcode.
  bool special = false;
  try {
    vm::CellSlice cs = vm::load_cell_slice_special(cell, special);
    if (cs.size() >= 32) {
      info.encrypted = static_cast<std::uint32_t>(cs.fetch_ulong(32)) == kEncryptedTonOpcode;
    }
  } catch (...) {
  }
  info.comment_encoded = info.comment.has_value() && info.encrypted;
  return info;
}

}  // namespace

EventTree to_tree(const Trace &trace) {
  EventTree tree;
  if (trace.transactions.empty()) {
    return tree;
  }

  std::vector<const Transaction *> sorted;
  for (const auto &tx : trace.transactions) {
    sorted.push_back(tx.get());
  }
  std::stable_sort(sorted.begin(), sorted.end(),
                   [](const Transaction *a, const Transaction *b) { return a->lt > b->lt; });

  std::unordered_map<std::string, std::string> msg_tx;   // in-msg hash -> owning tx hash
  std::unordered_map<std::string, EventNode *> tx_nodes;  // tx hash -> node

  auto make_node = [&tree](const Message *msg, const Transaction *tx, bool tick_tock) {
    tree.nodes.push_back(std::make_unique<EventNode>());
    EventNode *n = tree.nodes.back().get();
    n->msg = msg;
    n->tx = tx;
    n->is_tick_tock = tick_tock;
    return n;
  };

  for (const auto *tx : sorted) {
    if (tx_nodes.count(tx->hash) != 0) {
      continue;
    }
    const Message *in_msg = nullptr;
    for (const auto &m : tx->messages) {
      if (m->direction == "in") {
        in_msg = m.get();
        break;
      }
    }
    if (in_msg != nullptr) {
      msg_tx[in_msg->msg_hash] = tx->hash;
    }
    EventNode *node = make_node(in_msg, tx, tx->descr == "tick_tock");
    tx_nodes[tx->hash] = node;

    for (const auto &m : tx->messages) {
      if (m->direction != "out") {
        continue;
      }
      if (!m->destination) {
        // Notification / log leaf.
        EventNode *leaf = make_node(m.get(), tx, false);
        leaf->parent = node;
        node->children.push_back(leaf);
      } else {
        auto it = msg_tx.find(m->msg_hash);
        if (it != msg_tx.end()) {
          EventNode *child = tx_nodes[it->second];
          child->parent = node;
          node->children.push_back(child);
        }
        // Out-message with destination but no matching child tx: tolerated
        // (partial traces are legal input); counted via `unlinked` below.
      }
    }
  }

  EventNode *root = tx_nodes[sorted.back()->hash];
  while (root->parent != nullptr) {
    root = root->parent;
  }
  tree.root = root;

  // Tolerate orphan subtrees but surface them (silent loss hides a real bug).
  std::size_t reachable = 0;
  std::deque<const EventNode *> queue{root};
  while (!queue.empty()) {
    const EventNode *cur = queue.front();
    queue.pop_front();
    reachable++;
    for (const EventNode *c : cur->children) {
      queue.push_back(c);
    }
  }
  tree.unlinked = tree.nodes.size() - reachable;
  return tree;
}

int Block::direction() const {
  if (event_nodes.size() == 1) {
    const auto *n = event_nodes.front();
    return (n->msg != nullptr && n->msg->direction == "out") ? 1 : 0;
  }
  return 2;
}

void Block::sort_next_blocks() {
  std::stable_sort(next_blocks.begin(), next_blocks.end(),
                   [](const Block *a, const Block *b) { return a->min_lt < b->min_lt; });
}

void Block::compact_connections() {
  std::unordered_set<const Block *> child_set(children_blocks.begin(), children_blocks.end());
  std::unordered_set<const Block *> seen;
  std::vector<Block *> out;
  bool all_direct = true;
  for (Block *n : next_blocks) {
    if (child_set.count(n) != 0 || n == this) {
      continue;
    }
    Block *tp = n->topmost_parent();
    // A grandchild's topmost parent is this block. The resulting self-edge would
    // make find_frontier loop; normal traces never reach it.
    if (tp == this) {
      continue;
    }
    if (seen.insert(tp).second) {
      if (tp->previous_block != this) {
        all_direct = false;
      }
      out.push_back(tp);
    }
  }
  next_blocks = std::move(out);
  sort_next_blocks();
  next_blocks_compacted = all_direct;
}

void Block::insert_between(const std::vector<Block *> &targets, Block *new_block) {
  // Rewire grandchild edges: any child whose next_blocks holds a target has
  // that edge redirected to new_block. Remove the first occurrence and append
  // new_block per (child, target) hit (a child can end up with new_block more
  // than once).
  for (Block *child : children_blocks) {
    for (Block *t : targets) {
      auto &nb = child->next_blocks;
      auto it = std::find(nb.begin(), nb.end(), t);
      if (it != nb.end()) {
        nb.erase(it);
        nb.push_back(new_block);
        child->next_blocks_compacted = false;
      }
    }
  }
  std::unordered_set<const Block *> target_set(targets.begin(), targets.end());
  std::vector<Block *> kept;
  kept.reserve(next_blocks.size());
  for (Block *n : next_blocks) {
    if (target_set.count(n) == 0) {
      kept.push_back(n);
    }
  }
  next_blocks = std::move(kept);
  for (Block *t : targets) {
    for (Block *child : t->children_blocks) {
      if (child->previous_block == t) {
        child->previous_block = new_block;
      }
    }
  }
  connect(new_block);
  for (Block *t : targets) {
    new_block->connect(t);
  }
}

std::vector<Block *> Block::find_frontier(const std::vector<Block *> &in_set,
                                          const std::vector<Block *> &roots) const {
  std::unordered_set<const Block *> set(in_set.begin(), in_set.end());
  std::deque<Block *> queue;
  for (Block *r : roots) {
    for (Block *c : r->next_blocks) {
      queue.push_back(c);
    }
  }
  std::unordered_set<const Block *> seen;
  std::vector<Block *> out;
  while (!queue.empty()) {
    Block *cur = queue.front();
    queue.pop_front();
    if (cur == this || !seen.insert(cur).second) {
      continue;  // Marks in-set nodes too, so a cycle in next_blocks terminates.
    }
    if (set.count(cur) != 0) {
      for (Block *c : cur->next_blocks) {
        queue.push_back(c);
      }
    } else {
      out.push_back(cur);
    }
  }
  return out;
}

void Block::calculate_min_max_lt() {
  std::int64_t lo = std::numeric_limits<std::int64_t>::max();
  for (const auto *n : event_nodes) {
    lo = std::min(lo, n->lt());
  }
  if (event_nodes.empty()) {
    lo = 0;
  }
  min_lt = lo;
  min_lt_without_initiating_tx = lo;
}

// Return the top-level roots of `blocks` in canonical order (earliest first),
// or empty when `blocks` is disconnected or mixes parentless roots with
// subtrees under an external parent.
std::vector<Block *> collect_merge_roots(const std::vector<Block *> &blocks) {
  if (blocks.empty()) {
    return {};
  }
  std::unordered_set<const Block *> in_set(blocks.begin(), blocks.end());
  std::vector<Block *> tops;
  std::vector<Block *> null_roots;
  Block *shared_prev = nullptr;
  for (Block *b : blocks) {
    if (b->previous_block == nullptr) {
      null_roots.push_back(b);
    } else if (in_set.count(b->previous_block) == 0) {
      if (tops.empty()) {
        shared_prev = b->previous_block;
      } else if (b->previous_block != shared_prev) {
        return {};
      }
      tops.push_back(b);
    }
  }
  if (!null_roots.empty() && !tops.empty()) {
    return {};
  }
  std::vector<Block *> roots = !tops.empty() ? std::move(tops) : std::move(null_roots);
  if (roots.empty()) {
    return {};
  }
  std::unordered_set<const Block *> reached(roots.begin(), roots.end());
  for (Block *b : blocks) {
    if (reached.count(b) != 0) {
      continue;
    }
    std::vector<Block *> trail;
    Block *cur = b;
    while (cur != nullptr && reached.count(cur) == 0) {
      if (in_set.count(cur) == 0 ||
          std::find(trail.begin(), trail.end(), cur) != trail.end()) {
        return {};
      }
      trail.push_back(cur);
      cur = cur->previous_block;
    }
    if (cur == nullptr) {
      return {};
    }
    for (Block *t : trail) {
      reached.insert(t);
    }
  }
  std::stable_sort(roots.begin(), roots.end(), [](const Block *a, const Block *b) {
    if (a->min_lt != b->min_lt) {
      return a->min_lt < b->min_lt;
    }
    return a->direction() < b->direction();
  });
  return roots;
}

Block *ensure_earliest_common_block(const std::vector<Block *> &blocks) {
  std::vector<Block *> roots = collect_merge_roots(blocks);
  return roots.empty() ? nullptr : roots.front();
}

bool Block::merge_blocks(const std::vector<Block *> &blocks) {
  std::unordered_set<const Block *> set;
  std::vector<Block *> to_merge;
  for (Block *b : blocks) {
    if (b == nullptr || set.count(b) != 0) {
      continue;
    }
    set.insert(b);
    to_merge.push_back(b);
  }
  std::vector<Block *> roots = collect_merge_roots(to_merge);
  if (roots.empty()) {
    return false;
  }
  Block *earliest = roots.front();
  const bool fresh = children_blocks.empty() && next_blocks.empty();
  bool inputs_compacted = fresh;
  Block *prev = earliest->previous_block;
  bool single_prev_edge = fresh && parent == nullptr && this != prev;
  for (Block *b : to_merge) {
    inputs_compacted &= b->next_blocks_compacted;
    if (b != earliest && (b->previous_block == nullptr || b->previous_block == prev)) {
      single_prev_edge = false;
    }
    b->parent = this;
    event_nodes.insert(event_nodes.end(), b->event_nodes.begin(), b->event_nodes.end());
    children_blocks.push_back(b);
  }
  for (Block *fb : find_frontier(to_merge, roots)) {
    next_blocks.push_back(fb);
    fb->previous_block = this;
  }
  previous_block = prev;
  // Merged block inherits initiating_event_node from the earliest merged
  // block and ORs is_ghost_block over the nodes it absorbed.
  initiating_event_node = earliest->initiating_event_node;
  for (const EventNode *n : event_nodes) {
    if (n->ghost) {
      is_ghost_block = true;
      break;
    }
  }
  calculate_min_max_lt();
  sort_next_blocks();
  next_blocks_compacted = inputs_compacted;
  if (prev != nullptr) {
    bool replaced = false;
    if (prev->next_blocks_compacted && single_prev_edge && min_lt == earliest->min_lt) {
      auto [lo, hi] = std::equal_range(
          prev->next_blocks.begin(), prev->next_blocks.end(), earliest,
          [](const Block *a, const Block *b) { return a->min_lt < b->min_lt; });
      for (auto it = lo; it != hi; ++it) {
        if (*it == earliest) {
          *it = this;
          replaced = true;
          break;
        }
      }
    }
    if (!replaced) {
      prev->compact_connections();
    }
  }
  return true;
}

namespace {

// Failed is tx->aborted (tick_tock uses the tick-tock transaction).
bool node_failed(const EventNode *node) {
  return node->forced_failed || (node->tx != nullptr && node->tx->aborted);
}

void init_leaf(Block *b, const EventNode *node) {
  b->event_nodes.push_back(node);
  b->is_ghost_block = node->ghost;
  b->min_lt = node->lt();
  b->min_lt_without_initiating_tx = node->tx != nullptr ? node->tx->lt : node->lt();
  // A single-node block's initiating_event_node is that node's tree parent
  // (nullptr at the root).
  b->initiating_event_node = node->parent;
}

Value account_or_null(const std::optional<std::string> &addr) {
  if (!addr) {
    return Value::null();
  }
  return Value::make_account_raw(*addr);
}

// Leaf-block data dicts so a where_expr dotfield reads the same values.
// For ton_transfer, leaf_comment_info populates comment/encrypted/comment_encoded.
Value leaf_data(const std::string &btype, const EventNode *node,
                std::optional<std::uint32_t> op) {
  const Message *msg = node->msg;
  if (btype == mch::btype::kTickTock) {
    Value::Fields fs;
    if (node->tx != nullptr) {
      fs.emplace_back("account", Value::make_account_raw(node->tx->account));
    } else {
      fs.emplace_back("account", Value::null());
    }
    return Value::make_dict(std::move(fs));
  }
  Value::Fields fs;
  if (btype != mch::btype::kTonTransfer && btype != mch::btype::kGaslessRequest) {
    // opcode is the masked u32 (absent on ton_transfer / gasless_request).
    fs.emplace_back("opcode", op ? Value::make_int64(static_cast<std::int64_t>(*op))
                                 : Value::null());
  }
  fs.emplace_back("source", account_or_null(msg != nullptr ? msg->source : std::nullopt));
  fs.emplace_back("destination",
                  account_or_null(msg != nullptr ? msg->destination : std::nullopt));
  fs.emplace_back("value", (msg != nullptr && msg->value)
                               ? Value::make_amount(td::make_refint(*msg->value))
                               : Value::make_amount_none());
  if (btype == mch::btype::kTonTransfer || btype == mch::btype::kCallContract) {
    Value::Fields currencies;
    if (msg != nullptr) {
      for (const auto &[id, amount] : msg->extra_currencies) {
        currencies.emplace_back(std::to_string(id), Value::make_str(amount));
      }
    }
    fs.emplace_back("extra_currencies", Value::make_dict(std::move(currencies)));
  }
  if (btype == mch::btype::kTonTransfer) {
    // comment/encrypted/comment_encoded: needed by the getgems purchase
    // predicate + fn and the nft_transfer_parent_absorb shaper.
    LeafCommentInfo ci = leaf_comment_info(node);
    fs.emplace_back("comment", ci.comment ? Value::make_str(*ci.comment) : Value::null());
    fs.emplace_back("encrypted", Value::make_bool(ci.encrypted));
    fs.emplace_back("comment_encoded", Value::make_bool(ci.comment_encoded));
  }
  return Value::make_dict(std::move(fs));
}

Block *make_leaf_block(BlockArena &arena, const EventNode *node) {
  auto op = node->opcode();
  bool is_ton = !op || *op == 0 || *op == kEncryptedTonOpcode;
  const Message *msg = node->msg;
  const Transaction *tx = node->tx;

  Block *b;
  if (node->is_tick_tock) {
    b = arena.make(mch::btype::kTickTock);
    b->failed = node_failed(node);
  } else if (is_ton && msg != nullptr && msg->destination && msg->source) {
    b = arena.make(mch::btype::kTonTransfer);
    // Incoming ton-transfer failed logic.
    if (node_failed(node)) {
      if (msg->bounce && *msg->bounce) {
        b->failed = true;
      } else if (tx != nullptr && tx->end_status == "uninit") {
        b->failed = false;
      } else if (msg->source && tx != nullptr && tx->skipped_reason &&
                 *tx->skipped_reason == "no_gas") {
        b->failed = false;  // ignore no-gas errors on incoming ton transfers
      } else {
        b->failed = true;
      }
    }
  } else {
    // A tg-wallet request keeps its opcode behind the signature; the stored
    // one is meaningless for externals and relayed internals alike.
    // JettonNotify and JettonInternalTransfer relay attacker bytes verbatim.
    if (!(op && (*op == 0x7362d09c || *op == 0x178d4519))) {
      if (auto tg = get_tg_wallet_request_opcode(msg)) op = tg;
    }
    b = arena.make(mch::btype::kCallContract);
    b->opcode = op;
    b->failed = node_failed(node);
    // A failed valueless call with a non-zero opcode and no extra currencies
    // is not marked failed (log/event leaves).
    bool has_value = msg != nullptr && msg->value && *msg->value != 0;
    bool opcode_truthy = op && *op != 0;
    bool has_extra = msg != nullptr && msg->has_extra_currencies;
    if (b->failed && !node->forced_failed && !has_value && opcode_truthy && !has_extra) {
      b->failed = false;
    }
    // Marker on the relayed request; the wallet's own sends stay separate.
    if (msg != nullptr && msg->source && op && is_gasless_request_opcode(*op)) {
      Block *gasless = arena.make(mch::btype::kGaslessRequest);
      gasless->failed = node_failed(node);
      gasless->data = leaf_data(mch::btype::kGaslessRequest, node, std::nullopt);
      init_leaf(gasless, node);
      b->children_blocks.push_back(gasless);
    }
  }
  b->data = leaf_data(b->btype, node, op);
  init_leaf(b, node);

  // ContractDeploy side-effect blocks live in children_blocks.
  if (!node->is_tick_tock && tx != nullptr && tx->end_status == "active" &&
      tx->orig_status != "active" && tx->orig_status != "frozen") {
    Block *deploy = arena.make(mch::btype::kContractDeploy);
    deploy->opcode = node->opcode();  // stored opcode, not the recovered one
    deploy->failed = node_failed(node);
    deploy->data = leaf_data(mch::btype::kContractDeploy, node, node->opcode());
    init_leaf(deploy, node);
    // parent is not set here — only merge_blocks does.
    b->children_blocks.push_back(deploy);
  }
  return b;
}

}  // namespace

Block *init_block(BlockArena &arena, const EventNode *node) {
  // Iterative DFS: trace depth is unbounded, recursion is not.
  Block *root = make_leaf_block(arena, node);
  std::vector<std::pair<const EventNode *, Block *>> stack{{node, root}};
  while (!stack.empty()) {
    auto [cur, block] = stack.back();
    stack.pop_back();
    for (const EventNode *c : cur->children) {
      Block *child = make_leaf_block(arena, c);
      block->connect(child);
      stack.emplace_back(c, child);
    }
    block->sort_next_blocks();
    block->next_blocks_compacted = true;
  }
  return root;
}

}  // namespace mch
