#include "fixtures/IrLoader.h"
#include "fixtures/IrJson.h"

#include "td/utils/JsonBuilder.h"

#include <exception>
#include <fstream>
#include <set>
#include <sstream>
#include <string>
#include <string_view>

namespace mch {

namespace {

using Json = td::JsonValue;
using JType = td::JsonValue::Type;

// Node ids in a fixed order (child, children..., parent, branches..., step,
// exit). Remap discovery order depends on it. Intentional.
std::vector<int> edge_refs(const Json &rec) {
  std::vector<int> out;
  if (has(rec, "child")) {
    out.push_back(static_cast<int>(jint(rec, "child")));
  }
  if (const Json *ch = jfield(rec, "children"); ch != nullptr && ch->type() == JType::Array) {
    for (const auto &c : ch->get_array()) {
      out.push_back(static_cast<int>(std::stoll(c.get_number().str())));
    }
  }
  if (has(rec, "parent")) {
    out.push_back(static_cast<int>(jint(rec, "parent")));
  }
  if (const Json *br = jfield(rec, "branches"); br != nullptr && br->type() == JType::Array) {
    for (const auto &b : br->get_array()) {
      out.push_back(static_cast<int>(std::stoll(b.get_number().str())));
    }
  }
  if (has(rec, "step")) {
    out.push_back(static_cast<int>(jint(rec, "step")));
  }
  if (has(rec, "exit")) {
    out.push_back(static_cast<int>(jint(rec, "exit")));
  }
  return out;
}

// Fail closed on an unrecognized kind: an unknown/typo'd kind must NOT
// silently degrade to the permissive `any` wildcard. That would make
// a corrupt artifact match more blocks than authored.
td::Result<NodeKind> parse_kind(const std::string &k) {
  if (k == "contract") return NodeKind::Contract;
  if (k == "block_type") return NodeKind::BlockType;
  if (k == "pred") return NodeKind::Pred;
  if (k == "or") return NodeKind::Or;
  if (k == "recursive") return NodeKind::Recursive;
  if (k == "any") return NodeKind::Any;
  return td::Status::Error("unknown node kind '" + k + "'");
}

void scan_program(const Json &e, CompiledMatcher &m) {
  if (e.type() == JType::Object) {
    const std::string k = jstr(e, "k");
    if (k == "call") {
      std::string fn = jstr(e, "fn");
      if (!fn.empty() && !is_builtin_name(fn)) {
        m.ref_fns.insert(fn);
      }
    } else if (k == "lookup") {
      std::string nm = jstr(e, "name");
      if (!nm.empty()) {
        m.ref_lookups.insert(nm);
      }
    }
    if (k == "parse" || jstr(e, "s") == "parse") {
      if (const Json *types = jfield(e, "types"); types != nullptr && types->type() == JType::Array) {
        for (const auto &t : types->get_array()) {
          if (t.type() == JType::String) {
            m.ref_msgtypes.insert(t.get_string().str());
          }
        }
      }
    }
    for (const auto &kv : e.get_object().field_values_) {
      scan_program(kv.second, m);
    }
  } else if (e.type() == JType::Array) {
    for (const auto &it : e.get_array()) {
      scan_program(it, m);
    }
  }
}

// Local reachability over every edge kind (child/parent/step/exit/children/
// branches), cycle-safe, discovery order. Intentional.
std::vector<int> reachable(const std::vector<CompiledNode> &nodes, int start) {
  std::vector<int> out{start};
  std::unordered_set<int> seen{start};
  std::size_t qi = 0;
  while (qi < out.size()) {
    const CompiledNode &n = nodes[out[qi++]];
    std::vector<int> refs;
    if (n.child >= 0) refs.push_back(n.child);
    if (n.parent >= 0) refs.push_back(n.parent);
    if (n.step >= 0) refs.push_back(n.step);
    if (n.exit >= 0) refs.push_back(n.exit);
    refs.insert(refs.end(), n.children.begin(), n.children.end());
    refs.insert(refs.end(), n.branches.begin(), n.branches.end());
    for (int r : refs) {
      if (r >= 0 && seen.insert(r).second) {
        out.push_back(r);
      }
    }
  }
  return out;
}

td::Status build_matcher(const Json &rec, const std::vector<const Json *> &pool,
                         CompiledMatcher &m) {
  m.name = jstr(rec, "name");
  if (const Json *pr = jfield(rec, "produces"); pr != nullptr && pr->type() == JType::Array) {
    for (const auto &p : pr->get_array()) {
      m.produces.push_back(p.get_string().str());
    }
  }

  const Json *anchor = jfield(rec, "anchor");
  const std::string ak = anchor != nullptr ? jstr(*anchor, "kind") : "";
  if (ak == "opcode_set") {
    m.anchor_kind = AnchorKind::OpcodeSet;
    m.anchor_is_log = jbool(*anchor, "log");
    for (const auto &v : jfield(*anchor, "values")->get_array()) {
      m.anchor_opcodes.insert(
          static_cast<std::uint32_t>(std::stoll(v.get_number().str()) & 0xFFFFFFFF));
    }
  } else if (ak == "btype") {
    m.anchor_kind = AnchorKind::BType;
    for (const auto &v : jfield(*anchor, "values")->get_array()) {
      m.anchor_btypes.insert(v.get_string().str());
    }
  } else if (ak == "pred") {
    m.anchor_kind = AnchorKind::Pred;
    m.anchor_pred = jstr(*anchor, "pred");
    m.ref_preds.insert(m.anchor_pred);
  } else if (ak == "mixed") {
    m.anchor_kind = AnchorKind::Mixed;
    if (const Json *br = jfield(*anchor, "branches"); br != nullptr && br->type() == JType::Array) {
      for (const auto &b : br->get_array()) {
        CompiledMatcher::AnchorBranch ab;
        if (const Json *op = jfield(b, "op"); op != nullptr) {
          ab.is_op = true;
          ab.is_log = jbool(b, "log");
          ab.opcode =
              static_cast<std::uint32_t>(std::stoll(op->get_number().str()) & 0xFFFFFFFF);
          m.anchor_opcodes.insert(ab.opcode);
        } else {
          ab.btype = jstr(b, "btype");
          m.anchor_btypes.insert(ab.btype);
        }
        if (has(b, "where")) {
          ab.where = jstr(b, "where");
          m.ref_preds.insert(ab.where);
        }
        m.anchor_branches.push_back(std::move(ab));
      }
    }
  } else {
    return td::Status::Error("matcher " + m.name + ": bad anchor kind '" + ak + "'");
  }

  // Slots + cards (captures table declaration order).
  std::unordered_map<std::string, int> slot_of;
  if (const Json *caps = jfield(rec, "captures"); caps != nullptr && caps->type() == JType::Array) {
    for (const auto &c : caps->get_array()) {
      std::string cn = jstr(c, "name");
      slot_of[cn] = static_cast<int>(m.slot_names.size());
      m.slot_names.push_back(cn);
      m.cards.push_back(jstr(c, "card"));
    }
  }

  // Reachable subgraph remapped to local ids (root = 0), discovery order over
  // edge_refs.
  int root = static_cast<int>(jint(rec, "root"));
  std::vector<int> order{root};
  std::unordered_map<int, int> remap{{root, 0}};
  std::size_t qi = 0;
  while (qi < order.size()) {
    const Json &nrec = *pool[order[qi++]];
    for (int ref : edge_refs(nrec)) {
      if (remap.find(ref) == remap.end()) {
        remap[ref] = static_cast<int>(order.size());
        order.push_back(ref);
      }
    }
  }

  auto rm = [&](int old) { return old < 0 ? -1 : remap[old]; };
  for (int old : order) {
    const Json &nrec = *pool[old];
    CompiledNode cn;
    cn.global_id = old;
    TRY_RESULT(kind, parse_kind(jstr(nrec, "kind")));
    cn.kind = kind;
    if (cn.kind == NodeKind::Contract) {
      cn.opcode = static_cast<std::uint32_t>(jint(nrec, "opcode") & 0xFFFFFFFF);
      cn.is_log = jbool(nrec, "log");
    }
    cn.btype = jstr(nrec, "btype");
    if (cn.kind == NodeKind::Pred) {
      cn.pred_name = jstr(nrec, "pred");
    }
    cn.where_name = jstr(nrec, "where");
    // Only the presence of an inline where is compiled; the tree is a generated
    // function keyed by cn.global_id (GenWheres.h).
    cn.has_where_expr = jfield(nrec, "where_expr") != nullptr;
    std::string cap = jstr(nrec, "capture");
    cn.slot = (!cap.empty() && slot_of.count(cap)) ? slot_of[cap] : -1;
    cn.optional = jbool(nrec, "optional");
    cn.peek = jbool(nrec, "peek");
    cn.many = jbool(nrec, "many");
    cn.max = static_cast<int>(jint(nrec, "max"));
    cn.child = has(nrec, "child") ? rm(static_cast<int>(jint(nrec, "child"))) : -1;
    if (const Json *ch = jfield(nrec, "children"); ch != nullptr && ch->type() == JType::Array) {
      for (const auto &c : ch->get_array()) {
        cn.children.push_back(
            rm(static_cast<int>(std::stoll(c.get_number().str()))));
      }
    }
    cn.parent = has(nrec, "parent") ? rm(static_cast<int>(jint(nrec, "parent"))) : -1;
    if (const Json *br = jfield(nrec, "branches"); br != nullptr && br->type() == JType::Array) {
      for (const auto &b : br->get_array()) {
        cn.branches.push_back(
            rm(static_cast<int>(std::stoll(b.get_number().str()))));
      }
    }
    cn.step = has(nrec, "step") ? rm(static_cast<int>(jint(nrec, "step"))) : -1;
    cn.exit = has(nrec, "exit") ? rm(static_cast<int>(jint(nrec, "exit"))) : -1;
    cn.exclusive = jbool(nrec, "exclusive");
    cn.strategy = jstr(nrec, "strategy") == "cyclic" ? RecStrategy::Cyclic : RecStrategy::Frontier;
    m.nodes.push_back(std::move(cn));
  }

  // Recursion ownership + load-time gates (nested recursion, cyclic captures).
  std::set<int> owned;
  for (int nid = 0; nid < static_cast<int>(m.nodes.size()); nid++) {
    const CompiledNode &node = m.nodes[nid];
    if (node.kind != NodeKind::Recursive) {
      continue;
    }
    std::vector<int> reach = reachable(m.nodes, node.step);
    for (int r : reach) {
      if (m.nodes[r].kind == NodeKind::Recursive) {
        return td::Status::Error("matcher " + m.name + ": nested recursion is not supported");
      }
    }
    if (node.strategy == RecStrategy::Cyclic) {
      m.step_slots[nid] = {};
      m.exit_slots[nid] = {};
      continue;
    }
    std::set<int> ss;
    for (int r : reach) {
      if (m.nodes[r].slot >= 0) ss.insert(m.nodes[r].slot);
    }
    m.step_slots[nid] = ss;
    std::set<int> es;
    if (node.exit >= 0) {
      for (int r : reachable(m.nodes, node.exit)) {
        if (m.nodes[r].slot >= 0) es.insert(m.nodes[r].slot);
      }
    }
    m.exit_slots[nid] = es;
    owned.insert(ss.begin(), ss.end());
    owned.insert(es.begin(), es.end());
  }
  m.owned_slots = owned;

  m.include_excess = jbool(rec, "include_excess", true);
  m.include_bounces = jbool(rec, "include_bounces", true);
  if (has(rec, "shape")) {
    m.ref_shapers.insert(jstr(rec, "shape"));
  }
  scan_program(*jfield(rec, "build_program"), m);

  // Match-phase dependencies include predicates and inline parse types.
  for (const CompiledNode &n : m.nodes) {
    if (n.kind == NodeKind::Pred && !n.pred_name.empty()) {
      m.ref_preds.insert(n.pred_name);
    }
    if (!n.where_name.empty()) {
      m.ref_preds.insert(n.where_name);
    }
    if (const Json *expr = jfield(*pool[n.global_id], "where_expr"); expr != nullptr) {
      scan_program(*expr, m);
    }
  }
  return td::Status::OK();
}

}  // namespace

td::Result<LoadedIr> load_ir(const std::string &path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    return td::Status::Error("cannot open IR artifact: " + path);
  }
  std::stringstream ss;
  ss << in.rdbuf();
  std::string buf = ss.str();

  // Hash BEFORE json_decode mutates the buffer.
  std::string source_sha = sha256_hex(td::Slice(buf));

  auto r_root = td::json_decode(td::MutableSlice(buf));
  if (r_root.is_error()) {
    return td::Status::Error("IR json parse error: " + r_root.error().message().str());
  }
  Json root = r_root.move_as_ok();
  const Json *nodes = jfield(root, "nodes");
  const Json *matchers = jfield(root, "matchers");

  std::vector<const Json *> pool;
  for (const auto &n : nodes->get_array()) {
    pool.push_back(&n);
  }

  LoadedIr out;
  out.source_sha256 = source_sha;

  // The matcher array is already in manifest order.
  for (const auto &rec : matchers->get_array()) {
    CompiledMatcher m;
    m.artifact_index = static_cast<int>(out.matchers.size());
    TRY_STATUS(build_matcher(rec, pool, m));
    out.matchers.push_back(std::move(m));
  }

  return out;
}

}  // namespace mch
