#include "ActionCopy.h"

#include "ActionPayload.h"
#include "td/utils/JsonBuilder.h"
#include "td/utils/base64.h"
#include "td/utils/misc.h"

#include <charconv>
#include <map>
#include <set>

namespace mch {
namespace {

std::string hash_bytes(const std::string& hash) {
  auto bytes = td::base64_decode(hash);
  if (bytes.is_error() || bytes.ok().size() != 32) throw std::runtime_error("Invalid action hash");
  return bytes.move_as_ok();
}

std::int32_t decimal(std::string_view& raw) {
  std::int32_t n;
  const auto end = raw.data() + raw.size();
  auto [ptr, ec] = std::from_chars(raw.data(), end, n);
  if (ec != std::errc{} || ptr == end || *ptr != ':') throw std::runtime_error("Invalid action address");
  raw.remove_prefix(ptr - raw.data() + 1);
  return n;
}

void append_word(std::string& out, std::uint32_t n) {
  for (int shift = 24; shift >= 0; shift -= 8) out.push_back(static_cast<char>(n >> shift));
}

// Match pgton's tonaddr_send, including non-byte-aligned external and variable addresses.
std::string address_bytes(std::string_view raw, std::string* canonical = nullptr) {
  std::string out;
  out.reserve(36);
  if (raw == "addr_none") {
    if (canonical) *canonical = raw;
    append_word(out, 0x80000000);
    return out;
  }
  int bits = 256;
  if (raw.starts_with("var$") || raw.starts_with("ext$")) {
    bool var = raw.starts_with("var$");
    raw.remove_prefix(4);
    auto wc = var ? decimal(raw) : 0;
    bits = decimal(raw);
    if (bits < 0 || bits > 511) throw std::runtime_error("Invalid action address length");
    append_word(out, (var ? 0x80010000 : 0x80020000) | bits);
    if (var) append_word(out, wc);
    if (canonical) {
      *canonical = var ? "var$" + std::to_string(wc) + ":" : "ext$";
      *canonical += std::to_string(bits) + ":";
    }
  } else {
    auto workchain = decimal(raw);
    auto wc = static_cast<std::uint32_t>(workchain);
    if (wc == 0x80000000 || (wc >> 16) == 0x8001 || (wc >> 16) == 0x8002)
      throw std::runtime_error("Reserved workchain in action address");
    append_word(out, wc);
    if (canonical) *canonical = std::to_string(workchain) + ":";
  }
  if (raw.size() != static_cast<std::size_t>((bits + 3) / 4)) throw std::runtime_error("Invalid action address length");
  auto bytes = raw.size() % 2 ? td::hex_decode(std::string(raw) + "0") : td::hex_decode(td::Slice(raw.data(), raw.size()));
  if (bytes.is_error()) throw std::runtime_error("Invalid action address hex");
  out += bytes.ok();
  if (canonical) {
    for (char c : raw) canonical->push_back(c >= 'a' && c <= 'f' ? c - 'a' + 'A' : c);
  }
  return out;
}

std::optional<std::string> address(const Value& v) {
  if (omitted(v)) return {};
  return address_bytes(v.str);
}

std::optional<CopyBinaryRows::Numeric> amount(const Value& v) {
  if (omitted(v)) return {};
  if (v.t == VType::Str) return CopyBinaryRows::Numeric{v.str, 78};
  if (v.num.is_null()) throw std::runtime_error("Invalid action amount");
  return CopyBinaryRows::Numeric{v.num->to_dec_string(), 78};
}

std::optional<std::int64_t> opcode(const Value& v) {
  if (omitted(v)) return {};
  if (v.num.is_null() || !v.num->signed_fits_bits(64)) throw std::runtime_error("Invalid action opcode");
  return v.num->to_long();
}

std::string currencies(const Action& action) {
  if (action.value_extra_currencies.empty()) return {};
  td::JsonBuilder jb;
  {
    auto object = jb.enter_object();
    for (const auto& [key, value] : action.value_extra_currencies) object(std::to_string(key), value);
  }
  return jb.string_builder().as_cslice().str();
}

}  // namespace

ActionRows encode_actions(const schema::Trace& trace, std::span<const Action> actions, ActionOids oids) {
  using Rows = CopyBinaryRows;
  ActionRows rows;
  std::string root;
  root.reserve(36);
  append_word(root, trace.root_account.workchain);
  root.append(trace.root_account.addr.as_slice().data(), 32);
  std::set<std::string> ids;
  for (const auto& a : actions) {
    const auto id = hash_bytes(a.action_id);
    if (actions.size() > 1 && !ids.insert(id).second) throw std::runtime_error("Duplicate action id in trace");
    if (a.mc_seqno_end < 0 || a.mc_seqno_end > INT32_MAX) throw std::runtime_error("Invalid action block");
    std::vector<std::string> hashes, accounts;
    hashes.reserve(a.tx_hashes.size());
    for (const auto& hash : a.tx_hashes) hashes.push_back(hash_bytes(hash));
    std::map<std::string, std::string> unique;
    for (const auto& raw : a.accounts) {
      std::string key;
      auto bytes = address_bytes(raw, &key);
      unique.emplace(std::move(key), std::move(bytes));
    }
    accounts.reserve(unique.size());
    for (auto& [_, bytes] : unique) accounts.push_back(std::move(bytes));
    const auto extra = currencies(a);
    const auto seqno = static_cast<std::uint32_t>(trace.mc_seqno_end);
    const auto time = static_cast<std::uint64_t>(trace.end_utime);
    Rows::write_to(rows.actions, trace.trace_id, id, a.start_lt, a.end_lt, a.start_utime, a.end_utime,
        address(a.source), address(a.source_secondary), address(a.destination), address(a.destination_secondary),
        address(a.asset), address(a.asset_secondary), address(a.asset2), address(a.asset2_secondary), opcode(a.opcode),
        Rows::Array{oids.hash, hashes}, Rows::Array{oids.address, accounts}, a.type, amount(a.value), amount(a.amount),
        a.success, trace.end_lt, trace.external_hash, trace.external_hash_norm, time,
        static_cast<std::uint32_t>(a.mc_seqno_end), seqno,
        a.parent_action_id.empty() ? std::nullopt : std::make_optional(hash_bytes(a.parent_action_id)),
        Rows::Array{1043, a.ancestor_type}, // VARCHAROID
        extra.empty() ? std::nullopt : std::make_optional(Rows::Jsonb{extra}), action_payload_bytes(a));
    for (const auto& account : accounts) {
      Rows::write_to(rows.accounts, trace.end_lt, a.end_lt, time, a.end_utime, seqno, id, trace.trace_id,
                     account, a.type, account == root);
    }
    ++rows.action_count;
    rows.account_count += accounts.size();
  }
  return rows;
}

ActionRows encode_capped(const schema::Trace& trace, const CappedTraceSummary& summary, ActionOids oids) {
  Action a;
  a.action_id = td::base64_encode(trace.trace_id.as_slice());
  a.type = "unknown";
  a.start_lt = trace.start_lt;
  a.end_lt = trace.end_lt;
  a.start_utime = trace.start_utime;
  a.end_utime = trace.end_utime;
  a.mc_seqno_end = trace.mc_seqno_end;
  a.success = summary.success;
  a.accounts = summary.accounts;
  return encode_actions(trace, {&a, 1}, oids);
}

void ActionBatch::append(const ActionRows& rows) {
  action_count_ += rows.action_count;
  account_count_ += rows.account_count;
  actions_.append_rows(rows.actions);
  accounts_.append_rows(rows.accounts);
}

std::vector<ActionCopy> ActionBatch::take(bool staging) {
  std::vector<ActionCopy> batch;
  const auto append = [&](const char* table, const char* columns, CopyBinaryRows& data, std::size_t count) {
    if (!count) return;
    std::string sql = staging ? "COPY pg_temp.stage_" : "COPY ";
    sql += table;
    sql += " (";
    sql += columns;
    sql += ") FROM STDIN (FORMAT binary)";
    batch.push_back({std::move(sql), data.take().chunks, count});
  };
  append("actions",
      "trace_id,action_id,start_lt,end_lt,start_utime,end_utime,source,source_secondary,destination,"
      "destination_secondary,asset,asset_secondary,asset2,asset2_secondary,opcode,tx_hashes,accounts,type,"
      "value,amount,success,trace_end_lt,trace_external_hash,trace_external_hash_norm,trace_end_utime,"
      "mc_seqno_end,trace_mc_seqno_end,parent_action_id,ancestor_type,value_extra_currencies,payload",
      actions_, action_count_);
  append("action_accounts",
      "trace_end_lt,action_end_lt,trace_end_utime,action_end_utime,trace_mc_seqno_end,action_id,trace_id,"
      "account,type,is_trace_initiator",
      accounts_, account_count_);
  return batch;
}

}  // namespace mch
