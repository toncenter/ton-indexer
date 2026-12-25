#include "ActionCopy.h"

#include "ActionPayload.h"
#include "ExtraCurrencies.h"
#include "PgtonAddress.h"
#include "td/utils/base64.h"

#include <map>
#include <set>

namespace mch {
namespace {

std::string hash_bytes(const std::string& hash) {
  auto bytes = td::base64_decode(hash);
  if (bytes.is_error() || bytes.ok().size() != 32) throw std::runtime_error("Invalid action hash");
  return bytes.move_as_ok();
}

std::optional<std::string> address(const Value& v) {
  if (omitted(v)) return {};
  return pgton::address_bytes(v.str);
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

}  // namespace

ActionRows encode_actions(const schema::Trace& trace, std::span<const Action> actions, ActionOids oids) {
  using Rows = CopyBinaryRows;
  ActionRows rows;
  std::string root;
  root.reserve(36);
  pgton::append_address(root, trace.root_account);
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
      auto bytes = pgton::address_bytes(raw, &key);
      unique.emplace(std::move(key), std::move(bytes));
    }
    accounts.reserve(unique.size());
    for (auto& [_, bytes] : unique) accounts.push_back(std::move(bytes));
    const auto extra = extra_currencies_json(a.value_extra_currencies);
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
        extra ? std::make_optional(Rows::Jsonb{*extra}) : std::nullopt, action_payload_bytes(a));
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
