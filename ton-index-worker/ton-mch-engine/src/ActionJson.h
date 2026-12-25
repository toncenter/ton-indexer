#pragma once

#include "ActionBuild.h"

#include <cstdint>
#include <optional>
#include <span>
#include <string>

namespace schema { struct Trace; }

namespace mch {

struct ActionRowContext {
  std::string trace_id;
  std::optional<std::string> trace_external_hash, trace_external_hash_norm;
  std::int64_t trace_end_lt;
  std::int64_t trace_end_utime;
  std::int32_t trace_mc_seqno_end;
};

ActionRowContext row_context(const schema::Trace &trace);
std::string action_data_json(const Action &action);

struct ActionRowsJson {
  std::string actions, accounts;
};

ActionRowsJson action_rows_json(std::span<const Action> rows, const ActionRowContext &ctx);

}  // namespace mch
