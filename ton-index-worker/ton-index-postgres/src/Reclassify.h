#pragma once

#include "ReplayRun.h"

#include <algorithm>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

namespace mch::tasks {

using Seqno = std::uint32_t;
struct Config {
  std::string primary, cold;
  std::filesystem::path work;
  bool testnet{}, no_leader{};
  Seqno live_margin{};
};

struct Selection {
  enum Kind { traces, blocks, range, repair } kind;
  std::string file;
  Seqno first{}, last{};
};

enum class Route { hot, cold };
struct Target {
  Seqno end{};
  std::vector<std::int32_t> task_ids;
  std::optional<std::string> trace;  // Only an explicit block repair has no trace ID.
  Route route{Route::hot};
  std::string reason;
  std::vector<TraceInventory> inventory;
  std::string root_hash;
  std::string key() const { return trace ? *trace : std::to_string(end); }
  Seqno start() const {
    auto first = end;
    for (const auto &row : inventory) first = std::min(first, row.mc_seqno_start);
    return first;
  }
};

std::optional<td::Bits256> decode_trace_id(const std::string &id);
std::uint64_t enqueue(const Config &config, const Selection &input);

}  // namespace mch::tasks
