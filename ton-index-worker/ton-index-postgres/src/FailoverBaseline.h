#pragma once

#include <atomic>
#include <cstdint>
#include <limits>
#include <string>

// Publish the startup frontier last so the watchdog also checks its first sample.
struct FailoverBaseline {
  static constexpr std::int64_t kUnset = std::numeric_limits<std::int64_t>::min();

  std::atomic<std::int64_t> finalized_mc_seqno{kUnset};
  std::string epoch;
  std::atomic<std::int64_t> state_watermark{kUnset};
};
