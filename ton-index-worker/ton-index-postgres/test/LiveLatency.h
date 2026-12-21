#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <functional>

namespace live_latency {

inline std::uint32_t first, last;
inline std::atomic_bool finished{false};
inline std::function<void(std::uint32_t)> release;

inline void mark(std::uint32_t seqno, const char* stage) {
  using namespace std::chrono;
  auto us = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
  std::fprintf(stderr, "@LIVE %u %s %lld\n", seqno, stage, static_cast<long long>(us));
}

}  // namespace live_latency
