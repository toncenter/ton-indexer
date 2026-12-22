#include "ReplayRun.h"

#include <algorithm>

namespace mch {

bool snapshot_usable(const SnapshotInfo &s, std::uint32_t next_seqno, std::uint32_t oldest_available) {
  const auto floor = std::max(oldest_available, std::uint32_t{1});
  return std::uint64_t{s.seqno} + 1 >= floor && s.seqno < next_seqno;
}

ReplayRun live_bounds(std::uint32_t next_seqno, std::uint32_t pg_next_seqno,
                      std::uint32_t oldest_available, std::optional<SnapshotInfo> snapshot) {
  ReplayRun run;
  const auto floor = std::max(oldest_available, std::uint32_t{1});
  run.no_insert_below = std::max(next_seqno, std::uint32_t{1});
  run.classify_from = std::max(pg_next_seqno, std::uint32_t{1});
  run.scan_from = snapshot && snapshot_usable(*snapshot, run.no_insert_below, floor)
      ? std::min(snapshot->oldest_healthy, snapshot->seqno + 1)
      : run.no_insert_below;
  return run;
}

}  // namespace mch
