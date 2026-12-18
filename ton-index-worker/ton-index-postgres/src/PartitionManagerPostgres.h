#pragma once

#include <cstdint>
#include <string>
#include <utility>

namespace pqxx {
class connection;
}

struct PartitionManagerConfig {
  bool enabled{false};
  std::uint32_t partition_size_mc_seqnos{216000};
  std::uint32_t retention_mc_seqnos{0};
  std::uint32_t precreate_count{2};
  std::uint32_t before_drop_split_guard{100};
  std::uint32_t trace_split_safe_guard{100};
};

class PartitionManagerPostgres {
public:
  explicit PartitionManagerPostgres(PartitionManagerConfig config) : config_(config) {}

  static std::pair<std::uint32_t, std::uint32_t> get_action_seqno_bounds(pqxx::connection& c);

  void ensure_partitions(pqxx::connection& c, std::uint32_t min_seqno, std::uint32_t max_seqno) const;
  // False requests a retry even if no new history arrives.
  [[nodiscard]] bool maintain(pqxx::connection& c, const std::string& worker) const;

private:
  PartitionManagerConfig config_;
};
