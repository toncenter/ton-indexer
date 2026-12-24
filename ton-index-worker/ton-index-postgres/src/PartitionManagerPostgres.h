#pragma once

#include <cstdint>
#include <string>
#include <utility>

namespace pqxx {
class connection;
class transaction_base;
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

  // Serializes the final route check and write against partition creation/removal.
  [[nodiscard]] static bool try_lock_classification_partitions(pqxx::transaction_base &txn);
  static std::pair<std::uint32_t, std::uint32_t> classification_bounds(
      pqxx::transaction_base &txn, bool require_numbered);

  void ensure_partitions(pqxx::connection& c, std::uint32_t min_seqno, std::uint32_t max_seqno) const;
  // False requests a retry even if no new history arrives.
  [[nodiscard]] bool maintain(pqxx::connection& c, const std::string& worker) const;

private:
  PartitionManagerConfig config_;
};
