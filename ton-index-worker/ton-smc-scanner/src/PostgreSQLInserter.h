#pragma once

#include "StateRows.h"
#include "PgConnectionActor.h"
#include "td/actor/coro.h"

#include <chrono>

using InsertData = state::Value;

struct ScanCheckpoint {
  std::string shard;
  unsigned range_id;
  std::size_t accounts;
};

struct ScannerInsertConfig {
  std::string postgres_connection_string;
  std::uint32_t source_mc_seqno{0};
  std::int32_t max_data_depth{0};
  std::uint32_t max_insert_retries{5};
  std::chrono::milliseconds insert_retry_initial_delay{500};
  std::chrono::milliseconds insert_retry_max_delay{5000};
};

class PostgreSQLInserter : public td::actor::Actor {
 public:
  explicit PostgreSQLInserter(ScannerInsertConfig config) : config_(std::move(config)) {}
  td::actor::Task<td::Unit> insert(std::vector<InsertData> data, std::optional<ScanCheckpoint> checkpoint);

 private:
  ScannerInsertConfig config_;
  td::actor::ActorOwn<pg::PgConnectionActor> connection_;
};

// Shard scanners bound the number of batches in flight. Each slot owns
// one CPU actor and reuses one connection across successive ranges.
class PostgreSQLInsertManager : public td::actor::Actor {
 public:
  explicit PostgreSQLInsertManager(ScannerInsertConfig config) : config_(std::move(config)) {}
  void insert_data(std::vector<InsertData> data, td::Promise<td::Unit> promise);
  void insert_range(std::vector<InsertData> data, ScanCheckpoint checkpoint, td::Promise<td::Unit> promise);

 private:
  td::actor::Task<td::Unit> dispatch(std::vector<InsertData> data, std::optional<ScanCheckpoint> checkpoint,
                                    td::Promise<td::Unit> promise);
  ScannerInsertConfig config_;
  std::vector<td::actor::ActorOwn<PostgreSQLInserter>> idle_;
};
