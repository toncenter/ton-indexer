#pragma once
#include <memory>
#include <optional>
#include <queue>
#include <utility>
#include <cstdint>
#include "ArchiveWriter.h"
#include "FailoverBaseline.h"
#include "InsertManagerBase.h"
#include "KvrocksClient.h"
#include "PartitionManagerPostgres.h"

class InsertBatchPostgres;

class InsertManagerPostgres: public InsertManagerBase {
public:
  struct ArchiveRange {
    std::uint32_t first, last;
    bool force;
  };

  struct Credential {
    std::string host = "127.0.0.1";
    int port = 5432;
    std::string user;
    std::string password;
    std::string dbname = "ton_index";

    std::string conn_str;

    std::string get_connection_string() const;
  };
private:
  Credential credential_;
  KvrocksConfig kvrocks_config_;
  PartitionManagerConfig partition_config_;
  std::shared_ptr<sw::redis::Redis> kvrocks_;
  td::actor::ActorOwn<> leader_heartbeat_;
  std::string worker_id_;
  std::int32_t max_data_depth_{0};
  std::int32_t latest_states_prepare_parallelism_{4};
  std::int32_t latest_states_prepare_chunk_size_{128};
  bool no_leader_{false};
  std::optional<ArchiveRange> archive_;
  std::vector<td::actor::ActorOwn<ArchiveWriter>> idle_writers_;
  void archive_finished(td::actor::ActorOwn<ArchiveWriter> writer, td::Promise<InsertResult> done);
  bool kvrocks_skip_current_tables_{false};
  bool pg_no_copy_{false};
  bool collect_gramstat_{false};
  std::shared_ptr<FailoverBaseline> failover_baseline_;
  std::optional<std::int64_t> ensure_kvrocks_progress_initialized(std::int64_t pg_finalized_seqno);
public:
  InsertManagerPostgres(Credential credential, KvrocksConfig kvrocks_config = {}, PartitionManagerConfig partition_config = {},
                        bool no_leader = false, std::optional<ArchiveRange> archive = std::nullopt,
                        bool kvrocks_skip_current_tables = false, bool pg_no_copy = false,
                        std::shared_ptr<FailoverBaseline> failover_baseline = nullptr,
                        bool collect_gramstat = false) :
    credential_(credential), kvrocks_config_(std::move(kvrocks_config)), partition_config_(partition_config),
    no_leader_(no_leader), archive_(archive),
    kvrocks_skip_current_tables_(kvrocks_skip_current_tables), pg_no_copy_(pg_no_copy),
    collect_gramstat_(collect_gramstat),
    failover_baseline_(std::move(failover_baseline)) {}

  void start_up() override;

  void set_max_data_depth(std::int32_t value);
  void set_latest_states_prepare_parallelism(std::int32_t value);
  void set_latest_states_prepare_chunk_size(std::int32_t value);

  void create_insert_actor(std::vector<InsertTaskStruct> insert_tasks,
                           td::Promise<InsertManagerInterface::InsertResult> promise) override;
  void get_existing_seqnos(td::Promise<std::vector<std::uint32_t>> promise, std::int32_t from_seqno = 0, std::int32_t to_seqno = 0) override;
  void ensure_resume_state_initialized(td::Promise<bool> promise, std::int32_t from_seqno = 0) override;
  void get_trace_inventory(std::uint32_t from_seqno, std::uint32_t to_seqno,
                           td::Promise<std::vector<TraceInventoryRow>> promise) override;
  void get_partitioned_seqno_bounds(
      td::Promise<std::pair<std::uint32_t, std::uint32_t>> promise) override;
  static std::vector<TraceInventoryRow> read_trace_inventory(
      pqxx::connection &c, std::uint32_t from_seqno, std::uint32_t to_seqno);
  void get_resume_seqno(td::Promise<InsertManagerInterface::ResumeState> promise, std::int32_t from_seqno = 0, std::int32_t to_seqno = 0) override;
};
