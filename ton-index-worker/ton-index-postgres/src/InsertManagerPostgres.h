#pragma once
#include <memory>
#include <optional>
#include <queue>
#include <utility>
#include <cstdint>
#include "HistoryWriter.h"
#include "FailoverBaseline.h"
#include "InsertManagerBase.h"
#include "LeaderLease.h"
#include "StateWriter.h"
#include "PartitionManagerPostgres.h"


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
  PartitionManagerConfig partition_config_;
  storage::Layout layout_;
  std::optional<ArchiveRange> archive_;
  std::vector<td::actor::ActorOwn<HistoryWriter>> idle_writers_;
  td::actor::Task<td::Unit> write_batch(std::vector<InsertTaskStruct> tasks, td::Promise<InsertResult> done);
  bool collect_gramstat_, classifier_;
  std::shared_ptr<FailoverBaseline> failover_baseline_;

  td::actor::ActorOwn<LeaderLease> lease_;
  td::actor::ActorOwn<ProgressTracker> progress_;
  std::optional<LiveHistory> live_;
  std::optional<std::string> state_dsn_;
  std::int32_t max_data_depth_;
  std::optional<state::Head> resume_state_;
  td::actor::ActorOwn<StateWriter> state_;
  void start_live_writers();
  td::actor::Task<td::Unit> submit(InsertTaskStruct task, bool force, td::Promise<QueueState> queued);
  std::int32_t resume_frontier_{0};
  std::shared_ptr<const ExistingBlocks> existing_;
  std::vector<std::uint32_t> read_existing(std::int32_t first, std::int32_t last);
  std::optional<std::pair<std::uint64_t, std::uint64_t>> partitions_;
  void ensure_partitions(std::uint32_t first, std::uint32_t last);
  td::actor::Task<td::Unit> resume(td::Promise<ResumeState> promise, std::int32_t from_seqno);

public:
  InsertManagerPostgres(Credential credential, PartitionManagerConfig partitions, storage::Layout layout,
                        std::optional<ArchiveRange> archive, std::shared_ptr<FailoverBaseline> baseline,
                        bool gramstat, bool classifier, std::optional<std::string> state_dsn, std::int32_t max_data_depth)
      : credential_(std::move(credential)), partition_config_(partitions), layout_(layout), archive_(archive),
        collect_gramstat_(gramstat), classifier_(classifier), failover_baseline_(std::move(baseline)),
        state_dsn_(std::move(state_dsn)), max_data_depth_(max_data_depth) {}

  void start_up() override;
  void insert(std::uint32_t seqno, ParsedBlockPtr block, bool force, td::Promise<QueueState> queued,
              td::Promise<InsertResult> inserted) override;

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
