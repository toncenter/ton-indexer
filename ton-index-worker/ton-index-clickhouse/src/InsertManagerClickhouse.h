#pragma once
#include <string>
#include <queue>
#include <clickhouse/client.h>
#include "InsertManagerBase.h"


class InsertManagerClickhouse: public InsertManagerBase {
public:
  struct Credential {
    std::string conn_str;
    std::string host = "127.0.0.1";
    int port = 9000;
    std::string user = "default";
    std::string password = "";
    std::string dbname = "default";

    void set_conn_str(const std::string& conn_str);
    clickhouse::ClientOptions get_clickhouse_options();
  };
  struct Options {};
private:
  InsertManagerClickhouse::Credential credential_;
  std::string dex_snapshots_database_;  // empty: no DEX pool snapshots
  bool collect_gramstat_{false};
  std::string gramstat_db_;
public:
  InsertManagerClickhouse(Credential credential, std::string dex_snapshots_database = "",
                          bool collect_gramstat = false, std::string gramstat_db = "gramstat")
    : credential_(credential), dex_snapshots_database_(std::move(dex_snapshots_database)),
      collect_gramstat_(collect_gramstat), gramstat_db_(std::move(gramstat_db)) {}

  void start_up() override;

  void create_insert_actor(std::vector<InsertTaskStruct> insert_tasks,
                           td::Promise<InsertManagerInterface::InsertResult> promise) override;
  void get_existing_seqnos(td::Promise<std::vector<std::uint32_t>> promise, std::int32_t from_seqno = 0, std::int32_t to_seqno = 0) override;
  void ensure_resume_state_initialized(td::Promise<bool> promise, std::int32_t from_seqno = 0) override;
  void get_trace_inventory(std::uint32_t from_seqno, std::uint32_t to_seqno,
                           td::Promise<std::vector<TraceInventoryRow>> promise) override;
  void get_partitioned_seqno_bounds(
      td::Promise<std::pair<std::uint32_t, std::uint32_t>> promise) override;
  void get_resume_seqno(td::Promise<InsertManagerInterface::ResumeState> promise, std::int32_t from_seqno = 0, std::int32_t to_seqno = 0) override;
};
