#pragma once

#include "PartitionManagerPostgres.h"
#include "td/actor/actor.h"

#include <pqxx/pqxx>
#include <memory>

class PartitionMaintenance final : public td::actor::Actor {
 public:
  PartitionMaintenance(std::string dsn, PartitionManagerConfig config, std::string worker)
      : dsn_(std::move(dsn)), worker_(std::move(worker)), manager_(config) {}

  void notify();

 private:
  void alarm() override;

  std::string dsn_, worker_;
  PartitionManagerPostgres manager_;
  std::unique_ptr<pqxx::connection> db_;
  td::Timestamp next_run_;
};
