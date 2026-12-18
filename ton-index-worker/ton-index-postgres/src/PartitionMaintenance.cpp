#include "PartitionMaintenance.h"

void PartitionMaintenance::notify() {
  alarm_timestamp().relax(next_run_ ? next_run_ : td::Timestamp::now());
}

void PartitionMaintenance::alarm() {
  bool complete = false;
  try {
    if (!db_) db_ = std::make_unique<pqxx::connection>(dsn_);
    complete = manager_.maintain(*db_, worker_);
  } catch (const std::exception& e) {
    LOG(WARNING) << "Retrying hot partition maintenance: " << e.what();
    db_.reset();
  }
  next_run_ = td::Timestamp::in(5);
  if (!complete) alarm_timestamp() = next_run_;
}
