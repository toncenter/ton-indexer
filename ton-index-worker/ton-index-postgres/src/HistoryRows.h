#pragma once

#include "InsertManagerBase.h"
#include "PostgresBatch.h"
#include "Storage.h"

struct HistoryEvents;
std::shared_ptr<HistoryEvents> prepare_history_events(const std::vector<InsertTaskStruct>& tasks);

// The caller owns tasks and the event payloads until all rows are formatted.
void populate_history(PostgresTableTarget target, const std::vector<InsertTaskStruct>& tasks,
                      const HistoryEvents& events, bool direct_copy, bool gramstat,
                      storage::Bodies bodies = storage::Bodies::ByHash);

PreparedCopyBatch prepare_history(const std::vector<InsertTaskStruct>& tasks, bool force,
                                  storage::Bodies bodies);
