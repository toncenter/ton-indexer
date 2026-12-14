#pragma once

#include "InsertManagerBase.h"
#include "PostgresBatch.h"

namespace elector::postgres {
void insert_round_results(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks);
}
