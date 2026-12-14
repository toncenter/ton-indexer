#pragma once

#include "InsertManagerBase.h"
#include "PostgresBatch.h"

namespace jetton_history::postgres {

void insert_states(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks);

}  // namespace jetton_history::postgres

namespace nft_history::postgres {

void insert_states(PostgresTableTarget txn, const std::vector<InsertTaskStruct>& tasks);

}  // namespace nft_history::postgres
