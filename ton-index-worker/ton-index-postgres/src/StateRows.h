#pragma once

#include "IndexData.h"
#include "PostgresBatch.h"
#include <variant>

namespace state {

struct ContractCode {
  td::Bits256 hash;
  td::Ref<vm::Cell> code;
  std::optional<std::vector<unsigned long long>> methods;
};

using Value = std::variant<ContractCode, schema::AccountState,
                           schema::JettonMasterDataV2,
                           schema::JettonWalletDataV2,
                           schema::NFTItemDataV2,
                           schema::NFTCollectionDataV2,
                           schema::GetGemsNftFixPriceSaleData,
                           schema::GetGemsNftFixPriceSaleV4Data,
                           schema::GetGemsNftAuctionData,
                           schema::MultisigContractData,
                           schema::MultisigOrderData,
                           schema::VestingData,
                           schema::NominatorPoolData,
                           schema::TelemintData,
                           schema::DedustPoolData>;

// Input contains the final value for each natural key at this height.
// All cell access, JSON conversion and COPY formatting precede BEGIN.
PreparedCopyBatch prepare_rows(const std::vector<Value>& values, std::uint32_t seqno, std::int32_t max_data_depth);

}  // namespace state
