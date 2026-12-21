#pragma once

#include "IndexData.h"
#include "CopyBinaryRows.h"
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

struct AccountRows {
  CopyBinaryRows codes, methods, accounts;
  void add(const ContractCode& code);
  void add(const schema::AccountState& account, std::uint32_t seqno, std::int32_t max_depth);
};

inline bool store_account_data(const schema::AccountState& a, std::int32_t max_depth) {
  return max_depth >= 0 && a.data.not_null() && (!max_depth || a.data->get_depth() <= max_depth);
}

void append_accounts(PreparedCopyBatch& batch, std::vector<AccountRows> parts);

struct InterfaceRow {
  std::uint32_t seqno;
  Value value;
};

// The account's own height is retained even when its last update precedes the end of the range.
void append_interfaces(PreparedCopyBatch& batch, const std::vector<InterfaceRow>& rows, bool live);

// Input contains the final value for each natural key at this height.
// All cell access, JSON conversion and COPY formatting precede BEGIN.
PreparedCopyBatch prepare_rows(std::vector<Value> values, std::uint32_t seqno, std::int32_t max_data_depth);

}  // namespace state
