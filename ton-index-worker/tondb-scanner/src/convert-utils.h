#pragma once

#include "td/utils/Status.h"
#include "vm/cells/CellSlice.h"
#include "vm/cells/Cell.h"
#include <optional>
#include "crypto/block/block-parse.h"

namespace convert {
  td::Result<uint64_t> to_uint64(const td::RefInt256& value);

  td::Result<std::string> to_raw_address(td::Ref<vm::CellSlice> cs);

  std::string to_raw_address(block::StdAddress address);
  std::optional<std::string> to_raw_address(std::optional<block::StdAddress> address);

  td::Result<block::StdAddress> to_std_address(td::Ref<vm::CellSlice> cs);
  // nullopt for addr_none
  td::Result<std::optional<block::StdAddress>> to_optional_std_address(td::Ref<vm::CellSlice> cs);

  td::Result<std::optional<std::string>> to_bytes(td::Ref<vm::Cell> cell);
}
