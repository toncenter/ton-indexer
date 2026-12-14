#pragma once

#include "Value.h"

#include "td/utils/Status.h"
#include "vm/cells/Cell.h"

namespace mch {

// The .ton item's owner and auction from its stored data.
td::Result<Value> parse_dns_item(const td::Ref<vm::Cell> &data);

}  // namespace mch
