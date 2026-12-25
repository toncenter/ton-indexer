#pragma once

#include "crypto/block/block-parse.h"

#include <string>
#include <string_view>

namespace pgton {

// PostgreSQL tonaddr_send format. Append directly to the row for standard addresses.
void append_address(std::string& out, const block::StdAddress& address);
std::string address_bytes(std::string_view raw, std::string* canonical = nullptr);

}  // namespace pgton
