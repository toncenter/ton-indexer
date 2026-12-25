#pragma once

#include "common/refint.h"
#include "td/utils/JsonBuilder.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string>

inline std::optional<std::string> extra_currencies_json(
    const std::map<std::uint32_t, td::RefInt256>& balances) {
  if (balances.empty()) return std::nullopt;
  td::JsonBuilder json;
  auto obj = json.enter_object();
  for (const auto& [id, value] : balances) obj(std::to_string(id), value->to_dec_string());
  obj.leave();
  return json.string_builder().as_cslice().str();
}
