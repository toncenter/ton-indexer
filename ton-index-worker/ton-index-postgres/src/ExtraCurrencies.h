#pragma once

#include "common/refint.h"
#include "td/utils/JsonBuilder.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string>

inline std::string currency_amount(const td::RefInt256& amount) { return amount->to_dec_string(); }
inline const std::string& currency_amount(const std::string& amount) { return amount; }

template <typename Amount>
std::optional<std::string> extra_currencies_json(const std::map<std::uint32_t, Amount>& balances) {
  if (balances.empty()) return std::nullopt;
  td::JsonBuilder json;
  auto obj = json.enter_object();
  for (const auto& [id, value] : balances) obj(std::to_string(id), currency_amount(value));
  obj.leave();
  return json.string_builder().as_cslice().str();
}
