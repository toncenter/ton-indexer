#pragma once

#include "StateWriter.h"

namespace state {

struct Startup {
  Head head;
  bool new_history;
};

Startup initialize(const std::string& history_dsn, const std::string& state_dsn, std::int32_t from);
Head take_over(const std::string& history_dsn, const std::string& state_dsn,
               const std::string& leader, const Head& expected);

}  // namespace state
