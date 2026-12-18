#pragma once

#include "StateWriter.h"

namespace state {

struct Startup {
  Head head;
  bool new_history;
};

Startup initialize(const std::string& history_dsn, const std::string& state_dsn,
                   const std::string& leader, std::int32_t from);

}  // namespace state
