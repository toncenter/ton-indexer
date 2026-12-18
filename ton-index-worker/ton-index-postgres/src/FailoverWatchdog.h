#pragma once

#include "FailoverBaseline.h"
#include "td/actor/coro.h"

#include <functional>
#include <optional>

inline constexpr int FAILOVER_EXIT_CODE = 86;

class FailoverWatchdog final : public td::actor::Actor {
 public:
  struct Options {
    double check_interval{10.0};
    std::uint32_t strikes{3};
  };
  using ContiguousIndexedSeqnoGetter = std::function<void(td::Promise<std::int32_t>)>;

  FailoverWatchdog(std::string history, std::optional<std::string> state, ContiguousIndexedSeqnoGetter getter,
                   std::shared_ptr<FailoverBaseline> baseline, Options options)
      : history_(std::move(history)), state_(std::move(state)), getter_(std::move(getter)),
        baseline_(std::move(baseline)), options_(options) {}

 private:
  void start_up() override;
  void alarm() override;
  td::actor::Task<td::Unit> check();
  td::actor::Task<td::Unit> verify(std::int64_t initial, std::int32_t acknowledged);

  std::string history_;
  std::optional<std::string> state_;
  ContiguousIndexedSeqnoGetter getter_;
  std::shared_ptr<FailoverBaseline> baseline_;
  Options options_;
  std::int64_t finalized_{-1};
  std::uint32_t missing_{0};
};
