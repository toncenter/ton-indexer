#pragma once

#include "IndexData.h"
#include "FailoverBaseline.h"
#include "PgConnectionActor.h"
#include "td/actor/coro.h"

#include <map>

namespace state {

struct Head {
  std::uint32_t watermark;
  std::string epoch;
};

struct WriterOptions {
  std::string dsn;
  std::size_t buffer_blocks = 256;
  std::size_t max_blocks = 256;
  std::size_t max_changes = 100000;
  std::size_t parallelism = 4;
  std::size_t chunk_size = 128;
  std::int32_t max_data_depth = 0;
};

// Immutable after interface and event detection. History can prepare its
// own rows concurrently, without transferring ownership to the writer.
using Block = std::shared_ptr<const ParsedBlock>;
using Blocks = std::map<std::uint32_t, Block>;

}  // namespace state

// One actor per writer generation. The owner supplies the W/epoch pair
// obtained when taking over the state database, before submitting blocks.
class StateWriter final : public td::actor::Actor {
 public:
  static constexpr int WaitExpired = 17100;
  StateWriter(state::WriterOptions options, state::Head head, std::shared_ptr<FailoverBaseline> baseline = {})
      : options_(std::move(options)), head_(std::move(head)), selected_(head_.watermark), baseline_(std::move(baseline)) {}

  // false means backpressure. The next missing MC is always admissible.
  void push(std::uint32_t seqno, state::Block block, td::Promise<bool> accepted);
  void wait_for_space(std::uint32_t seqno, td::Promise<td::Unit> ready);
  void wait_for_history(std::uint32_t seqno, double timeout, td::Promise<td::Unit> done);
  void wait_until_committed(std::uint32_t seqno, td::Promise<td::Unit> done);
  void cancel(td::Status reason);

 private:
  struct Waiter {
    td::Timestamp deadline;
    td::Promise<td::Unit> done;
  };
  void alarm() override;
  void start_up() override;
  void tear_down() override;
  td::actor::Task<td::Unit> drain();
  state::Blocks select_range();

  state::WriterOptions options_;
  state::Head head_;
  std::uint32_t selected_;
  state::Blocks pending_;
  std::multimap<std::uint32_t, Waiter> waiters_;
  std::shared_ptr<FailoverBaseline> baseline_;
  td::actor::ActorOwn<pg::PgConnectionActor> db_;
  td::Status error_;
};
