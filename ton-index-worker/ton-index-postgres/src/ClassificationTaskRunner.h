#pragma once

#include "IndexScheduler.h"
#include "ReclassifyPostgres.h"

#include <array>
#include <deque>
#include <functional>
#include <map>

namespace mch::tasks {
// The integration driver replaces only the node. Planning, transactions and
// queue acknowledgements still go through the production actor.
using ReplayFixture = std::function<RunReport(std::span<const Target>)>;
std::size_t replay_group_size(std::span<const Target> batch, Seqno active_blocks);
}  // namespace mch::tasks

class ClassificationTaskRunner final : public td::actor::Actor {
  using Target = mch::tasks::Target;
  using Batch = std::span<Target>;
  using Prepared = mch::tasks::PreparedTarget;

 public:
  ClassificationTaskRunner(mch::tasks::Config config,
                           td::actor::ActorId<DbScanner> scanner, td::actor::ActorId<ParseManager> parser,
                           mch::ClassifyPolicy policy, std::shared_ptr<const mch::MchEnginePrep> prep,
                           bool once, double poll_seconds, td::Promise<td::Unit> done,
                           mch::tasks::ReplayFixture fixture = {});
  void start_up() override;
  void alarm() override;

 private:
  void claim();
  void bounds_received(bool oldest, td::Result<ton::BlockSeqno> result);
  void prepare_batch();
  void block_checked(Target *target, td::Result<ton::validator::ConstBlockHandle> handle);
  void schedule_replays();
  void start_replay(std::size_t slot, Batch group);
  void replay_finished(std::size_t slot, td::Result<mch::RunReport> report);
  void collect(Target &target, const mch::BlockClassification &block);
  void flush();
  void finish_batch();
  void write_batch(std::span<Prepared> batch);
  void reject(const Target &target, const std::string &reason, bool failed = false);
  void finish(td::Status error = td::Status::OK());
  void fail(const std::exception &error);

  mch::tasks::Config config_;
  td::actor::ActorId<DbScanner> scanner_;
  td::actor::ActorId<ParseManager> parser_;
  mch::ClassifyPolicy policy_;
  std::shared_ptr<const mch::MchEnginePrep> prep_;
  bool once_;
  double poll_seconds_;
  td::Promise<td::Unit> done_;
  mch::tasks::ReplayFixture fixture_;

  std::optional<mch::tasks::Database> db_;
  std::string claim_time_, cutoff_;
  std::map<std::int32_t, unsigned> attempts_;
  std::uint64_t acknowledged_{}, deferred_{}, failed_{}, malformed_{}, runs_{}, changed_{}, unchanged_{};

  // All spans and prepared rows borrow targets_ until the claim is drained.
  std::vector<Target> targets_;
  std::size_t checks_{};
  std::uint32_t oldest_{}, newest_{}, active_blocks_{};
  struct Replay {
    Batch targets;
    std::uint32_t blocks{};
    td::actor::ActorOwn<IndexScheduler> scheduler;
  };
  std::array<Replay, 4> active_;
  std::deque<Batch> pending_;
  std::vector<Prepared> writes_;
  std::size_t bytes_{};
};
