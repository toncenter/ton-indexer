#pragma once
#include "td/actor/actor.h"
#include "DbScanner.h"
#include "Snapshot.h"
#include "td/utils/Destructor.h"
#include <PostgreSQLInserter.h>

#ifndef INTERFACES_DETECTOR_TYPES
#   define INTERFACES_DETECTOR_TYPES                                  \
        JettonWalletDetectorR, JettonMasterDetectorR,                 \
        NftItemDetectorR,  NftCollectionDetectorR,                    \
        GetGemsNftAuction, GetGemsNftFixPriceSale,                   \
        GetGemsNftFixPriceSaleV4,                                     \
        MultisigContract, MultisigOrder,                              \
        VestingContract, NominatorPoolContract,                       \
        TelemintContract, DedustPoolDetector
#endif


using Detector = InterfacesDetector<INTERFACES_DETECTOR_TYPES>;

struct ReloadShardStateContext {
  std::vector<ton::RootHash> state_root_hashes_;
  ton::BlockIdExt config_block_id_;
};

using ReloadShardStateContextPtr = std::shared_ptr<const ReloadShardStateContext>;

struct ShardStateData {
  AllShardStates shard_states_;
  block::gen::ShardStateUnsplit::Record sstate_;
  std::shared_ptr<block::ConfigInfo> config_;
};

struct Options {
  std::shared_ptr<td::Destructor> watcher_;
  std::uint32_t seqno_{0};
  td::actor::ActorId<PostgreSQLInsertManager> insert_manager_;
  pqxx::connection* snapshot_db_{nullptr};
  bool testnet_{false};
  int max_data_depth_{0};
  bool full_snapshot() const { return !account_addresses_ && index_account_states_ && index_interfaces_; }
  std::uint32_t batch_size_{1000};
  int max_parallel_batches_{8};
  std::uint32_t reload_shard_state_every_batches_{64};
  bool index_interfaces_{false};
  bool index_account_states_{false};
  // Accounts to scan in targeted mode.
  std::shared_ptr<const std::vector<block::StdAddress>> account_addresses_;
};

class ShardStateScanner;

class SmcScanner: public td::actor::Actor {
private:
  td::actor::ActorId<DbScanner> db_scanner_;
  Options options_;
public:
  SmcScanner(td::actor::ActorId<DbScanner> db_scanner, Options options) :
    db_scanner_(db_scanner), options_(options) {};

  void start_up() override;
  void got_block(schema::MasterchainBlockDataState block);
};
