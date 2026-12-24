#pragma once
#include <block/block.h>
#include <td/actor/actor.h>
#include <mc-config.h>

using AllShardStates = std::vector<td::Ref<vm::Cell>>;
class AccountLookupContext;

// Per-address probes from the normal detector run. Unknown includes failed
// getters/lookups; only a proven non-match is false.
struct TokenDetectionStatus {
  std::optional<bool> jetton_wallet;
  std::optional<bool> nft_item;
};

class JettonWalletDetectorR: public td::actor::Actor {
public:
  static constexpr unsigned long long DATA_METHOD_ID = 97026;
  // A proven non-match, as opposed to an unavailable/invalid getter result.
  static constexpr int NOT_JETTON_WALLET = 11001;
  struct Result {
    td::RefInt256 balance;
    block::StdAddress address;
    block::StdAddress owner;
    block::StdAddress jetton;
    std::optional<bool> mintless_is_claimed;
  };

  JettonWalletDetectorR(block::StdAddress address, 
                       td::Ref<vm::Cell> code_cell,
                       td::Ref<vm::Cell> data_cell, 
                       AllShardStates shard_states,
                       std::shared_ptr<block::ConfigInfo> config,
                       td::Promise<Result> promise,
                       std::shared_ptr<AccountLookupContext> lookup = nullptr);

  void start_up() override;

  static td::Result<Result> detect(const block::StdAddress& address,
                                   const td::Ref<vm::Cell>& code_cell,
                                   const td::Ref<vm::Cell>& data_cell,
                                   const AllShardStates& shard_states,
                                   const std::shared_ptr<block::ConfigInfo>& config,
                                   AccountLookupContext* lookup = nullptr);

private:
  block::StdAddress address_;
  td::Ref<vm::Cell> code_cell_;
  td::Ref<vm::Cell> data_cell_;
  AllShardStates shard_states_;
  std::shared_ptr<block::ConfigInfo> config_;
  td::Promise<Result> promise_;
  std::shared_ptr<AccountLookupContext> lookup_;
};

class JettonMasterDetectorR: public td::actor::Actor {
public:
  struct Result {
    block::StdAddress address;
    td::RefInt256 total_supply;
    bool mintable;
    std::optional<block::StdAddress> admin_address;
    std::optional<std::map<std::string, std::string>> jetton_content;
    vm::CellHash jetton_wallet_code_hash;
  };

  JettonMasterDetectorR(block::StdAddress address, 
                       td::Ref<vm::Cell> code_cell,
                       td::Ref<vm::Cell> data_cell, 
                       AllShardStates shard_states,
                       std::shared_ptr<block::ConfigInfo> config,
                       td::Promise<Result> promise);

  void start_up() override;

private:
  block::StdAddress address_;
  td::Ref<vm::Cell> code_cell_;
  td::Ref<vm::Cell> data_cell_;
  AllShardStates shard_states_;
  std::shared_ptr<block::ConfigInfo> config_;
  td::Promise<Result> promise_;
};

class NftItemDetectorR: public td::actor::Actor {
public:
  static constexpr unsigned long long DATA_METHOD_ID = 102351;
  static constexpr int NOT_NFT_ITEM = 11002;
  struct Result {
    struct DNSEntry {
      std::string domain;
      std::optional<block::StdAddress> wallet;
      std::optional<block::StdAddress> next_resolver;
      std::optional<td::Bits256> site_adnl;
      std::optional<td::Bits256> storage_bag_id;
      std::optional<block::StdAddress> max_bid_address;
      td::RefInt256 max_bid_amount;
      std::optional<uint64_t> auction_end_time;
      std::optional<uint64_t> last_fill_up_time;
    };
    block::StdAddress address;
    bool init;
    td::RefInt256 index;
    std::optional<block::StdAddress> collection_address;
    std::optional<block::StdAddress> owner_address;
    std::optional<std::map<std::string, std::string>> content;
    std::optional<DNSEntry> dns_entry;
  };

  static bool is_testnet;
  static block::StdAddress get_dot_ton_dns_root_addr();
  static bool is_dot_ton_dns_root_addr(const block::StdAddress& addr);
  static std::optional<block::StdAddress> dot_t_dot_me_dns_root_addr();
  static bool is_dns_collection(const std::optional<block::StdAddress>& collection) {
    return collection && (*collection == get_dot_ton_dns_root_addr() || collection == dot_t_dot_me_dns_root_addr());
  }

  NftItemDetectorR(block::StdAddress address, 
                       td::Ref<vm::Cell> code_cell,
                       td::Ref<vm::Cell> data_cell, 
                       AllShardStates shard_states,
                       std::shared_ptr<block::ConfigInfo> config,
                       td::Promise<Result> promise,
                       std::shared_ptr<AccountLookupContext> lookup = nullptr);

  void start_up() override;

  static td::Result<Result> detect(const block::StdAddress& address,
                                   const td::Ref<vm::Cell>& code_cell,
                                   const td::Ref<vm::Cell>& data_cell,
                                   const AllShardStates& shard_states,
                                   const std::shared_ptr<block::ConfigInfo>& config,
                                   AccountLookupContext* lookup = nullptr);

private:
  void process_domain_and_dns_data(const block::StdAddress& root_address, const std::function<td::Result<std::string>()>& get_domain_function, Result& item_data);
  td::Result<NftItemDetectorR::Result::DNSEntry> get_dns_entry_data();
  td::Status get_auction_info(Result::DNSEntry& entry);
  td::Status get_last_fill_up_time(Result::DNSEntry& entry);
  td::Result<std::string> get_ton_domain();
  td::Result<std::string> get_t_me_domain();

  std::shared_ptr<AccountLookupContext> lookup_;

  block::StdAddress address_;
  td::Ref<vm::Cell> code_cell_;
  td::Ref<vm::Cell> data_cell_;
  AllShardStates shard_states_;
  std::shared_ptr<block::ConfigInfo> config_;
  td::Promise<Result> promise_;

};

class NftCollectionDetectorR: public td::actor::Actor {
public:
  struct Result {
    block::StdAddress address;
    td::RefInt256 next_item_index;
    std::optional<block::StdAddress> owner_address;
    std::optional<std::map<std::string, std::string>> collection_content;
  };

  NftCollectionDetectorR(block::StdAddress address,
                       td::Ref<vm::Cell> code_cell,
                       td::Ref<vm::Cell> data_cell,
                       AllShardStates shard_states,
                       std::shared_ptr<block::ConfigInfo> config,
                       td::Promise<Result> promise);

  void start_up() override;

private:
  block::StdAddress address_;
  td::Ref<vm::Cell> code_cell_;
  td::Ref<vm::Cell> data_cell_;
  AllShardStates shard_states_;
  std::shared_ptr<block::ConfigInfo> config_;
  td::Promise<Result> promise_;
};

class DedustPoolDetector: public td::actor::Actor {
public:
  struct Result {
    block::StdAddress address;
    int version{0};
    std::optional<block::StdAddress> asset_1;
    std::optional<block::StdAddress> asset_2;
    bool is_stable{false};
    bool is_locked{false};  // V2: the pool is not ready (status != 2), so it does not trade
    td::RefInt256 rate_1;   // V1 stable: reserve scaling factor (10^(36 - decimals), adjustable)
    td::RefInt256 rate_2;
    td::RefInt256 reserve_1;
    td::RefInt256 reserve_2;
    double fee{0};
    td::RefInt256 fee_numerator;  // raw trade fee: V1 get_trade_fee(), V2 base fee in basis points
    td::RefInt256 fee_denominator;
    td::Ref<vm::CellSlice> asset_1_slice;
    td::Ref<vm::CellSlice> asset_2_slice;
  };

  DedustPoolDetector(block::StdAddress address,
                     td::Ref<vm::Cell> code_cell,
                     td::Ref<vm::Cell> data_cell,
                     AllShardStates shard_states,
                     std::shared_ptr<block::ConfigInfo> config,
                     td::Promise<Result> promise,
                     std::shared_ptr<AccountLookupContext> lookup = nullptr);

  void start_up() override;

  static td::Result<Result> detect(const block::StdAddress& address,
                                   const td::Ref<vm::Cell>& code_cell,
                                   const td::Ref<vm::Cell>& data_cell,
                                   const AllShardStates& shard_states,
                                   const std::shared_ptr<block::ConfigInfo>& config,
                                   AccountLookupContext* lookup = nullptr);

  static td::Status verify_identity(const block::StdAddress& address,
                                    const td::Ref<vm::Cell>& data_cell,
                                    const AllShardStates& shard_states,
                                    const std::shared_ptr<block::ConfigInfo>& config,
                                    const Result& data, AccountLookupContext* lookup = nullptr);

  // V1 stable: sets rate_1 and rate_2 from the storage; leaves them null if the layout or the reserves do not match.
  static void read_stable_rates(const td::Ref<vm::Cell>& data_cell, Result& data);

private:
  std::shared_ptr<AccountLookupContext> lookup_;
  static td::Status read_pool(const block::StdAddress& address,
                              const td::Ref<vm::Cell>& code_cell,
                              const td::Ref<vm::Cell>& data_cell,
                              const std::shared_ptr<block::ConfigInfo>& config,
                              Result& data);

  block::StdAddress address_;
  td::Ref<vm::Cell> code_cell_;
  td::Ref<vm::Cell> data_cell_;
  AllShardStates shard_states_;
  std::shared_ptr<block::ConfigInfo> config_;
  td::Promise<Result> promise_;
};
