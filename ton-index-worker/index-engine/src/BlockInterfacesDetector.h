#include <td/actor/actor.h>
#include <block/block.h>
#include <optional>
#include <set>
#include <unordered_set>
#include "IndexData.h"
#include "parse_contract_methods.h"
#include "smc-interfaces/InterfacesDetector.h"
#include "smc-interfaces/ParentAccountCache.h"
#include "smc-interfaces/DexPools.h"

using AllShardStates = std::vector<td::Ref<vm::Cell>>;
using FullDetector = InterfacesDetector<JettonWalletDetectorR, JettonMasterDetectorR,
                                     NftItemDetectorR, NftCollectionDetectorR,
                                     GetGemsNftAuction, GetGemsNftFixPriceSale,
                                     GetGemsNftFixPriceSaleV4,
                                     MultisigContract, MultisigOrder,
                                     VestingContract, NominatorPoolContract,
                                     TelemintContract, DedustPoolDetector, StonfiPoolDetector>;

class BlockInterfaceProcessor: public td::actor::Actor {
private:
    ParsedBlockPtr block_;
    td::Promise<ParsedBlockPtr> promise_;
    std::unordered_map<block::StdAddress, std::vector<schema::BlockchainInterfaceV2>> interfaces_{};
    std::unordered_map<block::StdAddress, TokenDetectionStatus> token_detection_;
    std::unordered_multimap<td::Bits256, uint64_t> contract_methods_{};
    std::vector<schema::DexPoolSnapshot> dex_pool_snapshots_{};
    std::unordered_set<block::StdAddress> dex_removed_{};  // pools whose newest state in this block removes them
    td::Timer timer_{true};
    std::shared_ptr<ParentAccountCache> parents_;
    std::shared_ptr<const ParentAccountView> parent_view_;
    // nullopt is the normal all-accounts path. An empty selection means none.
    std::optional<std::set<td::Bits256>> trace_ids_;
public:
    BlockInterfaceProcessor(ParsedBlockPtr block, td::Promise<ParsedBlockPtr> promise,
                            std::shared_ptr<ParentAccountCache> parents = {},
                            std::shared_ptr<const ParentAccountView> parent_view = {},
                            std::optional<std::set<td::Bits256>> trace_ids = std::nullopt) :
        block_(std::move(block)), promise_(std::move(promise)),
        parents_(std::move(parents)), parent_view_(std::move(parent_view)), trace_ids_(std::move(trace_ids)) {}

    void start_up() override;
    void process_address_interfaces(block::StdAddress address, std::vector<typename FullDetector::DetectedInterface> interfaces,
                                     td::Bits256 code_hash, td::Bits256 data_hash, uint64_t last_trans_lt, uint32_t last_trans_now,
                                     TokenDetectionStatus token_detection, td::Promise<td::Unit> promise);
    void finish(td::Result<td::Unit> status);
};
