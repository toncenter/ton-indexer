#include "PostgreSQLInserter.h"
#include "vm/cells/CellBuilder.h"

namespace {
using namespace td::actor;

block::StdAddress address(char digit) {
  return block::StdAddress::parse("0:" + std::string(64, digit)).move_as_ok();
}

std::vector<InsertData> items() {
  schema::NFTItemDataV2 item{};
  item.address = address('1');
  item.owner_address = address('3');
  item.index = td::make_refint(42);
  item.content.emplace()["name"] = "first\nitem";
  item.dns_entry.emplace();
  item.dns_entry->domain = "example.ton";
  item.dns_entry->wallet = address('2');
  schema::NFTItemDataV2 second{};
  second.address = address('2');
  second.owner_address = address('4');
  schema::NFTItemDataV2 direct{};
  direct.address = address('5');
  direct.owner_address = address('6');

  schema::TelemintData token{};
  token.address = item.address;
  token.token_name = "example";
  token.royalty_destination = address('7');
  return {item, second, direct, token};
}

std::vector<InsertData> markets() {
  schema::GetGemsNftFixPriceSaleV4Data sale{};
  sale.address = address('3');
  sale.nft_address = address('1');
  sale.nft_owner_address = address('7');
  sale.marketplace_address = sale.marketplace_fee_address = sale.royalty_address = address('9');
  sale.jetton_price_dict["test"] = "123";
  sale.sold_query_id = UINT64_MAX;
  schema::GetGemsNftAuctionData auction{};
  auction.address = address('4');
  auction.nft_addr = address('2');
  auction.nft_owner = address('8');
  auction.mp_addr = auction.mp_fee_addr = auction.royalty_fee_addr = address('9');
  std::vector<InsertData> rows{sale, auction};
  auto add = [&](char digit, td::RefInt256 key) {
    auction.address = address(digit);
    auction.public_key = std::move(key);
    rows.emplace_back(auction);
  };
  add('5', td::make_refint(0));
  add('6', td::make_refint(255));
  add('7', td::hex_string_to_int256(std::string(64, 'f')));
  add('8', td::make_refint(-1));
  add('9', td::make_refint(1) << 256);
  return rows;
}

std::vector<InsertData> other_interfaces(bool empty) {
  schema::VestingData vest{};
  vest.address = address('1');
  vest.vesting_sender_address = vest.owner_address = address('2');
  if (!empty) vest.whitelist = {address('3'), address('4')};
  schema::MultisigContractData multi{};
  multi.address = address('2');
  multi.signers = {address('4'), address('5')};
  schema::MultisigOrderData order{};
  order.address = address('3');
  order.multisig_address = multi.address;
  order.signers = multi.signers;
  order.order = vm::CellBuilder{}.store_long(123, 32).finalize();
  schema::NominatorPoolData pool{};
  pool.address = address('4');
  pool.validator_address = address('5');
  pool.nominators = {{address('6'), td::make_refint(99), td::make_refint(42)}};
  schema::DedustPoolData dex{};
  dex.address = address('7');
  dex.is_stable = true;
  dex.fee = 0.01;
  schema::JettonMasterDataV2 master{};
  master.address = address('8');
  master.total_supply = td::make_refint(100);
  schema::JettonWalletDataV2 wallet{};
  wallet.address = address('9');
  wallet.jetton = master.address;
  wallet.owner = address('a');
  wallet.balance = td::make_refint(50);
  schema::NFTCollectionDataV2 collection{};
  collection.address = address('b');
  collection.next_item_index = td::make_refint(1);
  return {vest, multi, order, pool, dex, master, wallet, collection};
}

class Test final : public Actor {
 public:
  explicit Test(std::string mode) : mode_(std::move(mode)) {}
 private:
  std::string mode_;

  void start_up() override { run().start_immediate().detach(); }

  Task<td::Unit> run() {
    ScannerInsertConfig config;
    config.source_mc_seqno = mode_ == "empty" ? 102 : 101;
    auto manager = create_actor<PostgreSQLInsertManager>("TestManager", config);
    auto write = [&](std::vector<InsertData> batch) -> Task<td::Unit> {
      co_await ask(manager.get(), &PostgreSQLInsertManager::insert_data, std::move(batch));
      co_return td::Unit{};
    };
    if (mode_ == "reject") {
      auto data = other_interfaces(false);
      for (auto& item : items()) data.push_back(std::move(item));
      auto result = co_await write(std::move(data)).wrap();
      CHECK(result.is_error() && pg::sqlstate(result.error()) == "23514");
    } else if (mode_ == "empty") {
      co_await write(other_interfaces(true));
    } else {
      const bool first = mode_ == "items-first";
      co_await write(first ? items() : markets());
      co_await write(first ? markets() : items());
      co_await write(other_interfaces(false));
    }
    SchedulerContext::get().stop();
    co_return td::Unit{};
  }
};
}  // namespace

int full_scan_test(const std::string& mode);

int main(int argc, char** argv) {
  CHECK(argc == 2);
  if (std::string_view(argv[1]).starts_with("scan-")) return full_scan_test(argv[1]);
  td::actor::Scheduler scheduler({3});
  scheduler.run_in_context([&] { td::actor::create_actor<Test>("SnapshotTest", argv[1]).release(); });
  scheduler.run();
}
