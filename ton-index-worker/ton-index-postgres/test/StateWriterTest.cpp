#include "StateWriter.h"
#include "DbScanner.h"
#include "ActionDetector.h"
#include "BlockInterfacesDetector.h"
#include "smc-fixture.h"
#include "td/utils/base64.h"
#include "vm/boc.h"
#include "vm/cells/ExtCell.h"
#include "vm/cp0.h"

#include <atomic>
#include <iostream>
#include <random>

namespace {
using namespace td::actor;
using Address = block::StdAddress;

Address address(char ch) {
  return Address::parse("0:" + std::string(64, ch)).move_as_ok();
}

td::Bits256 hash(unsigned id) {
  return vm::CellBuilder{}.store_long(id, 32).finalize()->get_hash().bits();
}

struct Reads {
  std::atomic<unsigned> branches{0};
  std::atomic<unsigned> before_shared{0};
  bool fail = false;
};

struct LazyCell {
  td::Ref<vm::DataCell> value;
  std::shared_ptr<Reads> reads;

  static td::Result<td::Ref<vm::DataCell>> load_data_cell(const vm::Cell&, const LazyCell& extra) {
    auto& reads = *extra.reads;
    if (extra.value->size_refs()) {
      ++reads.branches;
      if (reads.fail) return td::Status::Error("Injected prefetch failure");
    } else {
      reads.before_shared = reads.branches.load();
    }
    return extra.value;
  }
};

td::Ref<vm::Cell> large_data(std::shared_ptr<Reads> reads = {}) {
  auto cell = [&](td::Ref<vm::DataCell> data) -> td::Ref<vm::Cell> {
    if (!reads) return data;
    td::uint8 depth[2];
    vm::DataCell::store_depth(depth, data->get_depth());
    return vm::ExtCell<LazyCell, LazyCell>::create(
        {data->get_level_mask(), data->get_hash().as_slice(), td::Slice(depth, 2)}, {data, reads}).move_as_ok();
  };
  auto shared = cell(vm::CellBuilder().store_long(42, 8).finalize());
  std::vector<td::Ref<vm::Cell>> level;
  for (unsigned i = 0; i < 1024; ++i) {
    level.push_back(cell(vm::CellBuilder().store_long(i, 16).store_ref(shared).finalize()));
  }
  while (level.size() > 1) {
    for (std::size_t i = 0; i < level.size(); i += 2) {
      level[i / 2] = vm::CellBuilder().store_ref(level[i + 1]).store_ref(level[i]).finalize();
    }
    level.resize(level.size() / 2);
  }
  return level.front();
}

ParsedBlockPtr fixture(unsigned seqno) {
  auto b = std::make_shared<ParsedBlock>();
  auto account = [&](char id, bool removed = false) {
    schema::AccountState a{};
    a.account = address(id);
    a.account_status = removed ? "nonexist" : "active";
    a.hash = hash(seqno + id);
    a.balance.grams = td::make_refint(seqno);
    if (id == '1') {
      a.balance.grams = td::dec_string_to_int256(std::string("1329227995784915872903807060280344575"));
      a.balance.extra_currencies[42] = td::make_refint(10000);
      a.timestamp = UINT32_MAX;
    } else if (id == '2') {
      a.balance.grams = td::make_refint(0);
    }
    a.last_trans_lt = seqno * 10;
    a.last_trans_hash = hash(seqno);
    if (!removed) {
      a.code = test_method_dispatcher(id == '8' ? 54321 : 12345, vm::CellBuilder().store_long(0x70, 8).finalize());
      if (id == '9') {
        // The same reference is unresolved at 101 and resolvable at 102.
        b->mc_block_.config_ = seqno == 101 ? test_smc_config(seqno) : test_smc_config(seqno, {a.code});
        a.code = test_library_reference(a.code);
      }
      a.code_hash = a.code->get_hash().bits();
      a.data = vm::CellBuilder().store_long(seqno, 32).finalize();
      a.data_hash = a.data->get_hash().bits();
    }
    b->account_states_.push_back(a);
    b->account_interfaces_[a.account] = {};
  };
  auto add = [&](auto value) {
    value.last_transaction_lt = seqno * 10;
    value.code_hash = hash(1);
    value.data_hash = hash(seqno);
    b->account_interfaces_[value.address].emplace_back(std::move(value));
  };
  auto nft = [&](char id, char owner, bool entry = true) {
    account(id);
    schema::NFTItemDataV2 n{};
    n.address = address(id);
    n.owner_address = address(owner);
    n.index = td::make_refint(id);
    n.collection_address = NftItemDetectorR::get_dot_ton_dns_root_addr();
    if (entry) {
      n.dns_entry.emplace().domain = "test.ton";
      n.dns_entry->wallet = address('e');
    }
    add(n);
  };
  auto sale = [&](char item) {
    account('3');
    schema::GetGemsNftFixPriceSaleData s{};
    s.address = address('3');
    s.nft_address = address(item);
    s.nft_owner_address = address('a');
    s.marketplace_address = s.marketplace_fee_address = s.royalty_address = address('e');
    add(s);
  };
  auto dns = [&](char id, char author, unsigned lt) {
    b->events_.emplace_back(schema::DnsWalletWrite{hash(lt), lt, address(id),
                                                  "0:" + std::string(64, author), id == '2' ? 0x1a0b9d51u : 0x4eb1f0f9u});
  };
  auto vest = [&](char id, bool empty) {
    account(id);
    schema::VestingData v{};
    v.address = address(id);
    v.vesting_sender_address = v.owner_address = address('e');
    if (!empty) v.whitelist.push_back(address('a'));
    add(v);
  };
  if (seqno == 101) {
    nft('1', '3');
    nft('2', '4');
    dns('1', 'c', 1009);
    dns('1', 'b', 1007);
    dns('2', 'b', 1005);
    nft('6', 'c');
    dns('6', 'e', 1008);
    vest('5', false);
    vest('9', false);
    account('8');
  } else if (seqno == 102) {
    sale('1');
    account('4');
    schema::GetGemsNftAuctionData a{};
    a.address = address('4');
    a.nft_addr = address('2');
    a.nft_owner = address('b');
    a.mp_addr = a.mp_fee_addr = a.royalty_fee_addr = address('f');
    add(a);
    account('8', true);
    account('6', true);
    vest('9', true);
  } else if (seqno == 103) {
    sale('6');
    nft('6', '3');
    account('5');
    schema::JettonWalletDataV2 w{};
    w.address = address('5');
    w.balance = td::make_refint(333);
    w.owner = w.jetton = address('e');
    add(w);
    // Earlier state arrives after the final one within this MC.
    auto earlier = b->account_states_.back();
    earlier.last_trans_lt--;
    earlier.balance.grams = td::make_refint(1);
    b->account_states_.push_back(earlier);
  } else if (seqno == 104) {
    account('4', true);
    nft('2', '4');
    dns('2', 'd', 1040);
  } else if (seqno == 105) {
    account('3', true);
    nft('1', '3', false);  // Optional DNS getter failed. Keep the author.
    // A write before destruction must not survive recreation in the same MC.
    nft('6', '3');
    dns('6', 'a', 1047);
    auto& tx = b->blocks_.emplace_back().transactions.emplace_back();
    tx.account = address('6');
    tx.lt = 1048;
    tx.end_status = schema::nonexist;
  }
  // 106 has no changes.
  return b;
}

template <typename Processor, typename... Args>
StartedTask<ParsedBlockPtr> process(Args... args) {
  auto [task, promise] = StartedTask<ParsedBlockPtr>::make_bridge();
  create_actor<Processor>("StateTestProcessor", std::move(args)..., std::move(promise)).release();
  return std::move(task);
}

Task<state::Blocks> read_node(std::string path, unsigned first, unsigned last) {
  auto db = create_actor<DbScanner>("Node", path, dbs_readonly);
  auto parser = create_actor<ParseManager>("Parser");
  state::Blocks result;
  for (auto mc = first; mc <= last; ++mc) {
    auto block = co_await ask(db, &DbScanner::fetch_seqno, mc);
    auto reader = co_await ask(db, &DbScanner::get_cell_db_reader);
    auto parsed = co_await ask(parser, &ParseManager::parse, mc, std::move(block), std::move(reader));
    parsed = co_await process<BlockInterfaceProcessor>(std::move(parsed));
    parsed = co_await process<ActionDetector>(mc, std::move(parsed));
    result.emplace(mc, std::move(parsed));
  }
  co_return result;
}

class Test final : public Actor {
 public:
  Test(std::string mode, std::string path, unsigned from, unsigned to, std::string epoch)
      : mode_(std::move(mode)), path_(std::move(path)), from_(from), to_(to), epoch_(std::move(epoch)) {}

 private:
  std::string mode_, path_;
  unsigned from_, to_;
  std::string epoch_;

  void start_up() override { run().start_immediate().detach(); }
  Task<td::Unit> run() {
    auto result = co_await scenario().wrap();
    if (result.is_error()) {
      LOG(ERROR) << result.move_as_error();
      std::_Exit(2);
    }
    SchedulerContext::get().stop();
    co_return td::Unit{};
  }

  Task<td::Unit> scenario() {
    state::WriterOptions options;
    options.chunk_size = 2;
    if (mode_ == "depth") options.max_data_depth = 8;
    if (mode_ == "limits") {
      options.buffer_blocks = 1;
      options.max_blocks = 2;
      options.max_changes = 2;
    }
    auto writer = create_actor<StateWriter>("StateWriter", options, state::Head{from_ - 1, epoch_});
    if (mode_ == "prefetch" || mode_ == "depth" || mode_ == "read-error") {
      auto reads = std::make_shared<Reads>();
      reads->fail = mode_ == "read-error";
      auto block = fixture(101);
      auto& account = block->account_states_.back();
      account.data = large_data(reads);
      account.data_hash = account.data->get_hash().bits();
      CHECK(co_await ask(writer, &StateWriter::push, 101u, std::move(block)));
      auto result = co_await ask(writer, &StateWriter::wait_until_committed, 101u).wrap();
      if (reads->fail) {
        CHECK(result.is_error() && reads->branches > 0);
      } else {
        result.ensure();
        if (mode_ == "depth") {
          CHECK(reads->branches == 0);
        } else {
          // A plain depth-first serialization reaches the shared child after just one branch.
          CHECK(reads->before_shared == 1024);
          std::cout << td::base64_encode(vm::std_boc_serialize(large_data()).move_as_ok()) << std::endl;
        }
      }
    } else if (mode_ == "full") {
      for (unsigned i = 357; i >= 101; --i) {
        CHECK(co_await ask(writer, &StateWriter::push, i, fixture(i)));
      }
      co_await ask(writer, &StateWriter::wait_until_committed, 357u);
    } else if (mode_ == "limits") {
      CHECK(co_await ask(writer, &StateWriter::push, 102u, fixture(102)));
      CHECK(!(co_await ask(writer, &StateWriter::push, 103u, fixture(103))));
      CHECK(co_await ask(writer, &StateWriter::push, 101u, fixture(101)));
      co_await ask(writer, &StateWriter::wait_until_committed, 102u);
    } else if (mode_ == "cancel") {
      auto waiter = ask(writer, &StateWriter::wait_until_committed, 102u);
      co_await ask(writer, &StateWriter::push, 102u, fixture(102));
      co_await ask(writer, &StateWriter::cancel, td::Status::Error("leadership lost"));
      CHECK((co_await std::move(waiter).wrap()).is_error());
    } else if (mode_ == "stream") {
      auto done = ask(writer, &StateWriter::wait_until_committed, 106u);
      for (unsigned i : {101, 103, 102, 106, 104, 105}) {
        CHECK(co_await ask(writer, &StateWriter::push, i, fixture(i)));
      }
      co_await std::move(done);
    } else if (mode_ == "failure" || mode_ == "lost" || mode_ == "missing" || mode_ == "orphan") {
      auto block = fixture(101);
      if (mode_ == "missing") block->account_interfaces_.clear();
      if (mode_ == "orphan") {
        auto& tx = block->blocks_.emplace_back().transactions.emplace_back();
        tx.account = address('f');
        tx.lt = 1010;
      }
      auto later = ask(writer, &StateWriter::wait_until_committed, 102u);
      co_await ask(writer, &StateWriter::push, 101u, std::move(block));
      auto result = co_await ask(writer, &StateWriter::wait_until_committed, 101u).wrap();
      CHECK(result.is_error());
      if (mode_ == "lost") CHECK(result.error().code() == pg::CommitUnknown);
      LOG(INFO) << "Expected failure: " << result.move_as_error();
      CHECK((co_await std::move(later).wrap()).is_error());
    } else {
      state::Blocks blocks;
      if (path_.empty()) {
        for (auto i = from_; i <= to_; ++i) blocks.emplace(i, fixture(i));
      } else {
        blocks = co_await read_node(path_, from_, to_);
      }
      std::mt19937 random(42);
      const bool single = mode_ == "single" || mode_ == "reconnect";
      for (auto next = from_; next <= to_;) {
        const unsigned length = single ? 1 : mode_ == "random" ? 1 + random() % 7 : 64;
        const unsigned high = std::min(to_, next + length - 1);
        auto complete = ask(writer, &StateWriter::wait_until_committed, high);
        auto first = ask(writer, &StateWriter::wait_until_committed, next);
        // Reverse delivery forces precisely one contiguous range when next arrives.
        for (auto i = high; i >= next; --i) CHECK(co_await ask(writer, &StateWriter::push, i, blocks.at(i)));
        co_await std::move(first);
        co_await std::move(complete);
        if (mode_ == "reconnect" && next == from_) {
          // Let the poll actor observe EOF between the two transactions.
          co_await coro_sleep(td::Timestamp::in(0.5));
        }
        CHECK(co_await ask(writer, &StateWriter::push, high, blocks.at(high)));
        co_await ask(writer, &StateWriter::wait_until_committed, high);
        next = high + 1;
      }
    }
    co_return td::Unit{};
  }
};
}  // namespace

int main(int argc, char** argv) {
  CHECK(argc == 2 || argc == 5);
  CHECK(vm::init_op_cp0());
  const auto from = argc == 5 ? std::stoul(argv[3]) : 101;
  const auto to = argc == 5 ? std::stoul(argv[4]) : 106;
  const auto* epoch = std::getenv("WRITER_EPOCH");
  CHECK(epoch && from > 0 && from <= to && to <= INT32_MAX);
  Scheduler scheduler({6});
  scheduler.run_in_context([&] {
    create_actor<Test>("Test", argv[1], argc == 5 ? argv[2] : "", from, to, epoch).release();
  });
  scheduler.run();
}
