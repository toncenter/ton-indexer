#include "StateDelta.h"

#include "AccountStateHistory.h"
#include "StateRows.h"
#include "parse_contract_methods.h"
#include "postgresql_tools.h"
#include "smc-interfaces/Tokens.h"
#include "td/utils/HashSet.h"

#include <algorithm>
#include <unordered_map>

namespace state {
namespace {
using namespace td::actor;
using Address = block::StdAddress;

struct Change {
  std::uint32_t seqno;
  const schema::AccountState* account;
  const std::vector<schema::BlockchainInterfaceV2>* interfaces;
  bool clear_dns = false;
  const schema::DnsWalletWrite* writer = nullptr;
  std::uint32_t writer_seqno = 0;
};

struct Code {
  td::Ref<vm::Cell> cell;
  std::vector<const block::ConfigInfo*> configs;
};

// Input owns all referenced cells and interface/event rows until every CPU job finishes.
struct Delta {
  Blocks input;
  std::vector<Change> changes;
  std::vector<Code> codes;
};

void fold(Delta& delta) {
  std::unordered_map<Address, Change> changes;
  std::unordered_map<td::Bits256, Code> codes;
  for (const auto& [seqno, parsed] : delta.input) {
    auto states = account_history::final_states(*parsed);
    std::unordered_map<Address, std::uint64_t> destroyed;
    for (const auto& shard : parsed->blocks_) {
      if (shard.workchain == -1 && shard.seqno != seqno) throw std::runtime_error("Incorrect state MC height");
      for (const auto& tx : shard.transactions) {
        const auto it = states.find(tx.account);
        // The historical parser can lack intermediate cells. Never move W
        // past a missing or stale final state.
        if (it == states.end() || it->second->last_trans_lt < tx.lt ||
            (it->second->last_trans_lt == tx.lt && it->second->hash != tx.account_state_hash_after)) {
          throw std::runtime_error("Missing final account state at MC " + std::to_string(seqno));
        }
        if (tx.end_status == schema::nonexist) {
          auto& lt = destroyed[tx.account];
          lt = std::max(lt, tx.lt);
        }
      }
    }
    for (const auto& [address, account] : states) {
      auto found = parsed->account_interfaces_.find(address);
      if (found == parsed->account_interfaces_.end()) {
        throw std::runtime_error("Missing interface detection at MC " + std::to_string(seqno));
      }
      auto& change = changes[address];
      change.seqno = seqno;
      change.account = account;
      change.interfaces = &found->second;
      if (account->code_hash) {
        if (account->code.is_null()) throw std::runtime_error("Missing code cell");
        // Code and method dictionaries are append-only. Preserve even code
        // observed only between two updates to the same account.
        auto& code = codes.try_emplace(*account->code_hash, account->code).first->second;
        // A library may only become available later in the range.
        auto* config = parsed->mc_block_.config_.get();
        if (code.configs.empty() || code.configs.back() != config) code.configs.push_back(config);
      }
      bool dns = false;
      for (const auto& iface : *change.interfaces) {
        // An optional DNS getter can fail without changing the wallet writer.
        if (const auto* item = std::get_if<schema::NFTItemDataV2>(&iface)) {
          dns |= NftItemDetectorR::is_dns_collection(item->collection_address);
        }
      }
      if (!dns || destroyed.contains(address) || account->account_status == "nonexist") {
        change.clear_dns = true;
        change.writer = nullptr;
      }
    }
    for (const auto& event : parsed->events_) {
      const auto* write = std::get_if<schema::DnsWalletWrite>(&event);
      if (!write) continue;
      const auto& address = write->nft_item_address;
      if (!states.contains(address)) throw std::runtime_error("DNS write without account state");
      auto& change = changes.at(address);
      auto reset = destroyed.find(address);
      if (change.account->account_status == "nonexist" ||
          (reset != destroyed.end() && write->transaction_lt <= reset->second)) continue;
      if (!change.writer || change.writer->transaction_lt < write->transaction_lt) {
        change.writer = write;
        change.writer_seqno = seqno;
      }
    }
  }
  delta.changes.reserve(changes.size());
  for (auto& [_, change] : changes) delta.changes.push_back(change);
  delta.codes.reserve(codes.size());
  for (auto& [_, code] : codes) delta.codes.push_back(std::move(code));
}

using Cells = std::vector<td::Ref<vm::Cell>>;

Task<td::Unit> load_cells(std::shared_ptr<const Cells> cells, std::size_t part, std::size_t parts) {
  constexpr std::size_t reads_per_turn = 64;
  std::size_t reads = 0;
  for (std::size_t i = part; i < cells->size(); i += parts) {
    co_await (*cells)[i]->load_cell();
    if (++reads == reads_per_turn) {
      co_await yield_on_current();
      reads = 0;
    }
  }
  co_return td::Unit{};
}

Task<td::Unit> prefetch_data(const Delta& delta, const WriterOptions& options) {
  constexpr unsigned min_depth = 10;
  constexpr std::size_t min_parallel_reads = 16;
  if (options.parallelism < 2) co_return td::Unit{};

  Cells level;
  for (const auto& change : delta.changes) {
    const auto& a = *change.account;
    if (a.account_status != "nonexist" && store_account_data(a, options.max_data_depth) &&
        a.data->get_depth() >= min_depth) {
      level.push_back(a.data);
    }
  }

  // Warm the original lazy cells. The BOC serializer still walks the original references.
  td::HashSet<vm::CellHash> seen;
  Cells next, missing;
  while (!level.empty()) {
    missing.clear();
    for (const auto& cell : level) {
      if (!cell->is_loaded()) missing.push_back(cell);
    }
    if (missing.size() >= min_parallel_reads) {
      auto cells = std::make_shared<const Cells>(std::move(missing));
      const auto parts = std::min(options.parallelism, cells->size());
      std::vector<StartedTask<td::Unit>> jobs;
      for (std::size_t i = 0; i < parts; ++i) {
        jobs.push_back(spawn_actor("PrefetchCells", load_cells(cells, i, parts)));
      }
      for (auto& job : jobs) co_await std::move(job);
    }
    next.clear();
    for (const auto& cell : level) {
      auto loaded = co_await cell->load_cell();
      for (unsigned i = 0; i < loaded.data_cell->size_refs(); ++i) {
        auto child = loaded.data_cell->get_ref(i);
        if (seen.insert(child->get_hash()).second) next.push_back(std::move(child));
      }
    }
    level.swap(next);
  }
  co_return td::Unit{};
}

Task<AccountRows> prepare_part(std::shared_ptr<const Delta> delta, std::size_t part, std::size_t parts, int depth) {
  AccountRows rows;
  try {
    for (std::size_t i = part; i < delta->changes.size(); i += parts) {
      const auto& change = delta->changes[i];
      if (change.account->account_status != "nonexist") rows.add(*change.account, change.seqno, depth);
    }
    for (std::size_t i = part; i < delta->codes.size(); i += parts) {
      const auto& code = delta->codes[i];
      ContractCode row{td::Bits256(code.cell->get_hash().bits()), code.cell, {}};
      for (const auto* config : code.configs) {
        auto methods = parse_contract_methods(code.cell, config);
        if (methods.is_ok()) {
          row.methods = methods.move_as_ok();
          break;
        }
      }
      rows.add(row);
    }
  } catch (const std::exception& e) {
    co_return td::Status::Error("Preparing account state: " + std::string(e.what()));
  }
  co_return rows;
}

struct VersionedTable {
  const char* name;
  const char* key = "address";
};

constexpr VersionedTable versioned_tables[] = {
    {"latest_account_states", "account"}, {"jetton_masters"}, {"jetton_wallets"}, {"nft_collections"},
    {"nft_items"}, {"getgems_nft_sales"}, {"getgems_nft_auctions"}, {"multisig"}, {"multisig_orders"},
    {"vesting_contracts"}, {"telemint_nft_items"}, {"dex_pools"}, {"nominator_pools"},
    {"dns_entries", "nft_item_address"}, {"vesting_whitelist", "vesting_contract_address"}};

std::string prune_sql() {
  // Each DELETE touches a different table and reads the same set of changed addresses.
  std::string sql;
  for (const auto& [table, key] : versioned_tables) {
    sql += sql.empty() ? "WITH " : ", ";
    sql += std::string("prune_") + table + " AS (DELETE FROM " + table +
           " t USING pg_temp.state_changes c WHERE t." + key + "=c.address AND t.source_mc_seqno<c.seqno)";
  }
  return sql + " DELETE FROM dns_wallet_writers d USING pg_temp.state_changes c "
               "WHERE d.nft_item_address=c.address AND c.clear_dns";
}

void prepare_changes(PreparedCopyBatch& batch, const Delta& delta) {
  CopyTextRows changed;
  std::vector<InterfaceRow> interfaces;
  PopulateTableStream writers(batch, "dns_wallet_writers",
      {"nft_item_address", "writer", "write_lt", "write_tx_hash", "write_op", "source_mc_seqno"}, 1000);
  writers.setConflictDoUpdate({"nft_item_address"}, "dns_wallet_writers.source_mc_seqno <= EXCLUDED.source_mc_seqno");
  for (const auto& change : delta.changes) {
    const auto& address = change.account->account;
    changed.write(std::make_tuple(address, change.seqno, change.clear_dns));
    if (change.account->account_status == "nonexist") continue;
    for (const auto& iface : *change.interfaces) {
      std::visit([&](const auto& value) {
        if (value.address != address) throw std::runtime_error("Mismatched state interface address");
        interfaces.push_back({change.seqno, value});
      }, iface);
    }
    if (const auto* w = change.writer) {
      const std::string op = w->op == 0x1a0b9d51 ? "edit_content" : "change_dns_record";
      writers.insert_row(std::make_tuple(address, w->writer, w->transaction_lt, w->transaction_hash, op, change.writer_seqno));
    }
  }

  auto sql = [&](std::string query) { batch.commands.push_back({std::move(query), {}}); };
  batch.append("pg_temp.state_changes", "address,seqno,clear_dns", "", changed.take());

  // Remember old links before upserts. A market can disappear or switch
  // to another NFT without either item itself changing in the range.
  const std::string links = R"SQL(
      INSERT INTO pg_temp.affected_items
      SELECT s.nft_address FROM pg_temp.state_changes c JOIN getgems_nft_sales s USING (address)
      UNION ALL
      SELECT a.nft_addr FROM pg_temp.state_changes c JOIN getgems_nft_auctions a USING (address)
  )SQL";
  sql(links);
  append_interfaces(batch, interfaces, true);
  // Only the surviving rows were refreshed to the address's own height.
  // This also drops stale interfaces after destruction and recreation,
  // without DELETE+INSERT of surviving rows (and their pagination IDs).
  static const auto prune = prune_sql();
  sql(prune);
  writers.finish();

  sql(links);
  // source_mc_seqno versions the NFT contract. Recomputing a derived owner
  // must not turn a market change into a new version of that contract.
  sql(R"SQL(
    WITH touched AS (
      SELECT address FROM pg_temp.affected_items UNION SELECT address FROM pg_temp.state_changes
    ), owners AS (
      SELECT n.address, COALESCE(s.nft_owner_address, a.nft_owner, n.owner_address) AS owner
      FROM touched t JOIN nft_items n USING (address)
      LEFT JOIN getgems_nft_sales s ON s.address=n.owner_address AND s.nft_address=n.address AND NOT s.destroyed
      LEFT JOIN getgems_nft_auctions a ON a.address=n.owner_address AND a.nft_addr=n.address AND NOT a.destroyed
    )
    UPDATE nft_items n SET real_owner=o.owner FROM owners o
    WHERE n.address=o.address AND n.real_owner IS DISTINCT FROM o.owner
  )SQL");
}
}  // namespace

std::string init_session_sql() {
  std::string sql = R"SQL(DO $init$ BEGIN
    CREATE TEMP TABLE state_changes (address tonaddr PRIMARY KEY, seqno int, clear_dns bool) ON COMMIT DELETE ROWS;
    CREATE TEMP TABLE affected_items (address tonaddr) ON COMMIT DELETE ROWS;
  )SQL";
  auto stage = [&](const std::string& table) {
    sql += "CREATE TEMP TABLE stage_" + table + " ON COMMIT DELETE ROWS AS SELECT * FROM " + table + " WITH NO DATA;\n";
  };
  for (const auto& table : versioned_tables) stage(table.name);
  for (const auto* table : {"account_codes", "contract_methods", "dns_wallet_writers"}) stage(table);
  return sql + "END $init$";
}

Task<PreparedCopyBatch> prepare_delta(Blocks blocks, WriterOptions options) {
  auto delta = std::make_shared<Delta>();
  delta->input = std::move(blocks);
  PreparedCopyBatch batch{.session_staging = true};
  try {
    fold(*delta);
    if (delta->changes.empty()) co_return batch;
    co_await prefetch_data(*delta, options);
    const auto parts = std::min(options.parallelism, 1 + (delta->changes.size() - 1) / options.chunk_size);
    std::vector<StartedTask<AccountRows>> jobs;
    for (std::size_t i = 0; i < parts; ++i) {
      jobs.push_back(spawn_actor("PrepareStateAccounts", prepare_part(delta, i, parts, options.max_data_depth)));
    }
    PreparedCopyBatch links{.session_staging = true};
    prepare_changes(links, *delta);
    std::vector<AccountRows> accounts;
    for (auto& job : jobs) accounts.push_back(co_await std::move(job));
    append_accounts(batch, std::move(accounts));
    for (auto& cmd : links.commands) batch.commands.push_back(std::move(cmd));
  } catch (const std::exception& e) {
    co_return td::Status::Error("Preparing state delta: " + std::string(e.what()));
  }
  co_return batch;
}

}  // namespace state
