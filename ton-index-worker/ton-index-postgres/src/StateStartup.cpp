#include "StateStartup.h"

#include "LeaderLease.h"
#include <pqxx/pqxx>

namespace state {
namespace {
bool populated(pqxx::work& txn) {
  for (auto table : {"_ton_state_snapshot", "_ton_state_scan_ranges", "latest_account_states", "account_codes",
                     "contract_methods", "jetton_masters", "jetton_wallets", "nft_items", "nft_collections",
                     "getgems_nft_sales", "getgems_nft_auctions", "dns_entries", "dns_wallet_writers", "multisig",
                     "multisig_orders", "vesting_contracts", "vesting_whitelist", "telemint_nft_items",
                     "dex_pools", "nominator_pools"}) {
    if (!txn.exec(std::string("SELECT 1 FROM ") + table + " LIMIT 1").empty()) return true;
  }
  return false;
}

Startup prepare(pqxx::work& history, pqxx::work& state, const std::string& leader, std::int32_t from) {
  if (!state.query_value<bool>("SELECT pg_try_advisory_xact_lock(5525326, 1405)")) {
    throw std::runtime_error("State snapshot operation in progress");
  }
  const auto previous = state.exec("SELECT value, writer_epoch::text, live_from, incomplete "
                                   "FROM _ton_state_watermark WHERE id=1");
  if (history.exec(kCheckLeader, pqxx::params{leader}).empty()) {
    throw std::runtime_error("Lost leadership before state takeover");
  }
  const auto progress = history.exec("SELECT finalized_mc_seqno FROM _ton_indexer_progress WHERE id=1");
  if (progress.empty() && !history.exec("SELECT 1 FROM blocks LIMIT 1").empty()) {
    throw std::runtime_error("Missing progress on populated history");
  }

  pqxx::result head;
  if (previous.empty()) {
    if (!progress.empty() || populated(state)) {
      throw std::runtime_error("Missing watermark on populated databases or unpublished snapshot");
    }
    if (from <= 0) throw std::runtime_error("Quick start requires --from N");
    head = state.exec("INSERT INTO _ton_state_watermark(id,value,writer_epoch,live_from,incomplete) "
                      "VALUES(1,$1::integer-1,gen_random_uuid(),$1,true) RETURNING value,writer_epoch::text",
                      pqxx::params{from});
  } else {
    const auto row = previous.front();
    const auto height = row[0].as<int>();
    const bool first = row[2].is_null();
    const auto start = first ? height : row[2].as<int>() - 1;
    if (!row[3].as<bool>()) {
      auto snapshot = state.exec("SELECT mc_seqno,mc_root_hash::text,dns_from FROM _ton_state_snapshot WHERE id=1");
      if (snapshot.empty() || snapshot[0][0].as<int>() != start || snapshot[0][2].is_null()) {
        throw std::runtime_error("Missing or inconsistent published state snapshot");
      }
      if (first && !progress.empty()) {
        const auto block = history.exec("SELECT root_hash::text FROM blocks WHERE workchain=-1 "
                                        "AND seqno=mc_block_seqno AND mc_block_seqno=$1", pqxx::params{start});
        if (progress[0][0].as<int>() != start || (!block.empty() && block[0][0].view() != snapshot[0][1].view())) {
          throw std::runtime_error("History frontier or root differs from snapshot");
        }
      }
      if (snapshot[0][2].as<int>() != 1) LOG(WARNING) << "DNS history incomplete at snapshot " << start;
    }
    if ((progress.empty() && height != start) || (!progress.empty() && progress[0][0].as<int>() < start)) {
      throw std::runtime_error("History progress missing or below initial state boundary");
    }
    head = state.exec("UPDATE _ton_state_watermark SET writer_epoch=gen_random_uuid(), "
                      "live_from=COALESCE(live_from,value+1),updated_at=clock_timestamp() "
                      "WHERE id=1 AND writer_epoch=$1 RETURNING value,writer_epoch::text",
                      pqxx::params{row[1].as<std::string>()});
    if (head.empty()) throw std::runtime_error("State generation changed during takeover");
  }
  auto height = head[0][0].as<std::uint32_t>();
  if (progress.empty()) {
    history.exec("INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,$1)", pqxx::params{height});
    if (height) LOG(INFO) << "History before MC " << height + 1 << " is unavailable";
  }
  if (previous.empty() || previous[0][3].as<bool>()) {
    LOG(WARNING) << "Initial state is incomplete (quick start), watermark=" << height;
  }
  return {{height, head[0][1].as<std::string>()}, progress.empty()};
}
}  // namespace

Startup initialize(const std::string& history_dsn, const std::string& state_dsn,
                   const std::string& leader, std::int32_t from) {
  pqxx::connection db(history_dsn);
  pqxx::work history(db);
  if (history_dsn == state_dsn) {
    auto startup = prepare(history, history, leader, from);
    history.commit();
    return startup;
  }
  pqxx::connection other(state_dsn);
  pqxx::work state(other);
  auto startup = prepare(history, state, leader, from);
  // Keep the leader row locked through the external epoch change.
  state.commit();
  history.commit();
  return startup;
}
}  // namespace state
