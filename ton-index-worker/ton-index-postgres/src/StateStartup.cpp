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

Startup prepare(pqxx::work& history, pqxx::work& state, std::int32_t from) {
  // Several idle candidates can reach the initial snapshot check together.
  state.exec("SET LOCAL lock_timeout = '5s'").no_rows();
  state.exec("SELECT pg_advisory_xact_lock(5525326, 1405)").one_row();
  const auto previous = state.exec("SELECT value, writer_epoch::text, live_from, incomplete "
                                   "FROM _ton_state_watermark WHERE id=1");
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
    head = previous;
    if (first) {
      state.exec("UPDATE _ton_state_watermark SET live_from=value+1,updated_at=clock_timestamp() "
                 "WHERE id=1 AND live_from IS NULL RETURNING id").one_row();
    }
  }
  auto height = head[0][0].as<std::uint32_t>();
  const bool new_history = progress.empty() &&
      !history.exec("INSERT INTO _ton_indexer_progress(id,finalized_mc_seqno) VALUES(1,$1) "
                    "ON CONFLICT (id) DO NOTHING RETURNING id", pqxx::params{height}).empty();
  if (new_history && height) LOG(INFO) << "History before MC " << height + 1 << " is unavailable";
  if (previous.empty() || previous[0][3].as<bool>()) {
    LOG(WARNING) << "Initial state is incomplete (quick start), watermark=" << height;
  }
  return {{height, head[0][1].as<std::string>()}, new_history};
}

template <typename F>
auto with_databases(const std::string& history_dsn, const std::string& state_dsn, F run) {
  pqxx::connection db(history_dsn);
  pqxx::work history(db);
  if (history_dsn == state_dsn) {
    auto result = run(history, history);
    history.commit();
    return result;
  }
  pqxx::connection other(state_dsn);
  pqxx::work state(other);
  auto result = run(history, state);
  // Keep the history leader locked through the external epoch change.
  state.commit();
  history.commit();
  return result;
}
}  // namespace

Startup initialize(const std::string& history_dsn, const std::string& state_dsn, std::int32_t from) {
  return with_databases(history_dsn, state_dsn, [&](pqxx::work& history, pqxx::work& state) {
    return prepare(history, state, from);
  });
}

Head take_over(const std::string& history_dsn, const std::string& state_dsn,
               const std::string& leader, const Head& expected) {
  return with_databases(history_dsn, state_dsn, [&](pqxx::work& history, pqxx::work& state) {
    if (history.exec(kCheckLeader, pqxx::params{leader}).empty()) {
      throw std::runtime_error("Lost leadership before state takeover");
    }
    auto head = state.exec("UPDATE _ton_state_watermark SET writer_epoch=gen_random_uuid(),updated_at=clock_timestamp() "
                           "WHERE id=1 AND value=$1 AND writer_epoch=$2 RETURNING writer_epoch::text",
                           pqxx::params{expected.watermark, expected.epoch});
    if (head.empty()) throw std::runtime_error("State watermark or generation changed before takeover");
    return Head{expected.watermark, head[0][0].as<std::string>()};
  });
}
}  // namespace state
