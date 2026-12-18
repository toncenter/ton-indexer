#include "Snapshot.h"
#include "Storage.h"

#include <stdexcept>

ScanRanges::ScanRanges(ton::ShardIdFull id, unsigned basechain_bits)
    : shard(id), prefix_bits(id.is_masterchain() ? 4 : basechain_bits) {
  // Only schedule prefixes intersecting this shard. If the shard is narrower
  // than a bucket, its dictionary still contains just its own accounts.
  const auto mask = id.shard - 1;
  first = (id.shard & mask) >> (64 - prefix_bits);
  const unsigned last = (id.shard | mask) >> (64 - prefix_bits);
  committed.resize(last - first + 1);
}

void lock_scanner(pqxx::connection& db, bool full) {
  pqxx::work tx(db);
  const auto role = storage::read_role(tx);
  if (role != storage::Role::State && role != storage::Role::Standalone) {
    throw std::runtime_error("Scanner requires a state or standalone database");
  }
  if (!tx.query_value<bool>("SELECT pg_try_advisory_lock(5525326, 1405)")) {
    throw std::runtime_error("Another scanner or snapshot operation is running");
  }
  if (tx.query_value<bool>("SELECT EXISTS (SELECT FROM _ton_state_watermark)")) {
    throw std::runtime_error("State watermark already initialized");
  }
  if (!full && tx.query_value<bool>("SELECT EXISTS (SELECT FROM _ton_state_snapshot)")) {
    throw std::runtime_error("Cannot modify a full snapshot with a partial scan");
  }
  tx.commit();
}

void prepare_snapshot(pqxx::connection& db, int seqno, const std::string& mc_root_hash,
                      bool testnet, int max_data_depth, std::vector<ScanRanges>& shards) {
  pqxx::work tx(db);
  std::size_t count = 0;
  for (const auto& shard : shards) count += shard.committed.size();
  const pqxx::params identity{seqno, mc_root_hash, testnet, max_data_depth, shards.size(), count};
  if (!tx.query_value<bool>("SELECT EXISTS (SELECT FROM _ton_state_snapshot)")) {
    if (tx.query_value<bool>(R"SQL(
        SELECT EXISTS (SELECT FROM latest_account_states) OR EXISTS (SELECT FROM account_codes)
            OR EXISTS (SELECT FROM nft_items) OR EXISTS (SELECT FROM jetton_wallets)
            OR EXISTS (SELECT FROM dns_wallet_writers) OR EXISTS (SELECT FROM _ton_state_scan_ranges)
    )SQL")) {
      throw std::runtime_error("Full snapshot requires a fresh state database");
    }
    tx.exec("INSERT INTO _ton_state_snapshot(id,mc_seqno,mc_root_hash,testnet,max_data_depth,shard_count,range_count) "
            "VALUES (1,$1,$2,$3,$4,$5,$6)", identity);
    for (const auto& shard : shards) {
      tx.exec("INSERT INTO _ton_state_scan_ranges(shard,range_id) SELECT $1,generate_series(0,$2::int-1)",
              pqxx::params{shard.shard.to_str(), shard.committed.size()});
    }
  } else {
    if (tx.exec("SELECT FROM _ton_state_snapshot WHERE mc_seqno=$1 AND mc_root_hash=$2 AND testnet=$3 "
                "AND max_data_depth=$4 AND shard_count=$5 AND range_count=$6", identity).empty()) {
      throw std::runtime_error("Snapshot height, root, network, data depth or shard layout changed");
    }
    for (auto& shard : shards) {
      const auto rows = tx.exec("SELECT range_id,accounts IS NOT NULL FROM _ton_state_scan_ranges "
                                "WHERE shard=$1 ORDER BY range_id", pqxx::params{shard.shard.to_str()});
      if (rows.size() != shard.committed.size()) throw std::runtime_error("Missing snapshot ranges");
      for (std::size_t i = 0; i < rows.size(); ++i) {
        if (rows[i][0].as<std::size_t>() != i) throw std::runtime_error("Invalid snapshot range");
        shard.committed[i] = rows[i][1].as<bool>();
      }
    }
  }
  tx.commit();
}
