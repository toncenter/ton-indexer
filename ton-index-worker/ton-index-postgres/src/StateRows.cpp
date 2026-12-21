#include "StateRows.h"
#include "convert-utils.h"
#include "postgresql_tools.h"
#include "td/utils/JsonBuilder.h"
#include "td/utils/base64.h"
#include "vm/boc.h"

#include <algorithm>
#include <unordered_set>
#include <stdexcept>

namespace state {
namespace {

std::optional<td::BufferSlice> serialize(const td::Ref<vm::Cell>& cell) {
  if (cell.is_null()) return std::nullopt;
  auto result = vm::std_boc_serialize(cell);
  if (result.is_error()) throw std::runtime_error(result.error().message().str());
  return result.move_as_ok();
}

std::optional<std::string> boc(const td::Ref<vm::Cell>& cell) {
  auto bytes = serialize(cell);
  if (!bytes) return std::nullopt;
  return td::base64_encode(bytes->as_slice());
}

std::string without_nuls(std::string text) {
  std::erase(text, '\0');
  return text;
}

std::optional<std::string> content(const std::optional<std::map<std::string, std::string>>& fields) {
  if (!fields) return std::nullopt;
  td::JsonBuilder json;
  auto obj = json.enter_object();
  for (const auto& [key, value] : *fields) obj(key, without_nuls(value));
  obj.leave();
  return json.string_builder().as_cslice().str();
}

std::string currencies(const std::map<std::uint32_t, td::RefInt256>& balances) {
  td::JsonBuilder json;
  auto obj = json.enter_object();
  for (const auto& [id, value] : balances) obj(std::to_string(id), value->to_dec_string());
  obj.leave();
  return json.string_builder().as_cslice().str();
}

std::string nominators(const std::vector<schema::NominatorPoolNominator>& list) {
  td::JsonBuilder json;
  auto arr = json.enter_array();
  for (const auto& n : list) {
    auto value = arr.enter_value();
    auto obj = value.enter_object();
    obj("address", convert::to_raw_address(n.address));
    obj("balance", n.balance->to_dec_string());
    obj("pending_balance", n.pending_balance->to_dec_string());
  }
  arr.leave();
  return json.string_builder().as_cslice().str();
}

// The scanner may replay a checkpoint or repair the same snapshot. A
// delayed batch must never roll a row back to an older MC boundary.
class StateTable : public PopulateTableStream {
 public:
  StateTable(PreparedCopyBatch& batch, std::string table, std::initializer_list<std::string_view> columns,
             std::string_view key = "address")
      : PopulateTableStream(batch, table, columns, 1000) {
    setConflictDoUpdate({key}, table + ".source_mc_seqno <= EXCLUDED.source_mc_seqno");
  }
};

}  // namespace

void AccountRows::add(const ContractCode& code) {
  codes.write(code.hash, serialize(code.code));
  if (code.methods) methods.write(code.hash, *code.methods);
}

void AccountRows::add(const schema::AccountState& a, std::uint32_t seqno, std::int32_t max_depth) {
  auto data = store_account_data(a, max_depth) ? serialize(a.data) : std::nullopt;
  accounts.write(seqno, a.account, a.hash, a.balance.grams, CopyBinaryRows::Jsonb{currencies(a.balance.extra_currencies)},
      a.account_status, std::uint64_t{a.timestamp}, a.last_trans_hash, a.last_trans_lt,
      a.frozen_hash, a.data_hash, a.code_hash, data);
}

void append_accounts(PreparedCopyBatch& batch, std::vector<AccountRows> parts) {
  PopulateTableStream codes(batch, "account_codes", {"code_hash", "code_boc"}, 1000);
  PopulateTableStream methods(batch, "contract_methods", {"code_hash", "methods"}, 1000);
  codes.setConflictDoNothing();
  methods.setConflictDoNothing();
  PopulateTableStream accounts(batch, "latest_account_states", {
      "source_mc_seqno", "account", "hash", "balance", "balance_extra_currencies", "account_status",
      "timestamp", "last_trans_hash", "last_trans_lt", "frozen_hash", "data_hash", "code_hash", "data_boc"}, 1000);
  accounts.setConflictDoUpdate({"account"}, "latest_account_states.source_mc_seqno <= EXCLUDED.source_mc_seqno",
      {{"data_boc", "CASE WHEN latest_account_states.data_hash = EXCLUDED.data_hash AND "
                     "latest_account_states.data_boc IS NOT NULL THEN latest_account_states.data_boc "
                     "ELSE EXCLUDED.data_boc END"}});

  AccountRows rows;
  for (auto& part : parts) {
    rows.codes.append(std::move(part.codes));
    rows.methods.append(std::move(part.methods));
    rows.accounts.append(std::move(part.accounts));
  }
  codes.finish_prepared(rows.codes.take());
  methods.finish_prepared(rows.methods.take());
  accounts.finish_prepared(rows.accounts.take());
}

namespace {
void prepare_nfts(PreparedCopyBatch& batch, const std::vector<InterfaceRow>& values, bool live) {
  StateTable items(batch, "nft_items", {
      "source_mc_seqno", "address", "init", "index", "collection_address", "owner_address", "content",
      "last_transaction_lt", "code_hash", "data_hash", "real_owner", "destroyed"});
  StateTable dns(batch, "dns_entries", {
      "source_mc_seqno", "nft_item_address", "nft_item_owner", "domain", "dns_next_resolver", "dns_wallet",
      "dns_site_adnl", "dns_storage_bag_id", "max_bid_address", "max_bid_amount", "auction_end_time",
      "last_fill_up_time", "last_transaction_lt", "destroyed"}, "nft_item_address");
  StateTable sales(batch, "getgems_nft_sales", {
      "source_mc_seqno", "address", "is_complete", "created_at", "marketplace_address", "nft_address",
      "nft_owner_address", "full_price", "marketplace_fee_address", "marketplace_fee", "royalty_address",
      "royalty_amount", "sold_at", "sold_query_id", "jetton_price_dict", "last_transaction_lt", "code_hash",
      "data_hash", "destroyed"});
  StateTable auctions(batch, "getgems_nft_auctions", {
      "source_mc_seqno", "address", "end_flag", "end_time", "mp_addr", "nft_addr", "nft_owner", "last_bid",
      "last_member", "min_step", "mp_fee_addr", "mp_fee_factor", "mp_fee_base", "royalty_fee_addr",
      "royalty_fee_factor", "royalty_fee_base", "max_bid", "min_bid", "created_at", "last_bid_at",
      "is_canceled", "activated", "step_time", "last_query_id", "jetton_wallet", "jetton_master",
      "is_broken_state", "public_key", "last_transaction_lt", "code_hash", "data_hash", "destroyed"});
  std::unordered_set<block::StdAddress> touched;
  const auto sale = [&](std::uint32_t seqno, const auto& s, std::optional<std::uint32_t> sold,
                        std::optional<std::uint64_t> query, std::optional<std::string> prices) {
    touched.insert(s.nft_address);
    sales.insert_row(std::make_tuple(seqno, s.address, s.is_complete, s.created_at, s.marketplace_address,
        s.nft_address, s.nft_owner_address, s.full_price, s.marketplace_fee_address, s.marketplace_fee,
        s.royalty_address, s.royalty_amount, sold, query, prices, s.last_transaction_lt, s.code_hash, s.data_hash, false));
  };
  for (const auto& [seqno, value] : values) {
    if (const auto* n = std::get_if<schema::NFTItemDataV2>(&value)) {
      touched.insert(n->address);
      items.insert_row(std::make_tuple(seqno, n->address, n->init, n->index, n->collection_address, n->owner_address,
          content(n->content), n->last_transaction_lt, n->code_hash, n->data_hash, n->owner_address, false));
      if (n->dns_entry) {
        const auto& d = *n->dns_entry;
        dns.insert_row(std::make_tuple(seqno, n->address, n->owner_address, d.domain, d.next_resolver, d.wallet,
            d.site_adnl, d.storage_bag_id, d.max_bid_address, d.max_bid_amount, d.auction_end_time,
            d.last_fill_up_time, n->last_transaction_lt, false));
      }
    } else if (const auto* s = std::get_if<schema::GetGemsNftFixPriceSaleData>(&value)) {
      sale(seqno, *s, {}, {}, {});
    } else if (const auto* s = std::get_if<schema::GetGemsNftFixPriceSaleV4Data>(&value)) {
      sale(seqno, *s, s->sold_at, s->sold_query_id, s->jetton_price_dict.empty() ? std::nullopt : content(s->jetton_price_dict));
    } else if (const auto* a = std::get_if<schema::GetGemsNftAuctionData>(&value)) {
      touched.insert(a->nft_addr);
      std::optional<std::string> key;
      if (a->public_key) key = (*a->public_key)->to_hex_string();
      auctions.insert_row(std::make_tuple(seqno, a->address, a->end, a->end_time, a->mp_addr, a->nft_addr,
          a->nft_owner, a->last_bid, a->last_member, a->min_step, a->mp_fee_addr, a->mp_fee_factor, a->mp_fee_base,
          a->royalty_fee_addr, a->royalty_fee_factor, a->royalty_fee_base, a->max_bid, a->min_bid, a->created_at,
          a->last_bid_at, a->is_canceled, a->activated, a->step_time, a->last_query_id, a->jetton_wallet,
          a->jetton_master, a->is_broken_state, key, a->last_transaction_lt, a->code_hash, a->data_hash, false));
    }
  }
  if (live) {
    items.finish();
    dns.finish();
    sales.finish();
    auctions.finish();
    return;
  }
  if (touched.empty()) return;
  // Resolve the same NFT even when the marketplace and item are scanned
  // concurrently on different shards. Take locks in a consistent order.
  batch.commands.push_back({"CREATE TEMP TABLE IF NOT EXISTS touched_nfts (address tonaddr) ON COMMIT DELETE ROWS", {}});
  CopyTextRows addresses;
  for (const auto& address : touched) addresses.write(std::make_tuple(address));
  batch.append("pg_temp.touched_nfts", "address", "", addresses.take());
  batch.commands.push_back({R"SQL(
    SELECT pg_advisory_xact_lock(514, k) FROM
      (SELECT DISTINCT hashtext(address::text) AS k FROM pg_temp.touched_nfts ORDER BY k) AS locks
  )SQL", {}});
  items.finish();
  dns.finish();
  sales.finish();
  auctions.finish();
  batch.commands.push_back({R"SQL(
    WITH owners AS (
      SELECT n.address, COALESCE(s.nft_owner_address, a.nft_owner, n.owner_address) AS owner,
             greatest(n.source_mc_seqno, s.source_mc_seqno, a.source_mc_seqno) AS height
      FROM pg_temp.touched_nfts t JOIN nft_items n ON n.address = t.address
      LEFT JOIN getgems_nft_sales s ON s.address = n.owner_address AND s.nft_address = n.address AND NOT s.destroyed
      LEFT JOIN getgems_nft_auctions a ON a.address = n.owner_address AND a.nft_addr = n.address AND NOT a.destroyed
      WHERE NOT n.destroyed
    )
    UPDATE nft_items n SET real_owner = o.owner, source_mc_seqno = o.height
    FROM owners o WHERE n.address = o.address AND n.real_owner IS DISTINCT FROM o.owner
  )SQL", {}});
}

void prepare_vesting(PreparedCopyBatch& batch, const std::vector<InterfaceRow>& values) {
  StateTable vesting(batch, "vesting_contracts", {
      "source_mc_seqno", "address", "vesting_start_time", "vesting_total_duration", "unlock_period",
      "cliff_duration", "vesting_total_amount", "vesting_sender_address", "owner_address", "last_transaction_lt",
      "code_hash", "data_hash", "destroyed"});
  CopyTextRows whitelist;
  bool found = false;
  for (const auto& [seqno, value] : values) {
    const auto* v = std::get_if<schema::VestingData>(&value);
    if (!v) continue;
    found = true;
    vesting.insert_row(std::make_tuple(seqno, v->address, v->vesting_start_time, v->vesting_total_duration,
        v->unlock_period, v->cliff_duration, v->vesting_total_amount, v->vesting_sender_address, v->owner_address,
        v->last_transaction_lt, v->code_hash, v->data_hash, false));
    for (const auto& wallet : v->whitelist) whitelist.write(std::make_tuple(seqno, v->address, wallet));
  }
  if (!found) return;
  vesting.finish();
  // Replace the complete list, including an empty one, only for contracts
  // accepted by the height check above.
  batch.commands.push_back({R"SQL(
    DELETE FROM vesting_whitelist w USING pg_temp.stage_vesting_contracts s, vesting_contracts v
    WHERE w.vesting_contract_address = s.address AND v.address = s.address AND v.source_mc_seqno = s.source_mc_seqno
  )SQL", {}});
  auto rows = whitelist.take().chunks;
  if (!rows) return;
  if (!batch.session_staging) {
    batch.commands.push_back({"CREATE TEMP TABLE IF NOT EXISTS stage_vesting_whitelist ON COMMIT DELETE ROWS "
                              "AS SELECT source_mc_seqno, vesting_contract_address, wallet_address "
                              "FROM vesting_whitelist WITH NO DATA", {}});
  }
  batch.commands.push_back({"COPY pg_temp.stage_vesting_whitelist FROM STDIN", std::move(rows)});
  batch.commands.push_back({R"SQL(
    INSERT INTO vesting_whitelist (source_mc_seqno, vesting_contract_address, wallet_address)
    SELECT w.* FROM pg_temp.stage_vesting_whitelist w JOIN vesting_contracts v
    ON v.address = w.vesting_contract_address AND v.source_mc_seqno = w.source_mc_seqno
    ON CONFLICT DO NOTHING
  )SQL", {}});
}

void prepare_interfaces(PreparedCopyBatch& batch, const std::vector<InterfaceRow>& values) {
  StateTable masters(batch, "jetton_masters", {
      "source_mc_seqno", "address", "total_supply", "mintable", "admin_address", "jetton_content",
      "jetton_wallet_code_hash", "last_transaction_lt", "code_hash", "data_hash", "destroyed"});
  StateTable wallets(batch, "jetton_wallets", {
      "source_mc_seqno", "address", "balance", "owner", "jetton", "last_transaction_lt", "code_hash", "data_hash",
      "destroyed"});
  StateTable collections(batch, "nft_collections", {
      "source_mc_seqno", "address", "next_item_index", "owner_address", "collection_content", "last_transaction_lt",
      "code_hash", "data_hash", "destroyed"});
  StateTable multisig(batch, "multisig", {
      "source_mc_seqno", "address", "next_order_seqno", "threshold", "signers", "proposers", "last_transaction_lt",
      "code_hash", "data_hash", "destroyed"});
  StateTable orders(batch, "multisig_orders", {
      "source_mc_seqno", "address", "multisig_address", "order_seqno", "threshold", "sent_for_execution",
      "approvals_mask", "approvals_num", "expiration_date", "order_boc", "signers", "last_transaction_lt",
      "code_hash", "data_hash", "destroyed"});
  StateTable pools(batch, "nominator_pools", {
      "source_mc_seqno", "address", "state", "nominators_count", "stake_amount_sent", "validator_amount",
      "validator_address", "validator_reward_share", "max_nominators_count", "min_validator_stake", "min_nominator_stake",
      "active_nominators", "last_transaction_lt", "code_hash", "data_hash", "destroyed"});
  StateTable telemint(batch, "telemint_nft_items", {
      "source_mc_seqno", "address", "token_name", "bidder_address", "bid", "bid_ts", "min_bid", "end_time",
      "beneficiary_address", "initial_min_bid", "max_bid", "min_bid_step", "min_extend_time", "duration",
      "royalty_numerator", "royalty_denominator", "royalty_destination", "last_transaction_lt", "code_hash",
      "data_hash", "destroyed"});
  StateTable dex(batch, "dex_pools", {
      "source_mc_seqno", "address", "asset_1", "asset_2", "reserve_1", "reserve_2", "pool_type", "dex", "fee",
      "last_transaction_lt", "code_hash", "data_hash", "destroyed"});

  std::unordered_set<block::StdAddress> nft_addresses;
  for (const auto& [seqno, value] : values) {
    if (auto* item = std::get_if<schema::NFTItemDataV2>(&value)) nft_addresses.insert(item->address);
  }
  for (const auto& [seqno, value] : values) {
    if (auto* m = std::get_if<schema::JettonMasterDataV2>(&value)) {
      masters.insert_row(std::make_tuple(seqno, m->address, m->total_supply, m->mintable, m->admin_address,
          content(m->jetton_content), m->jetton_wallet_code_hash, m->last_transaction_lt, m->code_hash, m->data_hash, false));
    } else if (auto* w = std::get_if<schema::JettonWalletDataV2>(&value)) {
      wallets.insert_row(std::make_tuple(seqno, w->address, w->balance, w->owner, w->jetton,
          w->last_transaction_lt, w->code_hash, w->data_hash, false));
    } else if (auto* c = std::get_if<schema::NFTCollectionDataV2>(&value)) {
      collections.insert_row(std::make_tuple(seqno, c->address, c->next_item_index, c->owner_address,
          content(c->collection_content), c->last_transaction_lt, c->code_hash, c->data_hash, false));
    } else if (auto* m = std::get_if<schema::MultisigContractData>(&value)) {
      multisig.insert_row(std::make_tuple(seqno, m->address, m->next_order_seqno, m->threshold, m->signers,
          m->proposers, m->last_transaction_lt, m->code_hash, m->data_hash, false));
    } else if (auto* o = std::get_if<schema::MultisigOrderData>(&value)) {
      orders.insert_row(std::make_tuple(seqno, o->address, o->multisig_address, o->order_seqno, o->threshold,
          o->sent_for_execution, o->approvals_mask, o->approvals_num, o->expiration_date, boc(o->order), o->signers,
          o->last_transaction_lt, o->code_hash, o->data_hash, false));
    } else if (auto* p = std::get_if<schema::NominatorPoolData>(&value)) {
      pools.insert_row(std::make_tuple(seqno, p->address, p->state, p->nominators_count, p->stake_amount_sent,
          p->validator_amount, p->validator_address, p->validator_reward_share, p->max_nominators_count,
          p->min_validator_stake, p->min_nominator_stake, nominators(p->nominators), p->last_transaction_lt,
          p->code_hash, p->data_hash, false));
    } else if (auto* t = std::get_if<schema::TelemintData>(&value)) {
      if (!nft_addresses.count(t->address)) continue;
      telemint.insert_row(std::make_tuple(seqno, t->address, without_nuls(t->token_name), t->bidder_address, t->bid,
          t->bid_ts, t->min_bid, t->end_time, t->beneficiary_address, t->initial_min_bid, t->max_bid, t->min_bid_step,
          t->min_extend_time, t->duration, t->royalty_numerator, t->royalty_denominator, t->royalty_destination,
          t->last_transaction_lt, t->code_hash, t->data_hash, false));
    } else if (auto* d = std::get_if<schema::DedustPoolData>(&value)) {
      dex.insert_row(std::make_tuple(seqno, d->address, d->asset_1, d->asset_2, d->reserve_1, d->reserve_2,
          d->is_stable ? "stable" : "volatile", "dedust", d->fee, d->last_transaction_lt, d->code_hash, d->data_hash, false));
    }
  }
  masters.finish();
  wallets.finish();
  collections.finish();
  multisig.finish();
  orders.finish();
  pools.finish();
  telemint.finish();
  dex.finish();
}

}  // namespace

void append_interfaces(PreparedCopyBatch& batch, const std::vector<InterfaceRow>& rows, bool live) {
  prepare_interfaces(batch, rows);
  prepare_vesting(batch, rows);
  prepare_nfts(batch, rows, live);
}

PreparedCopyBatch prepare_rows(std::vector<Value> values, std::uint32_t seqno, std::int32_t max_data_depth) {
  PreparedCopyBatch batch;
  std::vector<AccountRows> parts(1);
  std::vector<InterfaceRow> interfaces;
  for (auto& value : values) {
    if (auto* c = std::get_if<ContractCode>(&value)) parts.front().add(*c);
    else if (auto* a = std::get_if<schema::AccountState>(&value)) parts.front().add(*a, seqno, max_data_depth);
    else interfaces.push_back({seqno, std::move(value)});
  }
  append_accounts(batch, std::move(parts));
  append_interfaces(batch, interfaces, false);
  return batch;
}

}  // namespace state
