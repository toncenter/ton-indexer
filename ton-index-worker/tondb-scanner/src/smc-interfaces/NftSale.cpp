#include "NftSale.h"
#include "convert-utils.h"
#include "execute-smc.h"


GetGemsNftFixPriceSale::GetGemsNftFixPriceSale(block::StdAddress address, 
                       td::Ref<vm::Cell> code_cell,
                       td::Ref<vm::Cell> data_cell, 
                       AllShardStates shard_states,
                       std::shared_ptr<block::ConfigInfo> config,
                       td::Promise<Result> promise) :
  address_(std::move(address)), code_cell_(std::move(code_cell)), data_cell_(std::move(data_cell)),
  shard_states_(std::move(shard_states)), config_(std::move(config)), promise_(std::move(promise)) {}

td::Result<GetGemsNftFixPriceSale::Result> GetGemsNftFixPriceSale::detect(
    const block::StdAddress& address, const td::Ref<vm::Cell>& code_cell,
    const td::Ref<vm::Cell>& data_cell, const std::shared_ptr<block::ConfigInfo>& config) {
  if (code_cell.is_null() || data_cell.is_null()) {
    return td::Status::Error("Code or data null");
  }

  TRY_RESULT(stack, execute_smc_method<11>(address, code_cell, data_cell, config, "get_sale_data", {},
            {vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice,
            vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice,
            vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_int}));

  Result data;
  data.address = address;
  if (stack[0].as_int()->to_long() != 0x46495850) {
    return td::Status::Error("get_sale_data: invalid magic");
  }
  data.is_complete = stack[1].as_int()->to_long() != 0;
  data.created_at = stack[2].as_int()->to_long();
  auto marketplace_address = convert::to_optional_std_address(stack[3].as_slice());
  if (marketplace_address.is_error()) {
    return marketplace_address.move_as_error_prefix("marketplace address parsing failed: ");
  }
  data.marketplace_address = marketplace_address.move_as_ok();
  auto nft_address = convert::to_std_address(stack[4].as_slice());
  if (nft_address.is_error()) {
    return nft_address.move_as_error_prefix("nft address parsing failed: ");
  }
  data.nft_address = nft_address.move_as_ok();

  auto nft_owner_address_cs = stack[5].as_slice();
  if (nft_owner_address_cs->size() == 2 && nft_owner_address_cs->prefetch_ulong(2) == 0) {
    data.nft_owner_address = std::nullopt;
  } else {
    auto nft_owner_address = convert::to_std_address(stack[5].as_slice());
    if (nft_owner_address.is_error()) {
      return nft_owner_address.move_as_error_prefix("nft owner address parsing failed: ");
    }
    data.nft_owner_address = nft_owner_address.move_as_ok();
  }

  data.full_price = stack[6].as_int();
  auto marketplace_fee_address = convert::to_optional_std_address(stack[7].as_slice());
  if (marketplace_fee_address.is_error()) {
    return marketplace_fee_address.move_as_error_prefix("marketplace fee address parsing failed: ");
  }
  data.marketplace_fee_address = marketplace_fee_address.move_as_ok();
  data.marketplace_fee = stack[8].as_int();
  auto royalty_address = convert::to_optional_std_address(stack[9].as_slice());
  if (royalty_address.is_error()) {
    return royalty_address.move_as_error_prefix("royalty address parsing failed: ");
  }
  data.royalty_address = royalty_address.move_as_ok();
  data.royalty_amount = stack[10].as_int();
  if (!data.full_price->is_valid() || !data.marketplace_fee->is_valid() || !data.royalty_amount->is_valid()) {
    return td::Status::Error("get_sale_data: invalid integer field");
  }

  return data;
}

void GetGemsNftFixPriceSale::start_up() {
  promise_.set_result(detect(address_, code_cell_, data_cell_, config_));
  stop();
}

GetGemsNftAuction::GetGemsNftAuction(block::StdAddress address, 
                       td::Ref<vm::Cell> code_cell,
                       td::Ref<vm::Cell> data_cell, 
                       AllShardStates shard_states,
                       std::shared_ptr<block::ConfigInfo> config,
                       td::Promise<Result> promise) :
  address_(std::move(address)), code_cell_(std::move(code_cell)), data_cell_(std::move(data_cell)),
  shard_states_(std::move(shard_states)), config_(std::move(config)), promise_(std::move(promise)) {}

td::Result<GetGemsNftAuction::Result> GetGemsNftAuction::detect(
    const block::StdAddress& address, const td::Ref<vm::Cell>& code_cell,
    const td::Ref<vm::Cell>& data_cell, const std::shared_ptr<block::ConfigInfo>& config) {
  if (code_cell.is_null() || data_cell.is_null()) {
    return td::Status::Error("Code or data null");
  }

  auto stack_v4_r = execute_smc_method<26>(address, code_cell, data_cell, config, "get_auction_data_v4", {},
            {vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice,
            vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice,
            vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int,
            vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int,
            vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int,
            vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_slice,
            vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int});

  if (stack_v4_r.is_ok()) {
    auto stack = stack_v4_r.move_as_ok();
    Result data;
    data.address = address;

    // No magic number check for V4
    data.activated = stack[0].as_int()->to_long() != 0;
    data.end = stack[1].as_int()->to_long() != 0;
    data.end_time = stack[2].as_int()->to_long();
    auto marketplace_address = convert::to_std_address(stack[3].as_slice());
    if (marketplace_address.is_error()) {
      return marketplace_address.move_as_error_prefix("marketplace address parsing failed: ");
    }
    data.mp_addr = marketplace_address.move_as_ok();
    auto nft_address = convert::to_std_address(stack[4].as_slice());
    if (nft_address.is_error()) {
      return nft_address.move_as_error_prefix("nft address parsing failed: ");
    }
    data.nft_addr = nft_address.move_as_ok();
    auto nft_owner_address_cs = stack[5].as_slice();
    if (nft_owner_address_cs->size() == 2 && nft_owner_address_cs->prefetch_ulong(2) == 0) {
      data.nft_owner = std::nullopt;
    } else {
      auto nft_owner_address = convert::to_std_address(stack[5].as_slice());
      if (nft_owner_address.is_error()) {
        return nft_owner_address.move_as_error_prefix("nft owner address parsing failed: ");
      }
      data.nft_owner = nft_owner_address.move_as_ok();
    }
    data.last_bid = stack[6].as_int();
    auto last_member_address_cs = stack[7].as_slice();
    if (last_member_address_cs->size() == 2 && last_member_address_cs->prefetch_ulong(2) == 0) {
      data.last_member = std::nullopt;
    } else {
      auto last_member_address = convert::to_std_address(stack[7].as_slice());
      if (last_member_address.is_error()) {
        return last_member_address.move_as_error_prefix("last member address parsing failed: ");
      }
      data.last_member = last_member_address.move_as_ok();
    }
    data.min_step = stack[8].as_int()->to_long();
    auto mp_fee_address = convert::to_std_address(stack[9].as_slice());
    if (mp_fee_address.is_error()) {
      return mp_fee_address.move_as_error_prefix("marketplace fee address parsing failed: ");
    }
    data.mp_fee_addr = mp_fee_address.move_as_ok();
    data.mp_fee_factor = stack[10].as_int()->to_long();
    data.mp_fee_base = stack[11].as_int()->to_long();
    auto royalty_fee_address = convert::to_std_address(stack[12].as_slice());
    if (royalty_fee_address.is_error()) {
      return royalty_fee_address.move_as_error_prefix("royalty fee address parsing failed: ");
    }
    data.royalty_fee_addr = royalty_fee_address.move_as_ok();
    data.royalty_fee_factor = stack[13].as_int()->to_long();
    data.royalty_fee_base = stack[14].as_int()->to_long();
    data.max_bid = stack[15].as_int();
    data.min_bid = stack[16].as_int();
    data.created_at = stack[17].as_int()->to_long();
    data.last_bid_at = stack[18].as_int()->to_long();
    data.is_canceled = stack[19].as_int()->to_long() != 0;
    data.step_time = stack[20].as_int()->to_long();
    TRY_RESULT_ASSIGN(data.last_query_id, convert::to_uint64(stack[21].as_int()));

    auto jetton_wallet_cs = stack[22].as_slice();
    if (jetton_wallet_cs->size() == 2 && jetton_wallet_cs->prefetch_ulong(2) == 0) {
      data.jetton_wallet = std::nullopt;
    } else {
      auto jetton_wallet = convert::to_std_address(stack[22].as_slice());
      if (jetton_wallet.is_error()) {
        return jetton_wallet.move_as_error_prefix("jetton wallet address parsing failed: ");
      }
      data.jetton_wallet = jetton_wallet.move_as_ok();
    }

    auto jetton_master_cs = stack[23].as_slice();
    if (jetton_master_cs->size() == 2 && jetton_master_cs->prefetch_ulong(2) == 0) {
      data.jetton_master = std::nullopt;
    } else {
      auto jetton_master = convert::to_std_address(stack[23].as_slice());
      if (jetton_master.is_error()) {
        return jetton_master.move_as_error_prefix("jetton master address parsing failed: ");
      }
      data.jetton_master = jetton_master.move_as_ok();
    }

    data.is_broken_state = stack[24].as_int()->to_long() != 0;
    data.public_key = stack[25].as_int();
    if (!data.last_bid->is_valid() || !data.max_bid->is_valid() || !data.min_bid->is_valid() ||
        !(*data.public_key)->is_valid()) {
      return td::Status::Error("get_auction_data_v4: invalid integer field");
    }
    return data;
  }

  auto stack_r = execute_smc_method<20>(address, code_cell, data_cell, config, "get_sale_data", {},
            {vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice,
            vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice,
            vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int,
            vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int,
            vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int});

  if (stack_r.is_error()) {
    return stack_r.move_as_error();
  }
  auto stack = stack_r.move_as_ok();

  Result data;
  data.address = address;
  if (stack[0].as_int()->to_long() != 0x415543) {
    return td::Status::Error("get_sale_data: invalid magic");
  }
  data.end = stack[1].as_int()->to_long() != 0;
  data.end_time = stack[2].as_int()->to_long();
  auto marketplace_address = convert::to_std_address(stack[3].as_slice());
  if (marketplace_address.is_error()) {
    return marketplace_address.move_as_error_prefix("marketplace address parsing failed: ");
  }
  data.mp_addr = marketplace_address.move_as_ok();
  auto nft_address = convert::to_std_address(stack[4].as_slice());
  if (nft_address.is_error()) {
    return nft_address.move_as_error_prefix("nft address parsing failed: ");
  }
  data.nft_addr = nft_address.move_as_ok();
  auto nft_owner_address_cs = stack[5].as_slice();
  if (nft_owner_address_cs->size() == 2 && nft_owner_address_cs->prefetch_ulong(2) == 0) {
    data.nft_owner = std::nullopt;
  } else {
    auto nft_owner_address = convert::to_std_address(stack[5].as_slice());
    if (nft_owner_address.is_error()) {
      return nft_owner_address.move_as_error_prefix("nft owner address parsing failed: ");
    }
    data.nft_owner = nft_owner_address.move_as_ok();
  }
  data.last_bid = stack[6].as_int();
  auto last_member_address_cs = stack[7].as_slice();
  if (last_member_address_cs->size() == 2 && last_member_address_cs->prefetch_ulong(2) == 0) {
    data.last_member = std::nullopt;
  } else {
    auto last_member_address = convert::to_std_address(stack[7].as_slice());
    if (last_member_address.is_error()) {
      return last_member_address.move_as_error_prefix("last member address parsing failed: ");
    }
    data.last_member = last_member_address.move_as_ok();
  }
  data.min_step = stack[8].as_int()->to_long();
  auto mp_fee_address = convert::to_std_address(stack[9].as_slice());
  if (mp_fee_address.is_error()) {
    return mp_fee_address.move_as_error_prefix("marketplace fee address parsing failed: ");
  }
  data.mp_fee_addr = mp_fee_address.move_as_ok();
  data.mp_fee_factor = stack[10].as_int()->to_long();
  data.mp_fee_base = stack[11].as_int()->to_long();
  auto royalty_fee_address = convert::to_std_address(stack[12].as_slice());
  if (royalty_fee_address.is_error()) {
    return royalty_fee_address.move_as_error_prefix("royalty fee address parsing failed: ");
  }
  data.royalty_fee_addr = royalty_fee_address.move_as_ok();
  data.royalty_fee_factor = stack[13].as_int()->to_long();
  data.royalty_fee_base = stack[14].as_int()->to_long();
  data.max_bid = stack[15].as_int();
  data.min_bid = stack[16].as_int();
  if (!data.last_bid->is_valid() || !data.max_bid->is_valid() || !data.min_bid->is_valid()) {
    return td::Status::Error("get_sale_data: invalid auction integer field");
  }
  data.created_at = stack[17].as_int()->to_long();
  data.last_bid_at = stack[18].as_int()->to_long();
  data.is_canceled = stack[19].as_int()->to_long() != 0;

  data.activated = std::nullopt;
  data.step_time = std::nullopt;
  data.last_query_id = std::nullopt;
  data.jetton_wallet = std::nullopt;
  data.jetton_master = std::nullopt;
  data.is_broken_state = std::nullopt;
  data.public_key = std::nullopt;

  return data;
}

void GetGemsNftAuction::start_up() {
  promise_.set_result(detect(address_, code_cell_, data_cell_, config_));
  stop();
}
