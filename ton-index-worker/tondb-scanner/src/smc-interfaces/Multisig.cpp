#include "Multisig.h"
#include "convert-utils.h"
#include "execute-smc.h"
#include "FetchAccountFromShard.h"
#include "safe-parse.h"

namespace {

td::Result<std::vector<block::StdAddress>> parse_address_dict(td::Ref<vm::Cell> cell) {
  std::vector<block::StdAddress> result;
  auto status = safe_parse::for_each_dict_entry(std::move(cell), 8, 256,
      [&](td::ConstBitPtr, int, td::Ref<vm::CellSlice> value) -> td::Status {
        block::StdAddress address;
        block::tlb::MsgAddressInt address_int{};
        if (!address_int.extract_std_address(std::move(value), address)) {
          return td::Status::Error("Unable to extract address");
        }
        result.push_back(address);
        return td::Status::OK();
      });
  if (status.is_error()) {
    return status.move_as_error_prefix("Failed to parse address dict: ");
  }
  return result;
}

}  // namespace

MultisigContract::MultisigContract(block::StdAddress address,
                       td::Ref<vm::Cell> code_cell,
                       td::Ref<vm::Cell> data_cell,
                       AllShardStates shard_states,
                       std::shared_ptr<block::ConfigInfo> config,
                       td::Promise<Result> promise) :
  address_(std::move(address)), code_cell_(std::move(code_cell)), data_cell_(std::move(data_cell)),
  shard_states_(std::move(shard_states)), config_(std::move(config)), promise_(std::move(promise)) {}

void MultisigContract::start_up() {
  if (code_cell_.is_null() || data_cell_.is_null()) {
    promise_.set_error(td::Status::Error("Code or data null"));
    stop();
    return;
  }

  auto stack_r =   execute_smc_method(address_, code_cell_, data_cell_, config_,
    "get_multisig_data", {});

  if (stack_r.is_error()) {
    promise_.set_error(stack_r.move_as_error());
    stop();
    return;
  }

  auto stack = stack_r.move_as_ok();
  if (stack.size() < 4
    || !stack[0].is_int()
    || !stack[1].is_int()
    || !(stack[2].is_cell() || stack[2].is_null())
    || !(stack[3].is_cell() || stack[3].is_null()))
  {
    promise_.set_error(td::Status::Error("Invalid get method call result types"));
    stop();
    return;
  }

  auto next_order_seqno = stack[0].as_int();
  auto threshold = stack[1].as_int();
  if (!next_order_seqno->is_valid() || !threshold->unsigned_fits_bits(32)) {
    promise_.set_error(td::Status::Error("Invalid multisig integer field"));
    stop();
    return;
  }

  Result data;
  data.address = address_;
  data.next_order_seqno = std::move(next_order_seqno);
  data.threshold = static_cast<uint32_t>(threshold->to_long());

  if (stack[2].is_cell()) {
    auto signers = parse_address_dict(stack[2].as_cell());
    if (signers.is_error()) {
      promise_.set_error(signers.move_as_error());
      stop();
      return;
    }
    data.signers = signers.move_as_ok();
  }

  if (stack[3].is_cell()) {
    auto proposers = parse_address_dict(stack[3].as_cell());
    if (proposers.is_error()) {
      promise_.set_error(proposers.move_as_error());
      stop();
      return;
    }
    data.proposers = proposers.move_as_ok();
  }
  promise_.set_value(std::move(data));
  stop();
}

MultisigOrder::MultisigOrder(block::StdAddress address,
                       td::Ref<vm::Cell> code_cell,
                       td::Ref<vm::Cell> data_cell,
                       AllShardStates shard_states,
                       std::shared_ptr<block::ConfigInfo> config,
                       td::Promise<Result> promise) :
  address_(std::move(address)), code_cell_(std::move(code_cell)), data_cell_(std::move(data_cell)),
  shard_states_(std::move(shard_states)), config_(std::move(config)), promise_(std::move(promise)) {}

void MultisigOrder::start_up() {
  if (code_cell_.is_null() || data_cell_.is_null()) {
    promise_.set_error(td::Status::Error("Code or data null"));
    stop();
    return;
  }

  if (code_cell_.is_null() || data_cell_.is_null()) {
    promise_.set_error(td::Status::Error("Code or data null"));
    stop();
    return;
  }

  auto stack_r = execute_smc_method<9>(address_, code_cell_, data_cell_, config_, "get_order_data", {},
            {vm::StackEntry::Type::t_slice, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int,
            vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_cell, vm::StackEntry::Type::t_int,
            vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_int, vm::StackEntry::Type::t_cell});

  if (stack_r.is_error()) {
    promise_.set_error(stack_r.move_as_error());
    stop();
    return;
  }
  auto stack = stack_r.move_as_ok();

  Result data;
  data.address = address_;
  auto multisig_addr = convert::to_std_address(stack[0].as_slice());
  if (multisig_addr.is_error()) {
    promise_.set_error(multisig_addr.move_as_error_prefix("multisig address parsing failed: "));
    stop();
    return;
  }
  data.multisig_address = multisig_addr.move_as_ok();
  auto order_seqno = stack[1].as_int();
  auto threshold = stack[2].as_int();
  auto sent_for_execution = stack[3].as_int();
  auto approvals_mask = stack[5].as_int();
  auto approvals_num = stack[6].as_int();
  auto expiration_date = stack[7].as_int();
  // expiration_date is stored in Postgres bigint and Go uint64; reject negative, NaN, or >= 2^63.
  if (!order_seqno->is_valid() || order_seqno->sgn() < 0 ||
      !threshold->unsigned_fits_bits(32) ||
      !sent_for_execution->is_valid() ||
      !approvals_mask->is_valid() || approvals_mask->sgn() < 0 ||
      !approvals_num->unsigned_fits_bits(32) ||
      !expiration_date->unsigned_fits_bits(63)) {
    promise_.set_error(td::Status::Error("Invalid multisig order integer field"));
    stop();
    return;
  }

  data.order_seqno = std::move(order_seqno);
  data.threshold = static_cast<uint32_t>(threshold->to_long());
  data.sent_for_execution = sent_for_execution->sgn() != 0;
  data.approvals_mask = std::move(approvals_mask);
  data.approvals_num = static_cast<uint32_t>(approvals_num->to_long());
  data.expiration_date = std::move(expiration_date);
  data.order = stack[8].as_cell();

  auto signers = parse_address_dict(stack[4].as_cell());
  if (signers.is_error()) {
    promise_.set_error(signers.move_as_error());
    stop();
    return;
  }
  data.signers = signers.move_as_ok();

  auto R = td::PromiseCreator::lambda([=, this, SelfId = actor_id(this)](td::Result<schema::AccountState> account_state_r) mutable {
      if (account_state_r.is_error()) {
        promise_.set_error(account_state_r.move_as_error());
        stop();
        return;
      }
      auto account_state = account_state_r.move_as_ok();
      td::actor::send_closure(SelfId, &MultisigOrder::got_multisig, data, account_state.code, account_state.data);
    });
  td::actor::create_actor<FetchAccountFromShardV2>("fetchaccountfromshard", shard_states_, data.multisig_address, std::move(R)).release();
}

void MultisigOrder::got_multisig(Result item_data, td::Ref<vm::Cell> multisig_code, td::Ref<vm::Cell> multisig_data)
{
  auto verify = verify_multisig_order(item_data.multisig_address, multisig_code, multisig_data, item_data.order_seqno);
  if (verify.is_error())
  {
    promise_.set_error(verify.move_as_error());
    stop();
    return;
  }
  promise_.set_value(std::move(item_data));
  stop();
}

td::Status MultisigOrder::verify_multisig_order(block::StdAddress multisig_address, td::Ref<vm::Cell> multisig_code,
  td::Ref<vm::Cell> multisig_data, td::RefInt256 order_seqno)
{
  auto stack_r = execute_smc_method<1>(multisig_address, multisig_code,
    multisig_data, config_, "get_order_address", {vm::StackEntry(order_seqno)},
    {vm::StackEntry::t_slice});
  if (stack_r.is_error()) {
    return stack_r.move_as_error();
  }

  auto stack = stack_r.move_as_ok();
  auto order_addr_r = convert::to_std_address(stack[0].as_slice());
  if (order_addr_r.is_error()) {
    return order_addr_r.move_as_error();
  }

  auto order_addr = order_addr_r.move_as_ok();
  if (order_addr != this->address_)
  {
    return td::Status::Error("Order address mismatch");
  }
  return td::Status::OK();
}
