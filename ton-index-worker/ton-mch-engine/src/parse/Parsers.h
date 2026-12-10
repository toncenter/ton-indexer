// Internal per-family message-body parse fns for MsgParse.cpp's
// message_parsers() map. Not part of the public MsgParse.h surface.
#pragma once

#include "../Value.h"

#include "td/utils/Status.h"
#include "vm/cells/Cell.h"

namespace mch {

td::Result<Value> parse_jetton_transfer(const td::Ref<vm::Cell> &body);

td::Result<Value> parse_change_dns(const td::Ref<vm::Cell> &body);

td::Result<Value> parse_create_pq_keys(const td::Ref<vm::Cell> &body);

td::Result<Value> parse_evaa_supply_user_hdr(const td::Ref<vm::Cell> &body);
td::Result<Value> parse_evaa_user_op(const td::Ref<vm::Cell> &body);

td::Result<Value> parse_tgbtc_burn_event(const td::Ref<vm::Cell> &body);
td::Result<Value> parse_tgbtc_new_key_event(const td::Ref<vm::Cell> &body);
td::Result<Value> parse_tgbtc_dkg_completed_event(const td::Ref<vm::Cell> &body);
td::Result<Value> parse_tgbtc_mint_event(const td::Ref<vm::Cell> &body);

td::Result<Value> parse_vesting_send_message(const td::Ref<vm::Cell> &body);

}  // namespace mch
