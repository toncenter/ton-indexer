#include "WalletRequest.h"

#include "TraceModel.h"
#include "parse/PSlice.h"

#include "td/utils/base64.h"
#include "vm/boc.h"
#include "vm/cellslice.h"

namespace mch {

bool is_tg_wallet_request_opcode(std::uint32_t opcode) {
  switch (opcode) {
    case kTgWalletSendOneMessageInternal:
    case kTgWalletSendOneMessageExternal:
    case kTgWalletSendBulkMessagesInternal:
    case kTgWalletSendBulkMessagesExternal:
    case kTgWalletChangePublicKeyInternal:
    case kTgWalletChangePublicKeyExternal:
      return true;
    default:
      return false;
  }
}

bool is_tg_wallet_code_hash(std::string_view hash) {
  // Keep in sync with indexer/indexer/events/mch/specs/tgwallet.mch.
  return hash == "kUmuUcHkaJcQzr94MCl7Fqz7rbNjqSClN4k+f/7sp2g=" ||
         hash == "4wkRQgvvEZHAnc5Yud8rTKTC2cODzDtqkRcDSf+nDiw=";
}

std::optional<std::string> init_state_code_hash(const Message *message) {
  if (message == nullptr || !message->init_state) return std::nullopt;
  auto r_raw = td::base64_decode(td::Slice(message->init_state->body));
  if (r_raw.is_error()) return std::nullopt;
  auto r_root = vm::std_boc_deserialize(r_raw.move_as_ok());
  if (r_root.is_error()) return std::nullopt;
  auto r_cs = open_ref_cell(r_root.move_as_ok());
  if (r_cs.is_error()) return std::nullopt;
  vm::CellSlice cs = r_cs.move_as_ok();
  auto r_code = state_init_code_cell(cs);
  if (r_code.is_error() || r_code.ok().is_null()) return std::nullopt;
  return td::base64_encode(r_code.ok()->get_hash().as_slice());
}

bool is_gasless_request_opcode(std::uint32_t opcode) {
  return opcode == kTgWalletSendOneMessageInternal || opcode == kTgWalletSendBulkMessagesInternal ||
         opcode == kTgWalletChangePublicKeyInternal || opcode == kWalletV5SignedRequestInternal;
}

std::optional<std::uint32_t> get_tg_wallet_request_opcode(const Message *message) {
  if (message == nullptr || message->direction != "in" || !message->destination ||
      !message->content || message->bounced) {
    return std::nullopt;
  }
  // JettonNotify, JettonInternalTransfer and NftOwnershipAssigned relay attacker bytes verbatim.
  if (auto stored = message->opcode32();
      stored && (*stored == 0x7362d09c || *stored == 0x178d4519 || *stored == 0x05138d91)) {
    return std::nullopt;
  }
  auto r_raw = td::base64_decode(td::Slice(message->content->body));
  if (r_raw.is_error()) return std::nullopt;
  auto r_cell = vm::std_boc_deserialize(r_raw.move_as_ok());
  if (r_cell.is_error()) return std::nullopt;
  try {
    bool special = false;
    vm::CellSlice cs = vm::load_cell_slice_special(r_cell.move_as_ok(), special);
    if (!cs.have(512 + 32)) return std::nullopt;
    cs.advance(512);  // signature
    const auto opcode = static_cast<std::uint32_t>(cs.fetch_ulong(32));
    if (!is_tg_wallet_request_opcode(opcode)) return std::nullopt;
    if (message->source.has_value() != is_gasless_request_opcode(opcode)) return std::nullopt;
    return opcode;
  } catch (...) {
    return std::nullopt;
  }
}

}  // namespace mch
