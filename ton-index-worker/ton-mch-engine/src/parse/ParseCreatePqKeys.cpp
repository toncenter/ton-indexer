#include "parse/Parsers.h"
#include "parse/PSlice.h"

#include "td/utils/misc.h"

namespace mch {

td::Result<Value> parse_create_pq_keys(const td::Ref<vm::Cell> &body) {
  bool special = false;
  auto cs = vm::load_cell_slice_special(body, special);
  if (special || cs.size_refs() != 0 || cs.size() != 867 ||
      cs.fetch_ulong(32) != 0x5253564b || cs.fetch_ulong(8) != 1) {
    return td::Status::Error("invalid RSVK v1 body");
  }
  auto network = cs.fetch_long(32);
  if (cs.prefetch_ulong(3) != 4) {
    return td::Status::Error("expected a standard wallet address without anycast");
  }
  TRY_RESULT(wallet, load_address_py(cs));
  unsigned char ml[32], slh[32];
  if (cs.fetch_ulong(8) != 1 || !cs.fetch_bytes(ml, sizeof(ml)) ||
      cs.fetch_ulong(8) != 2 || !cs.fetch_bytes(slh, sizeof(slh))) {
    return td::Status::Error("invalid RSVK v1 commitments");
  }
  return Value::make_obj({
      {"wallet", std::move(wallet)},
      {"network_global_id", Value::make_int64(network)},
      {"ml_dsa_44_hash", Value::make_str(td::hex_encode(td::Slice(ml, sizeof(ml))))},
      {"slh_dsa_sha2_192s_hash", Value::make_str(td::hex_encode(td::Slice(slh, sizeof(slh))))},
  });
}

}  // namespace mch
