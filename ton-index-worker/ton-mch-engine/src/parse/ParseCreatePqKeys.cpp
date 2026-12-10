#include "parse/Parsers.h"
#include "parse/PSlice.h"

#include "td/utils/misc.h"

namespace mch {

td::Result<Value> parse_create_pq_keys(const td::Ref<vm::Cell> &body) {
  if (body.is_null()) {
    return td::Status::Error("null body");
  }
  bool special = false;
  auto cs = vm::load_cell_slice_special(body, special);
  if (special || cs.size_refs() != 1 || cs.size() != 859 ||
      cs.fetch_ulong(32) != 0x5253564b || cs.fetch_ulong(8) != 2) {
    return td::Status::Error("invalid RSVK v2 body");
  }
  auto network = cs.fetch_long(32);
  if (cs.prefetch_ulong(3) != 4) {
    return td::Status::Error("expected a standard wallet address without anycast");
  }
  TRY_RESULT(wallet, load_address_value(cs));
  unsigned char ml[64], slh[64];
  if (cs.fetch_ulong(8) != 1 || !cs.fetch_bytes(ml, sizeof(ml))) {
    return td::Status::Error("invalid ML-DSA-44 SHA-512 commitment");
  }
  auto slh_ref = cs.fetch_ref();
  if (slh_ref.is_null()) {
    return td::Status::Error("missing SLH-DSA-SHA2-192s commitment ref");
  }
  bool leaf_special = false;
  auto leaf = vm::load_cell_slice_special(slh_ref, leaf_special);
  if (leaf_special || leaf.size_refs() != 0 || leaf.size() != 520 ||
      leaf.fetch_ulong(8) != 2 || !leaf.fetch_bytes(slh, sizeof(slh))) {
    return td::Status::Error("invalid SLH-DSA-SHA2-192s SHA-512 commitment");
  }
  return Value::make_obj({
      {"wallet", std::move(wallet)},
      {"network_global_id", Value::make_int64(network)},
      {"ml_dsa_44_hash", Value::make_str(td::hex_encode(td::Slice(ml, sizeof(ml))))},
      {"slh_dsa_sha2_192s_hash", Value::make_str(td::hex_encode(td::Slice(slh, sizeof(slh))))},
  });
}

}  // namespace mch
