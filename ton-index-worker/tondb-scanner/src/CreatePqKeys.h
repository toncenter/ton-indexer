#pragma once

#include "safe-parse.h"
#include "td/utils/misc.h"
#include "vm/cellslice.h"

#include <cstdint>
#include <string>

namespace create_pq_keys {

constexpr std::int32_t opcode = 0x5253564b;

struct Commitments {
  std::string wallet;
  std::int32_t network_global_id;
  std::string ml_dsa_44_hash;
  std::string slh_dsa_sha2_192s_hash;
};

// Shared by the block writer and the action classifier. Check both cell
// boundaries before extracting the two opaque SHA-512 commitments.
inline td::Result<Commitments> parse(const td::Ref<vm::Cell>& body) {
  return safe_parse::guard("RSVK", [&]() -> td::Result<Commitments> {
    if (body.is_null()) {
      return td::Status::Error("null body");
    }
    bool special = false;
    auto cs = vm::load_cell_slice_special(body, special);
    if (special || cs.size_refs() != 1 || cs.size() != 859 ||
        cs.fetch_ulong(32) != opcode || cs.fetch_ulong(8) != 2) {
      return td::Status::Error("invalid RSVK v2 body");
    }
    auto network = static_cast<std::int32_t>(cs.fetch_long(32));
    if (cs.fetch_ulong(3) != 4) {
      return td::Status::Error("expected a standard wallet address without anycast");
    }
    auto wc = cs.fetch_long(8);
    td::Bits256 account;
    unsigned char ml[64], slh[64];
    if (!cs.fetch_bits_to(account) || cs.fetch_ulong(8) != 1 || !cs.fetch_bytes(ml, sizeof(ml))) {
      return td::Status::Error("invalid ML-DSA-44 SHA-512 commitment");
    }
    auto ref = cs.fetch_ref();
    if (ref.is_null()) {
      return td::Status::Error("missing SLH-DSA-SHA2-192s commitment ref");
    }
    auto leaf = vm::load_cell_slice_special(ref, special);
    if (special || leaf.size_refs() != 0 || leaf.size() != 520 ||
        leaf.fetch_ulong(8) != 2 || !leaf.fetch_bytes(slh, sizeof(slh))) {
      return td::Status::Error("invalid SLH-DSA-SHA2-192s SHA-512 commitment");
    }
    return Commitments{std::to_string(wc) + ":" + account.to_hex(), network,
                       td::hex_encode(td::Slice(ml, sizeof(ml))), td::hex_encode(td::Slice(slh, sizeof(slh)))};
  });
}

}  // namespace create_pq_keys
