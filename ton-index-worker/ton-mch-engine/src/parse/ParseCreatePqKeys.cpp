#include "parse/Parsers.h"
#include "CreatePqKeys.h"

namespace mch {

td::Result<Value> parse_create_pq_keys(const td::Ref<vm::Cell> &body) {
  TRY_RESULT(keys, create_pq_keys::parse(body));
  return Value::make_obj({
      {"wallet", Value::make_account_raw(std::move(keys.wallet))},
      {"network_global_id", Value::make_int64(keys.network_global_id)},
      {"ml_dsa_44_hash", Value::make_str(std::move(keys.ml_dsa_44_hash))},
      {"slh_dsa_sha2_192s_hash", Value::make_str(std::move(keys.slh_dsa_sha2_192s_hash))},
  });
}

}  // namespace mch
