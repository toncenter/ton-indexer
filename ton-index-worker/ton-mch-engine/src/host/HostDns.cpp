#include "host/HostDns.h"

#include "ActionDetector.h"
#include "convert-utils.h"

namespace mch {

td::Result<Value> parse_dns_item(const td::Ref<vm::Cell> &data) {
  TRY_RESULT(state, ActionDetector::parse_dns_item_state(data));
  const auto &auction = state.auction;
  return Value::make_obj({
      {"owner_address", state.owner_address ? Value::make_str(convert::to_raw_address(*state.owner_address))
                                            : Value::null()},
      {"max_bid_address", auction ? Value::make_str(convert::to_raw_address(auction->max_bid_address))
                                  : Value::null()},
      {"max_bid_amount", auction ? Value::make_int(auction->max_bid_amount) : Value::null()},
      {"auction_end_time", auction ? Value::make_int64(static_cast<std::int64_t>(auction->auction_end_time))
                                   : Value::null()},
  });
}

}  // namespace mch
