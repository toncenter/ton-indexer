// GetGems sale/auction family deployment predicate.
#include "host/HostImpls.h"

#include "BlockTree.h"

namespace mch {

namespace {

bool has_deployment(const Block *b) {
  if (b == nullptr) {
    return false;
  }
  for (const EventNode *n : b->event_nodes) {
    const Transaction *tx = n != nullptr ? n->tx : nullptr;
    if (tx != nullptr && tx->orig_status != "active" && tx->end_status == "active") {
      return true;
    }
  }
  return false;
}

}  // namespace

// Existence of a deployment on the candidate. Btype is gated in the pattern.
// `> 0`, not `== 1`: deliberately weaker than nft_mint's single_contract_deploy.
bool sale_contract_deploy(const Block *b) {
  return has_deployment(b);
}

}  // namespace mch
