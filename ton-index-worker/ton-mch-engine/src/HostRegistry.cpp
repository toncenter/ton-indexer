// Host binding registries and dispatch. Per-protocol predicate
// and fn implementations live in src/host/*; this file owns the host_fns() /
// host_predicates() maps and the rt_call_hostfn dispatch.
#include "HostRegistry.h"

#include "BuildRuntime.h"
#include "host/HostImpls.h"

#include "vm/excno.hpp"

#include <exception>
#include <new>

namespace mch {

const std::map<std::string, HostFnEntry> &host_fns() {
  static const std::map<std::string, HostFnEntry> fns = {
      {"dedust_swap_legs", {dedust_swap_legs, 4}},
      {"dedust_v2_swap_min_out", {dedust_v2_swap_min_out, 1}},
      {"is_pton_master", {is_pton_master, 1}},
      {"tonstakers_pool_addr", {tonstakers_pool_addr, 1}},
      {"nft_transfer_data", {nft_transfer_data, 1}},
      {"telegram_nft_purchase_data", {telegram_nft_purchase_data, 1}},
      {"nft_offer_init", {nft_offer_init, 1}},
      {"nft_fixed_sale_init", {nft_fixed_sale_init, 1}},
      {"nft_fixed_sale_fee", {nft_fixed_sale_fee, 2}},
      {"nft_fixed_sale_new_price", {nft_fixed_sale_new_price, 1}},
      {"nft_ownership_accepted", {nft_ownership_accepted, 1}},
      {"tgbtc_mint_data", {tgbtc_mint_data, 3}},
      {"stonfi_v1_swap_data", {stonfi_v1_swap_data, 2}},
      {"dedust_deposit_final_data", {dedust_deposit_final_data, 1}},
      {"dedust_deposit_partial_data", {dedust_deposit_partial_data, 1}},
      {"tonco_deposit_liquidity_data", {tonco_deposit_liquidity_data, 4}},
      {"tonco_withdraw_payouts", {tonco_withdraw_payouts, 4}},
      {"tonco_swap_data", {tonco_swap_data, 1}},
      // stonfi_v2_swap_data reads the in-leg by block type instead of a
      // hash-seed-dependent first event node, so it is deterministic.
      {"stonfi_v2_swap_data", {stonfi_v2_swap_data, 1}},
  };
  return fns;
}

const HostFnEntry *find_hostfn(const std::string &name) {
  auto it = host_fns().find(name);
  return it != host_fns().end() ? &it->second : nullptr;
}

EvalResult rt_call_hostfn(BuildEnv &env, const std::string &name,
                          const std::vector<Value> &args) {
  return rt_call_hostfn(env, name, find_hostfn(name), args);
}

EvalResult rt_call_hostfn(BuildEnv &env, const std::string &name,
                          const HostFnEntry *entry, const std::vector<Value> &args) {
  if (entry == nullptr) {
    return rt_fault("unknown host fn '" + name + "'");
  }
  // Name the fn (and its anchor) for the [mch-reject] line: the fault below and
  // any host_reject() inside the fn both read them off the context.
  RejectCtx ctx = reject_ctx();
  ctx.fn = &name;
  ctx.anchor = env.anchor;
  RejectScope scope(ctx);
  if (args.size() != static_cast<std::size_t>(entry->arity)) {
    EvalResult r = rt_fault(name + ": bad arguments");
    reject_log(r.message);
    return r;
  }
  EvalResult r;
  try {
    r = entry->fn(env, args);
  } catch (const vm::VmError &e) {
    r = rt_fault(e.get_msg());
  } catch (const std::bad_alloc &) {
    throw;
  } catch (const std::exception &e) {
    r = rt_fault(e.what());
  }
  if (r.faulted) {
    reject_log(r.message);
  }
  return r;
}

const std::map<std::string, HostPredFn> &host_predicates() {
  static const std::map<std::string, HostPredFn> preds = {
      // Predicate anchor has no opcode or btype prefilter.
      {"single_contract_deploy", single_contract_deploy},
      {"sale_contract_deploy", sale_contract_deploy},
      {"state_init_deploy", state_init_deploy},
  };
  return preds;
}

const std::map<std::string, HostShaperFn> &host_shapers() {
  static const std::map<std::string, HostShaperFn> shapers = {
      {"getgems_proxy_insert", getgems_proxy_insert},
      {"nft_transfer_parent_absorb", nft_transfer_parent_absorb},
      {"tgbtc_deploy_absorb", tgbtc_deploy_absorb},
  };
  return shapers;
}

}  // namespace mch
