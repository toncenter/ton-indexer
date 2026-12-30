#include "td/utils/port/signals.h"
#include "td/utils/OptionParser.h"
#include "td/utils/format.h"
#include "td/utils/logging.h"
#include "td/utils/check.h"

#include "crypto/vm/cp0.h"
#include "crypto/vm/boc.h"

#include "td/utils/tests.h"
#include "td/actor/actor.h"
#include "td/utils/base64.h"
#include "crypto/block/block.h"
#include "vm/cells/Cell.h"
#include "convert-utils.h"
#include "ActionDetector.h"
#include "IndexData.h"
#include "smc-interfaces/execute-smc.h"
#include "smc-interfaces/Multisig.h"
#include "smc-interfaces/Telemint.h"
#include "smc-fixture.h"
#include "parse_contract_methods.h"


TEST(TonDbScanner, get_method_uses_snapshot_time) {
    vm::init_op_cp0();
    // DROP the method id; NOW. The timestamp comes from the MC snapshot,
    // independently of the date/time at which this historical block is replayed.
    auto code = vm::CellBuilder().store_long(0x30f823, 24).finalize();
    auto data = vm::CellBuilder().finalize();
    auto address = block::StdAddress(0, td::Bits256::zero());
    for (auto now : {1600000000U, 1700000000U, 1600000000U}) {
        auto config = test_smc_config(now);
        auto result = execute_smc_method<1>(address, code, data, config, "snapshot_time", {},
                                            {vm::StackEntry::Type::t_int}).move_as_ok();
        ASSERT_EQ(result[0].as_int()->to_long(), now);
    }
    ASSERT_TRUE(execute_smc_method(address, code, data, nullptr, "snapshot_time", {}).is_error());
}

TEST(TonDbScanner, jetton_missing_getter_is_not_a_failed_getter) {
    vm::init_op_cp0();
    auto config = test_smc_config(1700000000);
    auto address = block::StdAddress(0, td::Bits256::zero());
    auto data = vm::CellBuilder().finalize();
    auto throw11 = vm::CellBuilder().store_long(0xf20b, 16).finalize();
    auto missing = JettonWalletDetectorR::detect(address, test_method_dispatcher(42, throw11), data, {}, config);
    ASSERT_TRUE(missing.is_error());
    ASSERT_EQ(missing.error().code(), JettonWalletDetectorR::NOT_JETTON_WALLET);
    // Identical exit code, but this time it was thrown INSIDE get_wallet_data.
    auto failed = JettonWalletDetectorR::detect(address, test_method_dispatcher(97026, throw11), data, {}, config);
    ASSERT_TRUE(failed.is_error());
    ASSERT_EQ(failed.error().code(), SMC_METHOD_NOT_FOUND);
    // An unknown dispatcher or an invalid return shape is not proof of absence.
    auto unsupported = JettonWalletDetectorR::detect(address, throw11, data, {}, config);
    ASSERT_TRUE(unsupported.is_error());
    ASSERT_TRUE(unsupported.error().code() != JettonWalletDetectorR::NOT_JETTON_WALLET);
    auto invalid = JettonWalletDetectorR::detect(address,
        test_method_dispatcher(97026, vm::CellBuilder().store_long(0x71, 8).finalize()), data, {}, config);
    ASSERT_TRUE(invalid.is_error());
    ASSERT_TRUE(invalid.error().code() != JettonWalletDetectorR::NOT_JETTON_WALLET);
}

TEST(TonDbScanner, contract_methods_resolve_libraries) {
    vm::init_op_cp0();
    auto throw11 = vm::CellBuilder().store_long(0xf20b, 16).finalize();
    auto wallet = test_method_dispatcher(97026, throw11);
    auto ordinary = test_method_dispatcher(42, throw11);
    auto config = test_smc_config(1700000000, {wallet, ordinary});
    auto wallet_ref = test_library_reference(wallet);
    auto ordinary_ref = test_library_reference(ordinary);
    auto methods = parse_contract_methods(wallet_ref, config.get()).move_as_ok();
    ASSERT_EQ(methods.size(), 1u);
    ASSERT_EQ(methods[0], 97026ULL);
    // Once known, code metadata survives a missing library in another config.
    ASSERT_TRUE(parse_contract_methods(wallet_ref).is_ok());
    auto missing_config = test_smc_config(1700000000);
    ASSERT_TRUE(parse_contract_methods(wallet_ref, missing_config.get()).is_ok());
    ASSERT_TRUE(parse_contract_methods_uncached(wallet_ref, missing_config.get()).is_error());
    auto address = block::StdAddress(0, td::Bits256::zero());
    auto data = vm::CellBuilder().finalize();
    auto missing = JettonWalletDetectorR::detect(address, ordinary_ref, data, {}, config);
    ASSERT_TRUE(missing.is_error());
    ASSERT_EQ(missing.error().code(), JettonWalletDetectorR::NOT_JETTON_WALLET);
    auto failed = JettonWalletDetectorR::detect(address, wallet_ref, data, {}, config);
    ASSERT_TRUE(failed.is_error());
    ASSERT_EQ(failed.error().code(), SMC_METHOD_NOT_FOUND);
}

TEST(TonDbScanner, nft_identity_survives_metadata_errors) {
    vm::init_op_cp0();
    auto config = test_smc_config(1700000000);
    auto address = block::StdAddress(0, td::Bits256::zero());
    auto owner = block::StdAddress(-1, td::Bits256::zero());
    auto empty = vm::CellBuilder().finalize();
    for (auto content : std::vector<td::Ref<vm::Cell>>{{}, empty, vm::CellBuilder().store_long(255, 8).finalize()}) {
        auto result = NftItemDetectorR::detect(address, test_nft_code(true, test_address_cell(owner), content),
                                               empty, {}, config).move_as_ok();
        ASSERT_TRUE(result.init && result.owner_address == owner && !result.content);
    }
    auto uninitialized = NftItemDetectorR::detect(address, test_nft_code(false, {}, {}), empty, {}, config).move_as_ok();
    ASSERT_TRUE(!uninitialized.init && !uninitialized.owner_address);
    auto ownerless = NftItemDetectorR::detect(address, test_nft_code(true, test_address_cell(), {}), empty, {}, config).move_as_ok();
    ASSERT_TRUE(ownerless.init && !ownerless.owner_address);
    ASSERT_TRUE(NftItemDetectorR::detect(address, test_nft_code(true, {}, empty), empty, {}, config).is_error());

    auto throw11 = vm::CellBuilder().store_long(0xf20b, 16).finalize();
    auto absent = NftItemDetectorR::detect(address, test_method_dispatcher(42, throw11), empty, {}, config);
    ASSERT_EQ(absent.error().code(), NftItemDetectorR::NOT_NFT_ITEM);
    auto failed = NftItemDetectorR::detect(address, test_method_dispatcher(102351, throw11), empty, {}, config);
    ASSERT_EQ(failed.error().code(), SMC_METHOD_NOT_FOUND);
    auto unsupported = NftItemDetectorR::detect(address, throw11, empty, {}, config);
    ASSERT_TRUE(unsupported.error().code() != NftItemDetectorR::NOT_NFT_ITEM);

    // A real shard dictionary exercises collection lookup and the address
    // round-trip. Content getter throws, but the core identity remains valid.
    auto collection = block::StdAddress(0, td::Bits256::ones());
    auto item_code = test_nft_code(true, test_address_cell(owner), empty, test_address_cell(collection));
    auto lookup_failed = NftItemDetectorR::detect(address, item_code, empty, {}, config);
    ASSERT_TRUE(lookup_failed.is_error() && lookup_failed.error().code() != NftItemDetectorR::NOT_NFT_ITEM);
    for (bool match : {true, false}) {
        auto lookup_code = vm::CellBuilder().store_long(0x30, 8).store_long(0x89, 8)
            .store_ref(test_address_cell(match ? address : owner)).finalize();
        auto collection_code = test_methods_dispatcher({{92067, lookup_code}, {68445, throw11}});
        auto result = NftItemDetectorR::detect(address, item_code, empty,
            {test_shard_with_account(collection, collection_code)}, config);
        if (match) {
            auto item = result.move_as_ok();
            ASSERT_TRUE(item.init && item.owner_address == owner && !item.content);
        } else {
            ASSERT_EQ(result.error().code(), NftItemDetectorR::NOT_NFT_ITEM);
        }
    }
}

TEST(TonDbScanner, fixed_price_sale_without_marketplace_and_royalty_addresses) {
    vm::init_op_cp0();
    auto config = test_smc_config(1700000000);
    auto address = block::StdAddress(0, td::Bits256::zero());
    auto empty = vm::CellBuilder().finalize();
    // Marketplace: PUSHSLICE addr_none; NFT and owner; PUSHINT price;
    // then fee and royalty: PUSHSLICE addr_none, PUSHINT amount.
    auto push_sale = [&](vm::CellBuilder& body) {
        body.store_long(0x8b02, 16);
        for (int i = 0; i < 2; i++) {
            body.store_long(0x89, 8).store_ref(test_address_cell(address));
        }
        body.store_long(0x75, 8).store_long(0x8b0271, 24).store_long(0x8b0272, 24);
    };

    vm::CellBuilder sale_body;
    sale_body.store_long(0x82, 8).store_long(2, 5).store_long(0x46495850, 35).store_long(0x7071, 16);
    push_sale(sale_body);
    auto sale = GetGemsNftFixPriceSale::detect(address, test_method_dispatcher(72748, sale_body.finalize()), empty,
                                               config).move_as_ok();
    ASSERT_TRUE(!sale.marketplace_address && !sale.marketplace_fee_address && !sale.royalty_address);
    ASSERT_TRUE(sale.nft_owner_address == address);

    vm::CellBuilder sale_v4_body;
    sale_v4_body.store_long(0x7071, 16);
    push_sale(sale_v4_body);
    sale_v4_body.store_long(0x70843f6d, 32);  // PUSHINT 0, PUSHPOW2DEC 64 (query_id), PUSHNULL
    auto sale_v4 = GetGemsNftFixPriceSaleV4::detect(address, test_method_dispatcher(122483, sale_v4_body.finalize()),
                                                    empty, config).move_as_ok();
    ASSERT_TRUE(!sale_v4.marketplace_address && !sale_v4.marketplace_fee_address && !sale_v4.royalty_address);
    ASSERT_TRUE(sale_v4.nft_owner_address == address);
    ASSERT_EQ(UINT64_MAX, sale_v4.sold_query_id);
}

TEST(convert, to_uint64) {
    ASSERT_EQ(0ULL, convert::to_uint64(td::make_refint(0)).move_as_ok());
    ASSERT_TRUE(convert::to_uint64(td::make_refint(-1)).is_error());
    ASSERT_TRUE(convert::to_uint64(td::dec_string_to_int256(std::string("18446744073709551616"))).is_error());
}

TEST(TonDbScanner, multisig_order_validates_integer_bounds) {
    vm::init_op_cp0();
    auto config = test_smc_config(1700000000);
    auto address = block::StdAddress(0, td::Bits256::zero());
    auto empty = vm::CellBuilder().finalize();
    vm::Dictionary signers{8};
    CHECK(signers.set(td::BitArray<8>::zero(), vm::load_cell_slice_ref(test_address_cell(address))));
    auto signers_cell = signers.get_root_cell();

    // get_order_address(seqno) -> DROP; PUSHREFSLICE self (self-referential order).
    auto self_order_addr = vm::CellBuilder().store_long(0x30, 8).store_long(0x89, 8)
        .store_ref(test_address_cell(address)).finalize();

    auto make_order_code = [&](uint16_t seqno_op, uint16_t threshold_op, uint16_t mask_op,
                               uint16_t approvals_op, uint16_t exp_op) {
        auto emit_op = [](vm::CellBuilder& b, uint16_t op) {
            if (op <= 0xff) {
                b.store_long(op, 8);
            } else {
                b.store_long(op, 16);
            }
        };
        vm::CellBuilder body;
        body.store_long(0x89, 8).store_ref(test_address_cell(address));  // multisig_address
        emit_op(body, seqno_op);                                         // order_seqno
        emit_op(body, threshold_op);                                     // threshold
        body.store_long(0x70, 8);                                        // sent_for_execution = 0
        body.store_long(0x88, 8).store_ref(signers_cell);                // signers
        emit_op(body, mask_op);                                          // approvals_mask
        emit_op(body, approvals_op);                                     // approvals_num
        emit_op(body, exp_op);                                           // expiration_date
        body.store_long(0x88, 8).store_ref(empty);                       // order
        return test_methods_dispatcher({{123832, body.finalize()}, {111399, self_order_addr}});
    };

    auto run_order = [&](const td::Ref<vm::Cell>& code) {
        return MultisigOrder::detect(address, code, empty, {test_shard_with_account(address, code)}, config);
    };

    // Official multisig-v2 wallet code (hash D3D14DA9...EABBAC) verifies order_address via get_order_address.
    static constexpr const char kMultisigV2CodeB64[] =
        "te6ccgECEgEABJUAART/APSkE/S88sgLAQIBYgIDAsrQM9DTAwFxsJJfA+D6QDAi10nAAJJfA+AC0x8BIMAAkl8E4AHTPwHtRNDT"
        "/wEB0wcBAdTTBwEB9ATSAAEB0SiCEPcYUQ+64w8FREPIUAYBy/9QBAHLBxLMAQHLB/QAAQHKAMntVAQFAgEgDA0BnjgG0/8BKLOO"
        "EiCE/7qSMCSWUwW68uPw4gWkBd4B0gABAdMHAQHTLwEB1NEjkSaRKuJSMHj0Dm+h8uPvHscF8uPvIPgjvvLgbyD4I6FUbXAGApo2"
        "OCaCEHUJf126jroGghCjLFm/uo6p+CgYxwXy4GUD1NEQNBA2RlD4AH+OjSF49HxvpSCRMuMNAbPmWxA1UDSSNDbiUFQT4w1AFVAz"
        "BAoJAdT4BwODDPlBMAODCPlBMPgHUAahgSf4AaBw+DaBEgZw+DaggSvscPg2oIEdmHD4NqAipgYioIEFOSagJ6Bw+DgjpIECmCeg"
        "cPg4oAOmBliggQbgUAWgUAWgQwNw+DdZoAGgHL7y4GT4KFADBwK4AXACyFjPFgEBy//JiCLIywH0APQAywDJcCH5AHTIywISygfL"
        "/8nQyIIQnHP7olgKAssfyz8mAcsHUlDMUAsByy8bzCoBygAKlRkBywcIkTDiECRwQImAGIBQ2zwRCACSjkXIWAHLBVAFzxZQA/oC"
        "VHEjI+1E7UXtR59byFADzxfJE3dQA8trzMztZ+1l7WR0f+0RmHYBy2vMAc8X7UHt8QHy/8kB+wDbBgLiNgTT/wEB0y8BAdMHAQHT"
        "/wEB1NH4KFAFAXACyFjPFgEBy//JiCLIywH0APQAywDJcAH5AHTIywISygfL/8nQG8cF8uBlJvkAGrpRk74ZsPLgZgf4I77y4G9E"
        "FFBW+AB/jo0hePR8b6UgkTLjDQGz5lsRCgH6AtdM0NMfASCCEPE4Hlu6jmqCEB0M+9O6jl5sRNMHAQHUIX9wjhdREnj0fG+lMiGZ"
        "UwK68uBnAqQC3gGzEuZsISDCAPLgbiPCAPLgbVMwu/LgbQH0BCF/cI4XURJ49HxvpTIhmVMCuvLgZwKkAt4BsxLmbCEw0VUjkTDi"
        "4w0LABAw0wfUAvsA0QFDv3T/aiaGn/gIDpg4CA6mmDgID6AmkAAIDoiBqvgoD8EdDA4CAWYPEADC+AcDgwz5QTADgwj5QTD4B1AG"
        "oYEn+AGgcPg2gRIGcPg2oIEr7HD4NqCBHZhw+DagIqYGIqCBBTkmoCegcPg4I6SBApgnoHD4OKADpgZYoIEG4FAFoFAFoEMDcPg3"
        "WaABoADxsMr7UTQ0/8BAdMHAQHU0wcBAfQE0gABAdEjf3COF1ESePR8b6UyIZlTArry4GcCpALeAbMS5mwhUjC68uBsIX9wjhdR"
        "Enj0fG+lMiGZUwK68uBnAqQC3gGzEuZsITAiwgDy4G4kwgDy4G1SQ7vy4G0BkjN/kQPiA4AFZsMn+CgBAXACyFjPFgEBy//JiCLI"
        "ywH0APQAywDJcAH5AHTIywISygfL/8nQgEQhCAmMFqAYchWwszwXcsN9YFccUdYcFZ8q18EnjQLz1klHz";
    auto official_wallet_code = vm::std_boc_deserialize(td::base64_decode(kMultisigV2CodeB64).move_as_ok()).move_as_ok();
    ASSERT_TRUE(MULTISIG_WALLET_CODE_HASHES.count(official_wallet_code->get_hash().to_hex()) == 1u);
    auto wallet_data = vm::CellBuilder()
                           .store_zeroes(256)
                           .store_long(1, 8)
                           .store_long(1, 1).store_ref(signers_cell)
                           .store_long(1, 8)
                           .store_long(0, 1)
                           .store_long(0, 1)
                           .finalize();
    auto derived_stack = execute_smc_method<1>(
        address, official_wallet_code, wallet_data, config, "get_order_address",
        {vm::StackEntry(td::make_refint(0))}, {vm::StackEntry::Type::t_slice}).move_as_ok();
    auto derived_order_addr = convert::to_std_address(derived_stack[0].as_slice()).move_as_ok();
    auto ok_order = MultisigOrder::detect(
        derived_order_addr, make_order_code(0x70, 0x71, 0x70, 0x70, 0x843e), empty,
        {test_shard_with_account(address, official_wallet_code, wallet_data)}, config).move_as_ok();
    ASSERT_EQ(ok_order.expiration_date->to_dec_string(), "9223372036854775807");

    auto expect_err = [](const td::Result<MultisigOrder::Result>& r, const char* want) {
        ASSERT_TRUE(r.is_error());
        ASSERT_EQ(r.error().message().str(), want);
    };

    // Unofficial wallet code must be rejected even when integer bounds are valid.
    expect_err(run_order(make_order_code(0x70, 0x71, 0x70, 0x70, 0x843e)),
               "Multisig wallet code hash mismatch");

    // 2^63, -1, NaN, and out-of-range fields must fail integer validation before wallet verification.
    for (const auto& [s, t, m, a, e] : std::vector<std::tuple<uint16_t, uint16_t, uint16_t, uint16_t, uint16_t>>{
             {0x70, 0x71, 0x70, 0x70, 0x833e}, {0x70, 0x71, 0x70, 0x70, 0x7f},
             {0x70, 0x71, 0x70, 0x70, 0x83ff}, {0x7f, 0x71, 0x70, 0x70, 0x71},
             {0x83ff, 0x71, 0x70, 0x70, 0x71}, {0x70, 0x831f, 0x70, 0x70, 0x71},
             {0x70, 0x71, 0x7f, 0x70, 0x71},   {0x70, 0x71, 0x70, 0x831f, 0x71}}) {
        expect_err(run_order(make_order_code(s, t, m, a, e)), "Invalid multisig order integer field");
    }
}

TEST(TonDbScanner, detectors_reject_nan_and_preserve_sentinels) {
    vm::init_op_cp0();
    auto config = test_smc_config(1700000000);
    auto address = block::StdAddress(0, td::Bits256::zero());
    auto empty = vm::CellBuilder().finalize();

    auto run_multisig = [&](uint16_t seqno_op, uint16_t threshold_op) -> td::Result<MultisigContract::Result> {
        vm::CellBuilder body;
        if (seqno_op <= 0xff) body.store_long(seqno_op, 8); else body.store_long(seqno_op, 16);
        if (threshold_op <= 0xff) body.store_long(threshold_op, 8); else body.store_long(threshold_op, 16);
        body.store_long(0x6d6d, 16);  // signers = null, proposers = null
        auto code = test_method_dispatcher(107307, body.finalize());
        td::Result<MultisigContract::Result> out;
        td::actor::Scheduler sched({td::actor::Scheduler::NodeInfo{1, 1}});
        sched.run_in_context([&] {
            td::actor::create_actor<MultisigContract>("msig", address, code, empty, AllShardStates{}, config,
                td::PromiseCreator::lambda([&](td::Result<MultisigContract::Result> r) {
                    out = std::move(r);
                    td::actor::SchedulerContext::get().stop();
                })).release();
        });
        sched.run();
        return out;
    };

    // Multisig v2 uses next_order_seqno = -1 when allow_arbitrary_order_seqno is set.
    auto msig_arb = run_multisig(0x7f, 0x71).move_as_ok();
    ASSERT_EQ(msig_arb.next_order_seqno->to_dec_string(), "-1");
    ASSERT_TRUE(run_multisig(0x83ff, 0x71).is_error());
    ASSERT_TRUE(run_multisig(0x70, 0x831f).is_error());

    auto run_collection = [&](uint16_t next_idx_op) -> td::Result<NftCollectionDetectorR::Result> {
        vm::CellBuilder body;
        if (next_idx_op <= 0xff) body.store_long(next_idx_op, 8); else body.store_long(next_idx_op, 16);
        body.store_long(0x88, 8).store_ref(vm::CellBuilder().store_long(0x01, 8).finalize());
        body.store_long(0x89, 8).store_ref(test_address_cell());
        auto code = test_method_dispatcher(102491, body.finalize());
        td::Result<NftCollectionDetectorR::Result> out;
        td::actor::Scheduler sched({td::actor::Scheduler::NodeInfo{1, 1}});
        sched.run_in_context([&] {
            td::actor::create_actor<NftCollectionDetectorR>("col", address, code, empty, AllShardStates{}, config,
                td::PromiseCreator::lambda([&](td::Result<NftCollectionDetectorR::Result> r) {
                    out = std::move(r);
                    td::actor::SchedulerContext::get().stop();
                })).release();
        });
        sched.run();
        return out;
    };

    // TEP-62 uses next_item_index = -1 for non-sequential collections (e.g. TON DNS).
    auto col_nonseq = run_collection(0x7f).move_as_ok();
    ASSERT_EQ(col_nonseq.next_item_index->to_dec_string(), "-1");
    ASSERT_TRUE(run_collection(0x83ff).is_error());

    auto run_jetton_master = [&](uint16_t supply_op) -> td::Result<JettonMasterDetectorR::Result> {
        vm::CellBuilder body;
        if (supply_op <= 0xff) body.store_long(supply_op, 8); else body.store_long(supply_op, 16);
        body.store_long(0x71, 8);                                                              // mintable
        body.store_long(0x89, 8).store_ref(test_address_cell());                               // admin
        body.store_long(0x88, 8).store_ref(vm::CellBuilder().store_long(0x01, 8).finalize());  // content
        body.store_long(0x88, 8).store_ref(empty);                                             // wallet_code
        auto code = test_method_dispatcher(106029, body.finalize());
        td::Result<JettonMasterDetectorR::Result> out;
        td::actor::Scheduler sched({td::actor::Scheduler::NodeInfo{1, 1}});
        sched.run_in_context([&] {
            td::actor::create_actor<JettonMasterDetectorR>("jm", address, code, empty, AllShardStates{}, config,
                td::PromiseCreator::lambda([&](td::Result<JettonMasterDetectorR::Result> r) {
                    out = std::move(r);
                    td::actor::SchedulerContext::get().stop();
                })).release();
        });
        sched.run();
        return out;
    };
    ASSERT_TRUE(run_jetton_master(0x83ff).is_error());
    ASSERT_TRUE(run_jetton_master(0x7f).is_error());

    // GetGems fixprice sale rejects NaN price.
    vm::CellBuilder nan_sale;
    nan_sale.store_long(0x82, 8).store_long(2, 5).store_long(0x46495850, 35).store_long(0x7071, 16);
    nan_sale.store_long(0x8b02, 16);
    nan_sale.store_long(0x89, 8).store_ref(test_address_cell(address));
    nan_sale.store_long(0x89, 8).store_ref(test_address_cell(address));
    nan_sale.store_long(0x83ff, 16).store_long(0x8b0271, 24).store_long(0x8b0272, 24);
    ASSERT_TRUE(GetGemsNftFixPriceSale::detect(address, test_method_dispatcher(72748, nan_sale.finalize()),
                                               empty, config).is_error());

    // DNS auction_end_time / last_fill_up_time must reject 2^63 (to_long() wraps to INT64_MIN).
    auto dns_root = NftItemDetectorR::get_dot_ton_dns_root_addr();
    auto dns_root_code = test_method_dispatcher(92067,
        vm::CellBuilder().store_long(0x30, 8).store_long(0x89, 8).store_ref(test_address_cell(address)).finalize());
    auto run_dns = [&](uint16_t time_op) -> NftItemDetectorR::Result {
        vm::CellBuilder nft_body;
        nft_body.store_long(0x7f70, 16)
            .store_long(0x89, 8).store_ref(test_address_cell(dns_root))
            .store_long(0x89, 8).store_ref(test_address_cell(address))
            .store_long(0x88, 8).store_ref(empty);
        auto domain_body = vm::CellBuilder().store_long(0x89, 8)
            .store_ref(vm::CellBuilder().store_bytes("test").finalize()).finalize();
        auto dnsresolve_body = vm::CellBuilder().store_long(0x3030, 16).store_long(0x786d, 16).finalize();
        vm::CellBuilder auction_body;
        auction_body.store_long(0x89, 8).store_ref(test_address_cell(address))
            .store_long(0x71, 8).store_long(time_op, 16);
        auto fillup_body = vm::CellBuilder().store_long(time_op, 16).finalize();
        auto item_code = test_methods_dispatcher({
            {102351, nft_body.finalize()},
            {119378, domain_body},
            {123660, dnsresolve_body},
            {80697, auction_body.finalize()},
            {91481, fillup_body},
        });
        td::Result<NftItemDetectorR::Result> out;
        td::actor::Scheduler sched({td::actor::Scheduler::NodeInfo{1, 1}});
        sched.run_in_context([&] {
            td::actor::create_actor<NftItemDetectorR>("dns", address, item_code, empty,
                AllShardStates{test_shard_with_account(dns_root, dns_root_code)}, config,
                td::PromiseCreator::lambda([&](td::Result<NftItemDetectorR::Result> r) {
                    out = std::move(r);
                    td::actor::SchedulerContext::get().stop();
                })).release();
        });
        sched.run();
        return out.move_as_ok();
    };
    auto dns_overflow = run_dns(0x833e);  // 2^63
    ASSERT_TRUE(dns_overflow.dns_entry.has_value());
    ASSERT_TRUE(!dns_overflow.dns_entry->auction_end_time.has_value());
    ASSERT_TRUE(!dns_overflow.dns_entry->last_fill_up_time.has_value());
    auto dns_valid = run_dns(0x8427);  // 2^40 - 1
    ASSERT_TRUE(dns_valid.dns_entry.has_value());
    ASSERT_TRUE(dns_valid.dns_entry->auction_end_time.has_value());
    ASSERT_EQ(*dns_valid.dns_entry->auction_end_time, (uint64_t{1} << 40) - 1);
    ASSERT_TRUE(dns_valid.dns_entry->last_fill_up_time.has_value());
    ASSERT_EQ(*dns_valid.dns_entry->last_fill_up_time, (uint64_t{1} << 40) - 1);
}

TEST(convert, to_raw_address) {
    auto address = vm::std_boc_deserialize(td::base64_decode(td::Slice("te6ccgEBAQEAJAAAQ4ARhy+Ifz/haSyza6FGBWNSde+ZjHy+uBieS1O4PxaPVnA=")).move_as_ok()).move_as_ok();
    auto raw_address_serialized = convert::to_raw_address(vm::load_cell_slice_ref(address));
    CHECK(raw_address_serialized.is_ok());
    ASSERT_EQ("0:8C397C43F9FF0B49659B5D0A302B1A93AF7CCC63E5F5C0C4F25A9DC1F8B47AB3", raw_address_serialized.move_as_ok());
}

TEST(convert, to_raw_address_with_anycast) {
    // tx hash 692263ed0c02006a42c2570c1526dc0968e9ef36849086e7888599f5f7745f3b
    auto address = vm::std_boc_deserialize(td::base64_decode(td::Slice("te6ccgEBAQEAKAAAS74kmhnMAhgIba/WWH4XFusx+cERuqOcvI+CfNEkWIYKL2ECy/pq")).move_as_ok()).move_as_ok();
    auto raw_address_serialized = convert::to_raw_address(vm::load_cell_slice_ref(address));
    CHECK(raw_address_serialized.is_ok());
    ASSERT_EQ("0:249A19CFF5961F85C5BACC7E70446EA8E72F23E09F34491621828BD840B2FE9A", raw_address_serialized.move_as_ok());
}

TEST(convert, to_raw_addr_var_with_anycast) {
    vm::CellBuilder builder;
    CHECK(builder.store_long_bool(3, 2));  // addr_var$11
    CHECK(builder.store_bool_bool(true));  // just$1
    CHECK(builder.store_uint_leq(30, 1));  // anycast depth
    CHECK(builder.store_bool_bool(true));  // rewrite prefix
    CHECK(builder.store_long_bool(1, 9));  // address length
    CHECK(builder.store_long_bool(0, 32)); // workchain
    CHECK(builder.store_bool_bool(false)); // address

    auto raw_address = convert::to_raw_address(vm::load_cell_slice_ref(builder.finalize()));
    CHECK(raw_address.is_ok());
    ASSERT_EQ("var$0:1:8", raw_address.move_as_ok());
}

TEST(convert, rejects_addr_var_with_anycast_deeper_than_address) {
    vm::CellBuilder builder;
    CHECK(builder.store_long_bool(3, 2));  // addr_var$11
    CHECK(builder.store_bool_bool(true));  // just$1
    CHECK(builder.store_uint_leq(30, 1));  // anycast depth
    CHECK(builder.store_bool_bool(true));  // rewrite prefix
    CHECK(builder.store_long_bool(0, 9));  // address length
    CHECK(builder.store_long_bool(0, 32)); // workchain

    auto raw_address = convert::to_raw_address(vm::load_cell_slice_ref(builder.finalize()));
    CHECK(raw_address.is_error());
}

TEST(convert, to_std_address) {
    auto address = vm::std_boc_deserialize(td::base64_decode(td::Slice("te6ccgEBAQEAJAAAQ4ARhy+Ifz/haSyza6FGBWNSde+ZjHy+uBieS1O4PxaPVnA=")).move_as_ok()).move_as_ok();
    auto std_address_serialized = convert::to_std_address(vm::load_cell_slice_ref(address));
    CHECK(std_address_serialized.is_ok());
    td::Bits256 addr;
    addr.from_hex(td::Slice("8C397C43F9FF0B49659B5D0A302B1A93AF7CCC63E5F5C0C4F25A9DC1F8B47AB3"));
    ASSERT_EQ(block::StdAddress(0, addr), std_address_serialized.move_as_ok());
}

TEST(convert, to_std_address_with_anycast) {
    auto address = vm::std_boc_deserialize(td::base64_decode(td::Slice("te6ccgEBAQEAKAAAS74kmhnMAhgIba/WWH4XFusx+cERuqOcvI+CfNEkWIYKL2ECy/pq")).move_as_ok()).move_as_ok();
    auto std_address_serialized = convert::to_std_address(vm::load_cell_slice_ref(address));
    CHECK(std_address_serialized.is_ok());
    td::Bits256 addr;
    addr.from_hex(td::Slice("249A19CFF5961F85C5BACC7E70446EA8E72F23E09F34491621828BD840B2FE9A"));
    ASSERT_EQ(block::StdAddress(0, addr), std_address_serialized.move_as_ok());
}

TEST(TonDbScanner, ActionDetector_transfer_forward_payload) {
  ActionDetector detector(0, nullptr, td::Promise<ParsedBlockPtr>());
  auto tx = schema::Transaction();
  tx.account = block::StdAddress(0, td::Bits256::zero());
  tx.in_msg.emplace();
  tx.in_msg->source = convert::to_raw_address(tx.account);
  schema::JettonWalletDataV2 wallet{};
  wallet.jetton = tx.account;
  schema::NFTItemDataV2 nft{};
  nft.index = td::make_refint(0);

  using Cell = td::Ref<vm::Cell>;
  Cell custom = vm::CellBuilder().store_long(7, 3).finalize();
  Cell child = vm::CellBuilder().store_long(17, 5).finalize();
  Cell empty = vm::CellBuilder().finalize();
  Cell text = vm::CellBuilder().store_long(0, 32).store_long(65, 8).finalize();
  Cell mixed = vm::CellBuilder().store_long(5, 3).store_ref(child).store_ref(empty).finalize();
  Cell refs_only = vm::CellBuilder().store_ref(child).finalize();

  for (bool jetton : {true, false}) {
    auto check = [&](Cell payload, bool by_ref) {
      vm::CellBuilder body;
      body.store_long(jetton ? 0x0f8a7ea5 : 0x5fcc3d14, 32).store_long(1, 64);
      if (jetton) {
        body.store_long(1, 4).store_long(1, 8);  // amount
      }
      body.store_long(0, 2).store_long(0, 2);  // destination and response, addr_none
      body.store_long(1, 1).store_ref(custom).store_long(0, 4);  // zero forward amount
      body.store_long(by_ref, 1);
      if (by_ref) {
        body.store_ref(payload);
      } else {
        body.append_cellslice(vm::load_cell_slice(payload));
      }
      auto slice = vm::load_cell_slice_ref(body.finalize());
      auto verify = [&](const auto& transfer) {
        ASSERT_TRUE(transfer.custom_payload.not_null());
        ASSERT_TRUE(custom->get_hash() == transfer.custom_payload->get_hash());
        if (!by_ref && payload == empty) {
          ASSERT_TRUE(transfer.forward_payload.is_null());
        } else {
          ASSERT_TRUE(transfer.forward_payload.not_null());
          ASSERT_TRUE(payload->get_hash() == transfer.forward_payload->get_hash());
        }
      };
      if (jetton) {
        verify(detector.parse_jetton_transfer(wallet, tx, slice).move_as_ok());
      } else {
        verify(detector.parse_nft_transfer(nft, tx, slice).move_as_ok());
      }
    };
    for (const auto& payload : {empty, text, mixed, refs_only}) {
      check(payload, false);
      check(payload, true);
    }
  }
}

TEST(TonDbScanner, ActionDetector_parse_jetton_burn) {
  // message payload for tx xiOZW3mVbHkCtgLxQqXVAg4DIgxrTE3j9lHw6H3P/Yg=, correct layout
  auto message_payload = vm::load_cell_slice_ref(vm::std_boc_deserialize(td::base64_decode(
    td::Slice("te6cckEBAgEAOQABZllfB7xUbeTvz/ieq1AezMgZqAEPdvSWQKq0LY5UE5PZzQsh8ADqxh1H03XLREV/xoLz4QEAAaAxtO6I")).move_as_ok()).move_as_ok());

  auto transaction = schema::Transaction();
  transaction.account = block::StdAddress(std::string("EQCk6s76oduqQH_3Y3O7fxjWVoUXtD3Ev6-NbHjjDmfG1drE")); // jetton wallet
  transaction.in_msg = std::make_optional(schema::Message());
  transaction.in_msg->source = "0:87BB7A4B20555A16C72A09C9ECE68590F80075630EA3E9BAE5A222BFE34179F0"; // owner
  auto* descr = std::get_if<schema::TransactionDescr_ord>(&transaction.description);
  CHECK(descr != nullptr);
  descr->aborted = false;

  const std::string jetton_master_raw = "0:BDF3FA8098D129B54B4F73B5BAC5D1E1FD91EB054169C3916DFC8CCD536D1000";
  auto jetton_master_address = block::StdAddress::parse(jetton_master_raw);
  CHECK(jetton_master_address.is_ok());

  schema::JettonWalletDataV2 jetton_wallet;
  jetton_wallet.jetton = jetton_master_address.move_as_ok();

  ActionDetector detector(0, nullptr, td::Promise<ParsedBlockPtr>());
  auto result = detector.parse_jetton_burn(jetton_wallet, transaction, message_payload);
  CHECK(result.is_ok());
  auto burn = result.move_as_ok();
  ASSERT_EQ(transaction.in_msg->source.value(), burn.owner);
  ASSERT_EQ(convert::to_raw_address(transaction.account), burn.jetton_wallet);
  ASSERT_EQ(jetton_master_raw, burn.jetton_master);
  ASSERT_EQ(6083770390284902059, burn.query_id);
  ASSERT_TRUE(burn.custom_payload.not_null());
  ASSERT_EQ("A3FBB2B6DF19CEAA089D2794A26845822A2284D59B277469D167FFC19D00E44B", burn.custom_payload->get_hash().to_hex());
  CHECK(td::BigIntG<257>(8267792794) == **burn.amount.get());
}

namespace {

schema::Transaction make_dns_item_transaction(bool success, bool aborted = false) {
  auto transaction = schema::Transaction();
  transaction.account = block::StdAddress::parse("0:5F1FCBE33DD66EF4267536C21822E481634E243B35A1AEDBF1B5967F89105087").move_as_ok();
  transaction.lt = 108213061000003;
  transaction.in_msg = std::make_optional(schema::Message());
  transaction.in_msg->source = "0:8D745B27477C40ECB255E1DD360895BDB8C7E72856ECE1F281A0957FF8C15C36";
  transaction.in_msg->bounced = false;
  auto* descr = std::get_if<schema::TransactionDescr_ord>(&transaction.description);
  CHECK(descr != nullptr);
  descr->aborted = aborted;
  schema::TrComputePhase_vm compute{};
  compute.success = success;
  descr->compute_ph = compute;
  return transaction;
}

schema::NFTItemDataV2 make_dot_ton_item() {
  schema::NFTItemDataV2 item;
  item.collection_address = NftItemDetectorR::get_dot_ton_dns_root_addr();
  return item;
}

td::Ref<vm::CellSlice> change_dns_record_body(td::Slice key, bool with_value) {
  vm::CellBuilder cb;
  CHECK(cb.store_long_bool(0x4eb1f0f9, 32));
  CHECK(cb.store_long_bool(0, 64));
  CHECK(cb.store_bits_bool(td::sha256_bits256(key)));
  if (with_value) {
    CHECK(cb.store_ref_bool(vm::CellBuilder().finalize()));
  }
  return vm::load_cell_slice_ref(cb.finalize());
}

}  // namespace

TEST(TonDbScanner, ActionDetector_parse_dns_wallet_write) {
  ActionDetector detector(0, nullptr, td::Promise<ParsedBlockPtr>());
  auto transaction = make_dns_item_transaction(true);
  auto item = make_dot_ton_item();

  auto set = detector.parse_dns_wallet_write(item, transaction, change_dns_record_body("wallet", true));
  CHECK(set.has_value());
  ASSERT_EQ(transaction.in_msg->source.value(), set->writer);
  ASSERT_EQ(convert::to_raw_address(transaction.account), convert::to_raw_address(set->nft_item_address));
  ASSERT_EQ(transaction.lt, set->transaction_lt);
  ASSERT_EQ(0x4eb1f0f9u, set->op);

  auto del = detector.parse_dns_wallet_write(item, transaction, change_dns_record_body("wallet", false));
  CHECK(del.has_value());

  vm::CellBuilder edit;
  CHECK(edit.store_long_bool(0x1a0b9d51, 32));
  CHECK(edit.store_long_bool(0, 64));
  CHECK(edit.store_ref_bool(vm::CellBuilder().finalize()));
  auto edit_content = detector.parse_dns_wallet_write(item, transaction, vm::load_cell_slice_ref(edit.finalize()));
  CHECK(edit_content.has_value());
  ASSERT_EQ(0x1a0b9d51u, edit_content->op);
}

TEST(TonDbScanner, ActionDetector_parse_dns_wallet_write_rejects) {
  ActionDetector detector(0, nullptr, td::Promise<ParsedBlockPtr>());
  auto transaction = make_dns_item_transaction(true);
  auto item = make_dot_ton_item();

  CHECK(!detector.parse_dns_wallet_write(item, transaction, change_dns_record_body("site", true)));

  vm::CellBuilder short_body;
  CHECK(short_body.store_long_bool(0x4eb1f0f9, 32));
  CHECK(short_body.store_long_bool(0, 64));
  CHECK(short_body.store_long_bool(0, 40));
  CHECK(!detector.parse_dns_wallet_write(item, transaction, vm::load_cell_slice_ref(short_body.finalize())));

  auto aborted = make_dns_item_transaction(true, true);
  CHECK(!detector.parse_dns_wallet_write(item, aborted, change_dns_record_body("wallet", true)));

  auto failed = make_dns_item_transaction(false);
  CHECK(!detector.parse_dns_wallet_write(item, failed, change_dns_record_body("wallet", true)));

  schema::NFTItemDataV2 other_item;
  other_item.collection_address = block::StdAddress::parse("0:BDF3FA8098D129B54B4F73B5BAC5D1E1FD91EB054169C3916DFC8CCD536D1000").move_as_ok();
  CHECK(!detector.parse_dns_wallet_write(other_item, transaction, change_dns_record_body("wallet", true)));
}

namespace {

td::Bits256 bits256_from_base64(td::Slice b64) {
  auto decoded = td::base64_decode(b64).move_as_ok();
  CHECK(decoded.size() == 32);
  td::Bits256 res;
  res.as_slice().copy_from(td::Slice(decoded.data(), decoded.size()));
  return res;
}

td::Ref<vm::Cell> make_op_body(uint32_t op, uint64_t query_id = 0) {
  vm::CellBuilder cb;
  CHECK(cb.store_long_bool(op, 32));
  CHECK(cb.store_long_bool(query_id, 64));
  return cb.finalize();
}

td::Ref<vm::Cell> make_dns_deploy_body(const block::StdAddress& bidder, td::Slice domain) {
  vm::CellBuilder domain_cb;
  CHECK(domain_cb.store_bytes_bool(domain));
  vm::CellBuilder cb;
  CHECK(block::tlb::t_MsgAddressInt.store_std_address(cb, bidder));
  CHECK(cb.store_ref_bool(domain_cb.finalize()));
  return cb.finalize();
}

td::Ref<vm::Cell> make_dns_item_data_cell(const block::StdAddress& collection,
                                          bool initialized,
                                          const std::optional<block::StdAddress>& owner = std::nullopt,
                                          const std::optional<ActionDetector::DnsItemAuction>& auction = std::nullopt,
                                          uint64_t last_fill_up_time = 0) {
  vm::CellBuilder cb;
  CHECK(cb.store_bits_bool(td::Bits256::ones()));
  CHECK(block::tlb::t_MsgAddressInt.store_std_address(cb, collection));
  if (!initialized) {
    return cb.finalize();
  }
  if (owner) {
    CHECK(block::tlb::t_MsgAddressInt.store_std_address(cb, *owner));
  } else {
    CHECK(cb.store_long_bool(0, 2));  // addr_none
  }
  CHECK(cb.store_ref_bool(vm::CellBuilder().finalize()));
  CHECK(cb.store_ref_bool(vm::CellBuilder().finalize()));
  if (auction) {
    vm::CellBuilder acb;
    CHECK(block::tlb::t_MsgAddressInt.store_std_address(acb, auction->max_bid_address));
    CHECK(block::tlb::t_Grams.store_integer_ref(acb, auction->max_bid_amount));
    CHECK(acb.store_long_bool(auction->auction_end_time, 64));
    CHECK(cb.store_maybe_ref(acb.finalize()));
  } else {
    CHECK(cb.store_maybe_ref(td::Ref<vm::Cell>{}));
  }
  CHECK(cb.store_long_bool(last_fill_up_time, 64));
  return cb.finalize();
}

schema::Transaction make_dns_auction_tx(const block::StdAddress& item,
                                        td::Slice hash_b64,
                                        uint64_t lt,
                                        uint32_t now,
                                        const block::StdAddress& source,
                                        int64_t value,
                                        td::Ref<vm::Cell> body,
                                        std::vector<schema::Message> out_msgs = {},
                                        bool success = true,
                                        bool aborted = false,
                                        bool bounced = false) {
  schema::Transaction tx;
  tx.account = item;
  tx.hash = bits256_from_base64(hash_b64);
  tx.lt = lt;
  tx.now = now;
  tx.mc_seqno = 46000000;
  tx.in_msg = schema::Message{};
  tx.in_msg->source = convert::to_raw_address(source);
  tx.in_msg->destination = convert::to_raw_address(item);
  tx.in_msg->value = schema::CurrencyCollection{td::make_refint(td::BigInt256(value)), {}};
  tx.in_msg->bounced = bounced;
  tx.in_msg->body = std::move(body);
  tx.out_msgs = std::move(out_msgs);
  auto* descr = std::get_if<schema::TransactionDescr_ord>(&tx.description);
  CHECK(descr != nullptr);
  descr->aborted = aborted;
  schema::TrComputePhase_vm compute{};
  compute.success = success;
  descr->compute_ph = compute;
  return tx;
}

schema::Message make_dns_out_msg(const block::StdAddress& dest, int64_t value, uint32_t op) {
  schema::Message msg;
  msg.destination = convert::to_raw_address(dest);
  msg.value = schema::CurrencyCollection{td::make_refint(td::BigInt256(value)), {}};
  msg.body = make_op_body(op);
  return msg;
}

}  // namespace

TEST(TonDbScanner, ActionDetector_parse_dns_item_state) {
  auto mainnet_root = block::StdAddress::parse("0:B774D95EB20543F186C06B371AB88AD704F7E256130CAF96189368A7D0CB6CCF").move_as_ok();
  auto owner = block::StdAddress::parse("0:6540EEDC059E667A3F8475C718251D2FF5514348A622838E0AFB2610B85C43F2").move_as_ok();
  auto bidder = block::StdAddress::parse("0:24658F45A9FEEE05ED0D06A0A19C5C665A9465259A6B5EC1ABB7194F4FCC3BCE").move_as_ok();

  auto null_state = ActionDetector::parse_dns_item_state({}).move_as_ok();
  ASSERT_TRUE(!null_state.initialized);

  auto uninit_state = ActionDetector::parse_dns_item_state(make_dns_item_data_cell(mainnet_root, false)).move_as_ok();
  ASSERT_TRUE(!uninit_state.initialized);

  ActionDetector::DnsItemAuction auc{bidder, td::make_refint(td::BigInt256(997259531)), 1796301647};
  auto active_auc = ActionDetector::parse_dns_item_state(
      make_dns_item_data_cell(mainnet_root, true, std::nullopt, auc, 1796298047)).move_as_ok();
  ASSERT_TRUE(active_auc.initialized);
  ASSERT_TRUE(!active_auc.owner_address.has_value());
  CHECK(active_auc.auction.has_value());
  ASSERT_EQ(bidder, active_auc.auction->max_bid_address);
  ASSERT_EQ("997259531", active_auc.auction->max_bid_amount->to_dec_string());
  ASSERT_EQ(1796301647u, active_auc.auction->auction_end_time);

  auto owned = ActionDetector::parse_dns_item_state(
      make_dns_item_data_cell(mainnet_root, true, owner, std::nullopt, 1764419937)).move_as_ok();
  ASSERT_TRUE(owned.initialized);
  CHECK(owned.owner_address.has_value());
  ASSERT_EQ(owner, *owned.owner_address);
  ASSERT_TRUE(!owned.auction.has_value());
}

TEST(TonDbScanner, ActionDetector_dns_auction_replay) {
  auto mainnet_root = block::StdAddress::parse("0:B774D95EB20543F186C06B371AB88AD704F7E256130CAF96189368A7D0CB6CCF").move_as_ok();
  auto testnet_root = block::StdAddress::parse("0:E33ED33A42EB2032059F97D90C706F8400BB256D32139CA707F1564AD699C7DD").move_as_ok();
  CHECK(NftItemDetectorR::is_dot_ton_dns_root_addr(mainnet_root));
  CHECK(NftItemDetectorR::is_dot_ton_dns_root_addr(testnet_root));

  // Open by deploy
  {
    auto item = block::StdAddress::parse("0:8B98C2771DA12C48E13AFE190639E5CC0E8D2434C84656A1478E47D3C0388F37").move_as_ok();
    auto bidder = block::StdAddress::parse("0:24658F45A9FEEE05ED0D06A0A19C5C665A9465259A6B5EC1ABB7194F4FCC3BCE").move_as_ok();
    auto tx = make_dns_auction_tx(item, "dCQtHoR0VxXvdM4YIdIPI4efEWDiFzcXp7nmLq/YFxc=", 120711163000044, 1796298047,
                                  mainnet_root, 997259531, make_dns_deploy_body(bidder, "hooverhning"));
    ActionDetector::DnsItemState final_state{true, std::nullopt,
        ActionDetector::DnsItemAuction{bidder, td::make_refint(td::BigInt256(997259531)), 1796301647}};
    auto events = ActionDetector::replay_dns_auction_block(mainnet_root, ActionDetector::DnsItemState{}, final_state, {&tx});
    ASSERT_EQ(1u, events.size());
    ASSERT_TRUE(!events[0].claim);
    ASSERT_TRUE(!events[0].release);
    CHECK(events[0].bid.has_value());
    ASSERT_EQ(bidder, events[0].bid->bidder);
    ASSERT_EQ("997259531", events[0].bid->amount->to_dec_string());
    ASSERT_EQ("deploy", events[0].bid->opens.value());
    ASSERT_EQ(1796301647u, events[0].bid->auction_end_time.value());
    ASSERT_TRUE(!events[0].bid->outbid.has_value());
  }

  // Bid with outbid on testnet
  {
    auto item = block::StdAddress::parse("0:52194833F800D7B97ADF22CEC86BFCB822D15C4ADCCD0A7853664F5B902CF069").move_as_ok();
    auto prev_bidder = block::StdAddress::parse("0:21B82AD03C66C471B14E0CC853092719780F45CAF78990BDA10318A3E3CF621D").move_as_ok();
    auto bidder = block::StdAddress::parse("0:D6BE03809AC9A3CF3DB7A8CBCFD331E3C75D4967CF5124E2FAB836B537811952").move_as_ok();
    auto tx = make_dns_auction_tx(item, "Qrzw+hADOxG7IP2bq2kYpEYjiPi3zNhSmHM5Ho0dBQI=", 112720229000003, 1795869899,
                                  bidder, 1050000000, vm::CellBuilder().finalize(),
                                  {make_dns_out_msg(prev_bidder, 997212132, 0x557cea20)});
    ActionDetector::DnsItemState seed{true, std::nullopt,
        ActionDetector::DnsItemAuction{prev_bidder, td::make_refint(td::BigInt256(997212132)), 1795869950}};
    ActionDetector::DnsItemState final_state{true, std::nullopt,
        ActionDetector::DnsItemAuction{bidder, td::make_refint(td::BigInt256(1050000000)), 1795869959}};
    auto events = ActionDetector::replay_dns_auction_block(testnet_root, seed, final_state, {&tx});
    ASSERT_EQ(1u, events.size());
    CHECK(events[0].bid.has_value());
    ASSERT_EQ(bidder, events[0].bid->bidder);
    ASSERT_EQ("1050000000", events[0].bid->amount->to_dec_string());
    ASSERT_TRUE(!events[0].bid->opens.has_value());
    ASSERT_EQ(1795869959u, events[0].bid->auction_end_time.value());
    CHECK(events[0].bid->outbid.has_value());
    ASSERT_EQ(prev_bidder, events[0].bid->outbid->address);
    ASSERT_EQ("997212132", events[0].bid->outbid->amount->to_dec_string());
  }

  // Claim
  {
    auto item = block::StdAddress::parse("0:88BDC2CC32C2D6D09B71E48CCD77E307825DF39D071F1DEA2AE60C4FD23554DD").move_as_ok();
    auto winner = block::StdAddress::parse("0:6540EEDC059E667A3F8475C718251D2FF5514348A622838E0AFB2610B85C43F2").move_as_ok();
    auto tx = make_dns_auction_tx(item, "Ie/VipzBCoEW2fGsNOWrp6drsDTLH1H04w8osgvxOR8=", 64122209000003, 1764419937,
                                  winner, 15000000, make_op_body(0x4eb1f0f9),
                                  {make_dns_out_msg(mainnet_root, 4764226242, 0x370fec51)});
    ActionDetector::DnsItemState seed{true, std::nullopt,
        ActionDetector::DnsItemAuction{winner, td::make_refint(td::BigInt256(4886683878)), 1736670300}};
    ActionDetector::DnsItemState final_state{true, winner, std::nullopt};
    auto events = ActionDetector::replay_dns_auction_block(mainnet_root, seed, final_state, {&tx});
    ASSERT_EQ(1u, events.size());
    CHECK(events[0].claim);
    ASSERT_TRUE(!events[0].release);
    ASSERT_TRUE(!events[0].bid.has_value());
  }

  // Release
  {
    auto item = block::StdAddress::parse("0:88BDC2CC32C2D6D09B71E48CCD77E307825DF39D071F1DEA2AE60C4FD23554DD").move_as_ok();
    auto prev_owner = block::StdAddress::parse("0:6540EEDC059E667A3F8475C718251D2FF5514348A622838E0AFB2610B85C43F2").move_as_ok();
    auto releaser = block::StdAddress::parse("0:0C293593D25DBB037AE4A160D69977ADFBA3ED96BA043661EDD617ACB79E1684").move_as_ok();
    auto tx = make_dns_auction_tx(item, "t82hC/6tR0Kh/4gis7ejVJrgLYHDUGI9oFwCRTwv98U=", 120073139000040, 1796043101,
                                  releaser, 1000000000, make_op_body(0x4ed14b65),
                                  {make_dns_out_msg(prev_owner, 1787570, 0x4ed14b65)});
    ActionDetector::DnsItemState seed{true, prev_owner, std::nullopt};
    ActionDetector::DnsItemState final_state{true, std::nullopt,
        ActionDetector::DnsItemAuction{releaser, td::make_refint(td::BigInt256(1000000000)), 1796647901}};
    auto events = ActionDetector::replay_dns_auction_block(mainnet_root, seed, final_state, {&tx});
    ASSERT_EQ(1u, events.size());
    ASSERT_TRUE(!events[0].claim);
    CHECK(events[0].release);
    CHECK(events[0].bid.has_value());
    ASSERT_EQ(releaser, events[0].bid->bidder);
    ASSERT_EQ("1000000000", events[0].bid->amount->to_dec_string());
    ASSERT_EQ("release", events[0].bid->opens.value());
    ASSERT_EQ(1796647901u, events[0].bid->auction_end_time.value());

  }

  // Forfeit: claim + release + bid in one transaction
  {
    auto item = block::StdAddress::parse("0:EBB5B2FAF907A9A9326516F9E471D3172040EA44A58800EB9C4211E3C423CF60").move_as_ok();
    auto winner = block::StdAddress::parse("0:6540EEDC059E667A3F8475C718251D2FF5514348A622838E0AFB2610B85C43F2").move_as_ok();
    auto releaser = block::StdAddress::parse("0:0C293593D25DBB037AE4A160D69977ADFBA3ED96BA043661EDD617ACB79E1684").move_as_ok();
    auto tx = make_dns_auction_tx(item, "Ie/VipzBCoEW2fGsNOWrp6drsDTLH1H04w8osgvxOR8=", 120073139000050, 1796043101,
                                  releaser, 1000000000, make_op_body(0x4ed14b65),
                                  {make_dns_out_msg(mainnet_root, 500000000, 0x370fec51)});
    ActionDetector::DnsItemState seed{true, std::nullopt,
        ActionDetector::DnsItemAuction{winner, td::make_refint(td::BigInt256(1500000000)), 1764000000}};
    ActionDetector::DnsItemState final_state{true, std::nullopt,
        ActionDetector::DnsItemAuction{releaser, td::make_refint(td::BigInt256(1000000000)), 1796647901}};
    auto events = ActionDetector::replay_dns_auction_block(mainnet_root, seed, final_state, {&tx});
    ASSERT_EQ(1u, events.size());
    CHECK(events[0].claim);
    CHECK(events[0].release);
    CHECK(events[0].bid.has_value());
    ASSERT_EQ(releaser, events[0].bid->bidder);
    ASSERT_EQ("release", events[0].bid->opens.value());
    ASSERT_EQ(1796647901u, events[0].bid->auction_end_time.value());
  }

  // Two bids in one block (deploy + op-0 bid, plus get_static_data after)
  {
    auto item = block::StdAddress::parse("0:8B98C2771DA12C48E13AFE190639E5CC0E8D2434C84656A1478E47D3C0388F37").move_as_ok();
    auto bidder1 = block::StdAddress::parse("0:24658F45A9FEEE05ED0D06A0A19C5C665A9465259A6B5EC1ABB7194F4FCC3BCE").move_as_ok();
    auto bidder2 = block::StdAddress::parse("0:D6BE03809AC9A3CF3DB7A8CBCFD331E3C75D4967CF5124E2FAB836B537811952").move_as_ok();
    auto tx1 = make_dns_auction_tx(item, "dCQtHoR0VxXvdM4YIdIPI4efEWDiFzcXp7nmLq/YFxc=", 120711163000044, 1796298047,
                                   mainnet_root, 997259531, make_dns_deploy_body(bidder1, "hooverhning"));
    auto tx2 = make_dns_auction_tx(item, "Qrzw+hADOxG7IP2bq2kYpEYjiPi3zNhSmHM5Ho0dBQI=", 120711163000046, 1796298047,
                                   bidder2, 1050000000, vm::CellBuilder().finalize(),
                                   {make_dns_out_msg(bidder1, 997259531, 0x557cea20)});
    auto tx3 = make_dns_auction_tx(item, "et41BbL9Ig7tGfDM+kWcNCQPiDzmtW52PZP03+bHYAE=", 120711163000048, 1796298047,
                                   bidder1, 10000000, make_op_body(0x2fcb26a2));
    ActionDetector::DnsItemState final_state{true, std::nullopt,
        ActionDetector::DnsItemAuction{bidder2, td::make_refint(td::BigInt256(1050000000)), 1796301647}};
    auto events = ActionDetector::replay_dns_auction_block(mainnet_root, ActionDetector::DnsItemState{}, final_state,
                                                           {&tx1, &tx2, &tx3});
    ASSERT_EQ(2u, events.size());
    ASSERT_TRUE(!events[0].bid->auction_end_time.has_value());
    ASSERT_EQ("deploy", events[0].bid->opens.value());
    ASSERT_TRUE(!events[1].bid->opens.has_value());
    ASSERT_EQ(1796301647u, events[1].bid->auction_end_time.value());
  }

  // Transactions that leave no record
  {
    auto item = block::StdAddress::parse("0:52194833F800D7B97ADF22CEC86BFCB822D15C4ADCCD0A7853664F5B902CF069").move_as_ok();
    auto bidder = block::StdAddress::parse("0:D6BE03809AC9A3CF3DB7A8CBCFD331E3C75D4967CF5124E2FAB836B537811952").move_as_ok();
    ActionDetector::DnsItemState active_seed{true, std::nullopt,
        ActionDetector::DnsItemAuction{bidder, td::make_refint(td::BigInt256(1050000000)), 1795869959}};

    auto failed = make_dns_auction_tx(item, "Qrzw+hADOxG7IP2bq2kYpEYjiPi3zNhSmHM5Ho0dBQI=", 112720229000003, 1795869899,
                                      bidder, 1060000000, vm::CellBuilder().finalize(), {}, false, false, false);
    auto aborted = make_dns_auction_tx(item, "Qrzw+hADOxG7IP2bq2kYpEYjiPi3zNhSmHM5Ho0dBQI=", 112720229000004, 1795869899,
                                       bidder, 1060000000, vm::CellBuilder().finalize(), {}, true, true, false);
    auto bounced = make_dns_auction_tx(item, "Qrzw+hADOxG7IP2bq2kYpEYjiPi3zNhSmHM5Ho0dBQI=", 112720229000005, 1795869899,
                                       bidder, 1060000000, vm::CellBuilder().finalize(), {}, true, false, true);
    auto refund = make_dns_auction_tx(item, "dCQtHoR0VxXvdM4YIdIPI4efEWDiFzcXp7nmLq/YFxc=", 112720229000006, 1795869899,
                                      testnet_root, 1000000000, make_dns_deploy_body(bidder, "example"));
    auto events = ActionDetector::replay_dns_auction_block(testnet_root, active_seed, active_seed,
                                                           {&failed, &aborted, &bounced, &refund});
    ASSERT_EQ(0u, events.size());

    ActionDetector::DnsItemState owned_seed{true, bidder, std::nullopt};
    auto op0_renew = make_dns_auction_tx(item, "Qrzw+hADOxG7IP2bq2kYpEYjiPi3zNhSmHM5Ho0dBQI=", 112720229000007, 1795869899,
                                         bidder, 100000000, vm::CellBuilder().finalize());
    ASSERT_EQ(0u, ActionDetector::replay_dns_auction_block(testnet_root, owned_seed, owned_seed, {&op0_renew}).size());
  }
}



#if TD_PORT_POSIX

#include "DbEventListener.h"
#include "td/utils/as.h"
#include "td/utils/crypto.h"
#include "ton/ton-tl.hpp"
#include "tl-utils/tl-utils.hpp"

#include <atomic>
#include <mutex>
#include <thread>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace {

td::BufferSlice make_applied_event(ton::BlockSeqno seqno) {
  ton::BlockIdExt block_id{ton::BlockId{ton::masterchainId, ton::shardIdAll, seqno}, ton::RootHash::zero(),
                           ton::FileHash::zero()};
  return ton::serialize_tl_object(
      ton::create_tl_object<ton::ton_api::db_event_blockApplied>(ton::create_tl_block_id(block_id)), true);
}

int open_fifo_writer(const std::string& path, double timeout_sec) {
  auto deadline = td::Timestamp::in(timeout_sec);
  while (!deadline.is_in_past()) {
    int fd = ::open(path.c_str(), O_WRONLY | O_NONBLOCK);
    if (fd >= 0) {
      return fd;
    }
    usleep(50'000);
  }
  return -1;
}

}  // namespace

TEST(db_event_listener, delivers_events_and_survives_fifo_recreation) {
  char tmp_dir[] = "/tmp/tondb-scanner-test-XXXXXX";
  CHECK(mkdtemp(tmp_dir) != nullptr);
  const std::string fifo_path = std::string(tmp_dir) + "/db-events.fifo";

  std::mutex mutex;
  std::vector<ton::BlockSeqno> received;
  auto received_count = [&] {
    std::lock_guard<std::mutex> guard(mutex);
    return received.size();
  };

  td::actor::Scheduler scheduler({td::actor::Scheduler::NodeInfo{1, 1}});
  td::actor::ActorOwn<DbEventListener> listener;
  scheduler.run_in_context([&] {
    listener = td::actor::create_actor<DbEventListener>("listener", fifo_path,
        [&](ton::tl_object_ptr<ton::ton_api::db_Event> event) {
          ton::ton_api::downcast_call(*event, td::overloaded(
              [&](ton::ton_api::db_event_blockApplied &ev) {
                std::lock_guard<std::mutex> guard(mutex);
                received.push_back(ton::create_block_id(ev.block_id_).seqno());
              },
              [](auto &) {}));
        });
  });
  auto run_until = [&](std::size_t expected_count) {
    auto deadline = td::Timestamp::in(10.0);
    while (received_count() < expected_count && !deadline.is_in_past()) {
      scheduler.run(0.05);
    }
    ASSERT_EQ(expected_count, received_count());
  };

  std::thread writer([&] {
    int fd = open_fifo_writer(fifo_path, 8.0);
    CHECK(fd >= 0);
    // Old nodes can interleave a split candidate event with ordinary notifications.
    auto ev1 = make_applied_event(101);
    auto ev2 = make_applied_event(102);
    auto legacy = make_applied_event(999);
    td::as<td::uint32>(legacy.data()) = td::crc32(
        "db.event.blockCandidateReceived block_id:tonNode.blockIdExt = db.Event");
    std::string data(ev1.data(), ev1.size());
    data.append(legacy.data(), 5);
    CHECK(::write(fd, data.data(), data.size()) == static_cast<ssize_t>(data.size()));
    usleep(100'000);
    data.assign(legacy.data() + 5, legacy.size() - 5);
    data.append(ev2.data(), ev2.size());
    CHECK(::write(fd, data.data(), data.size()) == static_cast<ssize_t>(data.size()));
    auto ev3 = make_applied_event(103);
    CHECK(::write(fd, ev3.data(), 5) == 5);
    usleep(100'000);
    CHECK(::write(fd, ev3.data() + 5, ev3.size() - 5) == static_cast<ssize_t>(ev3.size() - 5));
    ::close(fd);
  });
  run_until(3);
  writer.join();
  {
    std::lock_guard<std::mutex> guard(mutex);
    ASSERT_EQ(101u, received[0]);
    ASSERT_EQ(102u, received[1]);
    ASSERT_EQ(103u, received[2]);
  }

  // the listener must hold an exclusive lock so a second reader backs off
  int second_reader = ::open(fifo_path.c_str(), O_RDONLY | O_NONBLOCK);
  CHECK(second_reader >= 0);
  ASSERT_TRUE(flock(second_reader, LOCK_EX | LOCK_NB) != 0 && errno == EWOULDBLOCK);
  ::close(second_reader);

  // recreated FIFO must be picked up
  CHECK(::unlink(fifo_path.c_str()) == 0);
  CHECK(::mkfifo(fifo_path.c_str(), 0660) == 0);
  std::thread writer2([&] {
    int fd = open_fifo_writer(fifo_path, 8.0);
    CHECK(fd >= 0);
    auto ev = make_applied_event(104);
    CHECK(::write(fd, ev.data(), ev.size()) == static_cast<ssize_t>(ev.size()));
    ::close(fd);
  });
  run_until(4);
  writer2.join();
  {
    std::lock_guard<std::mutex> guard(mutex);
    ASSERT_EQ(104u, received[3]);
  }

  scheduler.run_in_context([&] {
    listener.reset();
    td::actor::SchedulerContext::get().stop();
  });
  scheduler.run();
  ::unlink(fifo_path.c_str());
  ::rmdir(tmp_dir);
}

#endif

int main(int argc, char **argv) {
  td::set_default_failure_signal_handler().ensure();
  auto &runner = td::TestsRunner::get_default();
  for (int i = 1; i < argc; ++i) {
    runner.add_substr_filter(argv[i]);
  }
  runner.run_all();
  return 0;
}
