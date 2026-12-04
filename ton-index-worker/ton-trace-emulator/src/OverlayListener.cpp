
#include "OverlayListener.h"

#include "Statistics.h"

#include "TraceInterfaceDetector.h"
#include <cstdint>
#include <map>
#include <quic/quic-sender.h>
#include <tdutils/td/utils/filesystem.h>

void OverlayListener::start_up() {
    auto pk = ton::PrivateKey{ton::privkeys::Ed25519::random()};
    auto pub = pk.compute_public_key();
    keyring_ = ton::keyring::Keyring::create("");
    td::actor::send_closure(keyring_, &ton::keyring::Keyring::add_key, std::move(pk), true,
                            td::PromiseCreator::lambda([](td::Result<td::Unit>) {}));

    adnl_ = ton::adnl::Adnl::create("", keyring_.get());

    class Callback : public ton::overlay::Overlays::Callback {
    private:
        td::actor::ActorId<OverlayListener> parent_;
    public:
        Callback(td::actor::ActorId<OverlayListener> parent) : parent_(parent) {};

        void receive_message(ton::adnl::AdnlNodeIdShort src, ton::overlay::OverlayIdShort overlay_id, td::BufferSlice data) override {
        }
        void receive_query(ton::adnl::AdnlNodeIdShort src, ton::overlay::OverlayIdShort overlay_id, td::BufferSlice data,
                        td::Promise<td::BufferSlice> promise) override {
            auto B = ton::fetch_tl_object<ton::ton_api::tonNode_getCapabilities>(std::move(data), true);
            if (B.is_error()) {
                promise.set_error(td::Status::Error("not implemented"));
                return;
            }
            
            promise.set_value(ton::create_serialize_tl_object<ton::ton_api::tonNode_capabilities>(0, 0, 0));
        }
        void receive_broadcast(ton::PublicKeyHash src, ton::overlay::OverlayIdShort overlay_id, td::BufferSlice data) override {
            auto B = ton::fetch_tl_object<ton::ton_api::tonNode_externalMessageBroadcast>(std::move(data), true);
            if (B.is_error()) {
                LOG(WARNING) << "Failed to fetch externalMessageBroadcast";
                return;
            }
            auto msg_data = std::move(B.move_as_ok()->message_->data_);
            auto message_r = ton::validator::ExtMessageQ::create_ext_message(std::move(msg_data), block::SizeLimitsConfig::ExtMsgLimits{});
            if (message_r.is_ok()) {
                auto message = message_r.move_as_ok();
                td::actor::send_closure(parent_, &OverlayListener::process_external_message, std::move(message));
            }
        }
        void check_broadcast(ton::PublicKeyHash src, ton::overlay::OverlayIdShort overlay_id, td::BufferSlice data,
                            td::Promise<td::Unit> promise) override {
            auto B = ton::fetch_tl_object<ton::ton_api::tonNode_externalMessageBroadcast>(std::move(data), true);
            if (B.is_error()) {
                LOG(WARNING) << "Failed to fetch externalMessageBroadcast";
                promise.set_error(td::Status::Error("Failed to fetch externalMessageBroadcast"));
                return;
            }

            promise.set_value(td::Unit());
        }
    };
    auto conf_data = td::read_file(global_config_path_).move_as_ok();
    auto conf_json = td::json_decode(conf_data.as_slice()).move_as_ok();
    ton::ton_api::config_global conf;
    if (ton::ton_api::from_json(conf, conf_json.get_object()).is_error()) {
        LOG(ERROR) << "Failed to parse global config";
        return;
    }
    if (!conf.dht_) {
        LOG(ERROR) << "does not contain [dht] section";
        return;
    }
    auto dht_config = ton::dht::Dht::create_global_config(std::move(conf.dht_)).move_as_ok();

    td::Bits256 zero_state_file_hash = conf.validator_->zero_state_->file_hash_;
    auto X = ton::create_hash_tl_object<ton::ton_api::tonNode_shardPublicOverlayId>(0, ton::shardIdAll, zero_state_file_hash);
    td::BufferSlice b{32};
    b.as_slice().copy_from(as_slice(X));
    auto overlay_id_full = ton::overlay::OverlayIdFull{std::move(b)};
    auto overlay_id = overlay_id_full.compute_short_id();
    auto rules = ton::overlay::OverlayPrivacyRules{
        ton::overlay::Overlays::max_fec_broadcast_size(),
        ton::overlay::CertificateFlags::AllowFec,
        std::map<ton::PublicKeyHash, td::uint32>{}};

    td::IPAddress addr;
    if (addr.init_host_port(inet_addr_).is_error()) {
        LOG(ERROR) << "Failed to parse inet_addr: " << inet_addr_ << ". OverlayListener stopped.";
        return;
    }
    adnl_network_manager_ = ton::adnl::AdnlNetworkManager::create();
    ton::adnl::AdnlCategoryMask cat_mask;
    cat_mask[0] = true;
    td::actor::send_closure(adnl_network_manager_, &ton::adnl::AdnlNetworkManager::add_self_addr, addr, std::move(cat_mask), 0);

    td::actor::send_closure(adnl_, &ton::adnl::Adnl::register_network_manager, adnl_network_manager_.get());

    ton::adnl::AdnlAddressList addr_list;
    addr_list.add_udp_adnl_address(addr).ensure();
    addr_list.set_version(static_cast<td::int32>(td::Clocks::system()));
    addr_list.set_reinit_date(ton::adnl::Adnl::adnl_start_time());
    td::actor::send_closure(adnl_, &ton::adnl::Adnl::add_id, ton::adnl::AdnlNodeIdFull{pub}, std::move(addr_list),
                        static_cast<td::uint8>(0));

    dht_ = ton::dht::Dht::create(ton::adnl::AdnlNodeIdShort{pub.compute_short_id()}, "",
            dht_config, keyring_.get(), adnl_.get()).move_as_ok();

    td::actor::send_closure(adnl_, &ton::adnl::Adnl::register_dht_node, dht_.get());

    auto peer_table = td::actor::actor_dynamic_cast<ton::adnl::AdnlPeerTable>(adnl_.get());
    quic_ = td::actor::create_actor<ton::quic::QuicSender>("QuicSender", peer_table, keyring_.get());
    overlays_ = ton::overlay::Overlays::create("", keyring_.get(), adnl_.get(), quic_.get(), dht_.get());
    td::actor::send_closure(overlays_, &ton::overlay::Overlays::create_public_overlay, ton::adnl::AdnlNodeIdShort{pub.compute_short_id()}, overlay_id_full.clone(),
                            std::make_unique<Callback>(actor_id(this)), rules, PSTRING() << "{ \"type\": \"shard\", \"shard_id\": " << ton::shardIdAll << ", \"workchain_id\": " << 0 << " }");
}

void OverlayListener::process_external_message(td::Ref<ton::validator::ExtMessageQ> message) {
    if (mc_data_state_.config_ == nullptr) {
        return;
    }
    auto msg_hash_norm_r = ext_in_msg_get_normalized_hash(message->root_cell());
    if (msg_hash_norm_r.is_error()) {
        LOG(ERROR) << "Failed to get normalized hash for message: " << td::base64_encode(message->root_cell()->get_hash().as_slice()) << ": " << msg_hash_norm_r.move_as_error();
        return;
    }
    auto msg_hash_norm = msg_hash_norm_r.move_as_ok();

    auto destination = block::StdAddress(message->wc(), message->addr());
    auto admission = external_message_admission_->try_acquire(msg_hash_norm, destination);
    if (!admission.accepted) {
        if (admission.reject_reason == ExternalMessageAdmission::RejectReason::Duplicate) {
            LOG(DEBUG) << "Skipping duplicate overlay external message " << td::base64_encode(msg_hash_norm.as_slice());
        } else {
            LOG(DEBUG) << "Rate-limited overlay external message " << td::base64_encode(msg_hash_norm.as_slice())
                << " for destination " << destination.workchain << ":" << destination.addr.to_hex()
                << " (" << admission.accepted_for_destination << "/"
                << ExternalMessageAdmission::kDefaultMaxEmulationsPerDestination << " in "
                << ExternalMessageAdmission::kDefaultWindowSeconds << "s)";
        }
        return;
    }

    LOG(DEBUG) << "Starting processing ExtMessageQ hash norm: " << td::base64_encode(msg_hash_norm.as_slice()) << " addr: " << message->wc() << ":" << message->addr().to_hex();

    auto measurement = std::make_shared<Measurement>();
    measurement->set_finality("pending");
    measurement->set_operation("emulate");
    measurement->set_source("overlay");
    measurement->set_ext_msg_hash_norm(msg_hash_norm);
    measurement->set_ext_msg_hash(message->root_cell()->get_hash().bits());
    measurement->start_otel_child_span("prepare_input");
    measurement->end_otel_child_span("prepare_input");

    auto P = td::PromiseCreator::lambda([SelfId = actor_id(this), msg_hash_norm, measurement](td::Result<Trace> R) mutable {
        if (R.is_error()) {
            td::actor::send_closure(SelfId, &OverlayListener::trace_error, std::move(msg_hash_norm), R.move_as_error(), measurement);
        } else {
            td::actor::send_closure(SelfId, &OverlayListener::trace_received, R.move_as_ok(), measurement);
        }
    });
    measurement->start_otel_child_span("emulate_tail");
    td::actor::create_actor<TraceEmulator>("TraceEmu", mc_data_state_, message->root_cell(), false, std::move(P), measurement).release();

    g_statistics.record_count(EMULATE_SRC_OVERLAY);
}

void OverlayListener::trace_error(td::Bits256 ext_in_msg_hash_norm, td::Status error, MeasurementPtr measurement) {
    LOG(ERROR) << "Failed to emulate trace from msg " << td::base64_encode(ext_in_msg_hash_norm.as_slice()) << ": " << error;
    measurement->mark_otel_error("trace_emulator.emulation_error", error.to_string());
    measurement->end_otel_child_span("emulate_tail");
    measurement->emit_otel_span();
    external_message_admission_->release_message(ext_in_msg_hash_norm);
}

void OverlayListener::trace_received(Trace trace, MeasurementPtr measurement) {
    measurement->end_otel_child_span("emulate_tail");
    external_message_admission_->mark_emulated(trace.ext_in_msg_hash_norm);
    LOG(INFO) << "Emulated trace from msg " << td::base64_encode(trace.ext_in_msg_hash_norm.as_slice()) << ": "
        << trace.transactions_count() << " transactions, " << trace.depth() << " depth";
    measurement->set_transactions_count(trace.transactions_count());
    measurement->set_emulated_transactions_count(trace.root ? trace.root->emulated_transactions_count() : 0);
    measurement->set_trace_root_tx_hash(trace.root_tx_hash);
    measurement->set_otel_attribute("ton.trace.depth", static_cast<std::int64_t>(trace.depth()));
    if constexpr (std::variant_size_v<Trace::Detector::DetectedInterface> > 0) {
        auto P = td::PromiseCreator::lambda([SelfId = actor_id(this), ext_in_msg_hash_norm = trace.ext_in_msg_hash_norm, measurement](td::Result<Trace> R) {
            if (R.is_error()) {
                td::actor::send_closure(SelfId, &OverlayListener::trace_interfaces_error, ext_in_msg_hash_norm, R.move_as_error(), measurement);
                return;
            }
            td::actor::send_closure(SelfId, &OverlayListener::finish_processing, R.move_as_ok(), measurement);
        });

        std::vector<td::Ref<vm::Cell>> shard_states;
        for (const auto& shard_state : mc_data_state_.shard_blocks_) {
            shard_states.push_back(shard_state.block_state);
        }

        measurement->start_otel_child_span("detect_interfaces");
        td::actor::create_actor<TraceInterfaceDetector>("TraceInterfaceDetector", std::move(shard_states), mc_data_state_.config_, std::move(trace), std::move(P), measurement).release();
    } else {
        finish_processing(std::move(trace), measurement);
    }
}

void OverlayListener::trace_interfaces_error(td::Bits256 ext_in_msg_hash_norm, td::Status error, MeasurementPtr measurement) {
    LOG(ERROR) << "Failed to detect interfaces on trace from msg " << td::base64_encode(ext_in_msg_hash_norm.as_slice()) << ": " << error;
    measurement->mark_otel_error("trace_emulator.interface_error", error.to_string());
    measurement->end_otel_child_span("detect_interfaces");
    measurement->emit_otel_span();
}

void OverlayListener::finish_processing(Trace trace, MeasurementPtr measurement) {
    // The same states TraceInterfaceDetector just ran against (trace_received
    // builds the identical vector), carried on for the classifier's tier-2
    // lookups on the pending-trace path.
    trace.shard_states.reserve(mc_data_state_.shard_blocks_.size());
    for (const auto& shard_state : mc_data_state_.shard_blocks_) {
        trace.shard_states.push_back(shard_state.block_state);
    }
    trace.config = mc_data_state_.config_;
    measurement->end_otel_child_span("detect_interfaces");
    auto P = td::PromiseCreator::lambda([ext_in_msg_hash_norm = trace.ext_in_msg_hash_norm, measurement](td::Result<td::Unit> R) {
        if (R.is_error()) {
            auto error = R.move_as_error();
            LOG(ERROR) << "Failed to insert trace from msg " << td::base64_encode(ext_in_msg_hash_norm.as_slice()) << ": " << error;
            measurement->mark_otel_error("trace_emulator.insert_error", error.to_string());
            measurement->end_otel_child_span("insert_trace");
            measurement->emit_otel_span();
            return;
        }
        LOG(DEBUG) << "Successfully inserted trace from msg " << td::base64_encode(ext_in_msg_hash_norm.as_slice());
        measurement->end_otel_child_span("insert_trace");
        measurement->emit_otel_span();
    });
    trace_processor_(std::move(trace), std::move(P), measurement);
    traces_cnt_++;
}
