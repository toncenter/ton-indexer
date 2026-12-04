#pragma once
#include <td/actor/actor.h>
#include <tdutils/td/utils/JsonBuilder.h>
#include <tl/generate/auto/tl/ton_api_json.h>
#include <dht/dht.hpp>
#include <overlay/overlays.h>
#include <validator/impl/external-message.hpp>
#include <emulator/transaction-emulator.h>
#include <memory>
#include "ExternalMessageAdmission.h"
#include "IndexData.h"
#include "Measurement.h"
#include "TraceEmulator.h"


class OverlayListener : public td::actor::Actor {
private:
    using TraceProcessorFn = std::function<void(Trace, td::Promise<td::Unit>, MeasurementPtr)>;
    std::string global_config_path_;
    std::string inet_addr_;
    TraceProcessorFn trace_processor_;
    std::shared_ptr<ExternalMessageAdmission> external_message_admission_;

    td::actor::ActorOwn<ton::overlay::Overlays> overlays_;
    td::actor::ActorOwn<ton::adnl::Adnl> adnl_;
    td::actor::ActorOwn<ton::adnl::AdnlSenderEx> quic_;
    td::actor::ActorOwn<ton::keyring::Keyring> keyring_;
    td::actor::ActorOwn<ton::dht::Dht> dht_;
    td::actor::ActorOwn<ton::adnl::AdnlNetworkManager> adnl_network_manager_;

    schema::MasterchainBlockDataState mc_data_state_;
    
    int traces_cnt_{0};

    void process_external_message(td::Ref<ton::validator::ExtMessageQ> message);
    void trace_error(td::Bits256 ext_in_msg_hash, td::Status error, MeasurementPtr measurement);
    void trace_received(Trace trace, MeasurementPtr measurement);
    void trace_interfaces_error(td::Bits256 ext_in_msg_hash, td::Status error, MeasurementPtr measurement);
    void finish_processing(Trace trace, MeasurementPtr measurement);

public:
    OverlayListener(std::string global_config_path, std::string inet_addr, TraceProcessorFn trace_processor,
                    std::shared_ptr<ExternalMessageAdmission> external_message_admission = nullptr)
        : global_config_path_(std::move(global_config_path)), inet_addr_(std::move(inet_addr)),
          trace_processor_(std::move(trace_processor)), external_message_admission_(std::move(external_message_admission)) {
        if (!external_message_admission_) {
            external_message_admission_ = std::make_shared<ExternalMessageAdmission>();
        }
    };

    virtual void start_up() override;

    void set_mc_data_state(schema::MasterchainBlockDataState mc_data_state) {
        mc_data_state_ = std::move(mc_data_state);
    }
};
