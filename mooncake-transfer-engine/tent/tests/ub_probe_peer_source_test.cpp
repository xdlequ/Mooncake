// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Handshake anchor degradation of ConnectedProbePeerSource: once a published
// descriptor exists and the peer bootstrap keeps failing, the anchor is
// degraded to "unknown" (endpoint_generation 0) instead of pinning business
// evidence to a stale incarnation. The edge itself must survive.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "tent/runtime/segment.h"
#include "tent/transport/ub/bootstrap.h"
#include "tent/transport/ub/context.h"
#include "tent/transport/ub/endpoint.h"
#include "tent/transport/ub/identity_import.h"
#include "tent/transport/ub/probe_peer_source.h"
#include "tent/transport/ub/probe_provider_standalone.h"
#include "ub_fake_urma.h"

namespace mooncake {
namespace tent {
namespace ub {
namespace {

using namespace fake;

class FakeRemoteTarget final : public RemoteTarget {
   public:
    FakeRemoteTarget(std::string eid, uint32_t uasid, uint32_t id)
        : eid_(std::move(eid)), uasid_(uasid), id_(id) {}
    bool valid() const noexcept override { return valid_; }
    uint32_t id() const noexcept override { return id_; }
    uint32_t uasid() const noexcept override { return uasid_; }
    const std::string& eid() const noexcept override { return eid_; }
    void close() { valid_ = false; }

   private:
    std::string eid_;
    uint32_t uasid_;
    uint32_t id_;
    bool valid_{true};
};

// fake::FakeUrmaAdapter is final and deliberately stops at the RC-shaped
// adapter boundary, so it does not implement the unpooled RM remote-target
// import that UbEndpoint::bindRm() requires. This wrapper delegates everything
// to it and only adds the RM target import/unimport pair.
class RmCapableUrmaAdapter final : public UrmaAdapter {
   public:
    explicit RmCapableUrmaAdapter(DeviceInfo device)
        : inner_(std::make_shared<FakeUrmaAdapter>(std::move(device))) {}

    bool available() const noexcept override { return inner_->available(); }
    uint32_t nativeApiVersion() const noexcept override {
        return inner_->nativeApiVersion();
    }
    size_t nativeSegmentDescriptorSize() const noexcept override {
        return inner_->nativeSegmentDescriptorSize();
    }
    Status initialize() override { return inner_->initialize(); }
    Status shutdown() override { return inner_->shutdown(); }
    Status discoverDevices(std::vector<DeviceInfo>& devices) override {
        return inner_->discoverDevices(devices);
    }
    Status openContext(const DeviceInfo& device, ContextPtr& context) override {
        return inner_->openContext(device, context);
    }
    Status closeContext(ContextPtr& context) override {
        return inner_->closeContext(context);
    }
    Status createJfc(const ContextPtr& context, const JfcOptions& options,
                     JfcPtr& jfc) override {
        return inner_->createJfc(context, options, jfc);
    }
    Status deleteJfc(JfcPtr& jfc) override { return inner_->deleteJfc(jfc); }
    Status registerLocalSegment(const ContextPtr& context, uint64_t address,
                                size_t length, const SegmentOptions& options,
                                LocalSegmentPtr& segment) override {
        return inner_->registerLocalSegment(context, address, length, options,
                                            segment);
    }
    Status unregisterLocalSegment(LocalSegmentPtr& segment) override {
        return inner_->unregisterLocalSegment(segment);
    }
    Status importRemoteSegment(const ContextPtr& context,
                               const SegmentDescriptor& descriptor,
                               const SegmentOptions& options,
                               RemoteSegmentPtr& segment) override {
        return inner_->importRemoteSegment(context, descriptor, options,
                                           segment);
    }
    Status unimportRemoteSegment(RemoteSegmentPtr& segment) override {
        return inner_->unimportRemoteSegment(segment);
    }
    Status createJetty(const ContextPtr& context, const JfcPtr& jfc,
                       const JettyOptions& options, JettyPtr& jetty) override {
        return inner_->createJetty(context, jfc, options, jetty);
    }
    Status deleteJetty(JettyPtr& jetty) override {
        return inner_->deleteJetty(jetty);
    }
    Status bindJetty(const JettyPtr& jetty,
                     const RemoteJettyInfo& remote) override {
        return inner_->bindJetty(jetty, remote);
    }
    Status unbindJetty(const JettyPtr& jetty) override {
        return inner_->unbindJetty(jetty);
    }
    Status resetJetty(const JettyPtr& jetty) override {
        return inner_->resetJetty(jetty);
    }
    Status quiesceJetty(const JettyPtr& jetty, uint32_t timeout_ms,
                        std::vector<Completion>& completions) override {
        return inner_->quiesceJetty(jetty, timeout_ms, completions);
    }
    Status post(const JettyPtr& jetty,
                const std::vector<WorkRequest>& requests,
                size_t& posted_count) override {
        return inner_->post(jetty, requests, posted_count);
    }
    Status poll(const JfcPtr& jfc, size_t maximum,
                std::vector<Completion>& completions) override {
        return inner_->poll(jfc, maximum, completions);
    }

    Status importRemoteTarget(const ContextPtr&, const std::string& eid,
                              uint32_t uasid, uint32_t id, uint16_t trans_mode,
                              uint8_t target_type, uint8_t tp_type,
                              RemoteTargetPtr& target) override {
        target.reset();
        if (trans_mode != kUrmaTransportModeRm ||
            target_type != kUrmaTargetTypeJetty || tp_type != kUrmaTpTypeCtp) {
            return Status::InvalidArgument(
                "RM target profile must be RM/JETTY/CTP");
        }
        if (id == 0) {
            return Status::InvalidArgument("RM target Jetty ID is zero");
        }
        target = std::make_shared<FakeRemoteTarget>(eid, uasid, id);
        return Status::OK();
    }

    Status unimportRemoteTarget(RemoteTargetPtr& target) override {
        if (auto handle =
                std::dynamic_pointer_cast<FakeRemoteTarget>(target)) {
            handle->close();
        }
        target.reset();
        return Status::OK();
    }

   private:
    std::shared_ptr<FakeUrmaAdapter> inner_;
};

JettyOptions rmJettyOptions() {
    JettyOptions options;
    options.trans_mode = kUrmaTransportModeRm;
    options.bind_tp_type_mask = kUrmaTpTypeCtpMask;
    return options;
}

DeviceInfo rmCapableDevice() {
    auto device = fakeDevice();
    device.capabilities.transport_modes = 3;  // RC|RM
    device.kind = DeviceKind::PHYSICAL;
    // Mirrors what publishLocalDevices() publishes: identity resolution stamps
    // EXPLICIT_CONFIG on every device selected through a device_identities
    // record, and anchorPeerIdentityFromSegment() fails closed without it.
    device.kind_source = DeviceKindSource::EXPLICIT_CONFIG;
    device.capabilities.rm_tp_cap = kUrmaTpTypeCtpMask;
    device.capabilities.priority_tp_type_masks[kUrmaMaxPriority] =
        kUrmaTpTypeCtpMask;
    return device;
}

UbExpectedPeerIdentity expectedForRmPeer(const UbBootstrapDesc& desc) {
    UbExpectedPeerIdentity expected;
    expected.segment_name = desc.segment_name;
    expected.local_nic_path = desc.local_nic_path;
    expected.native_device_name = desc.local_device_name;
    expected.device_id = desc.local_device_id;
    expected.eid_index = desc.local_eid_index;
    expected.eid = desc.local_eid;
    expected.physical_device_identity = desc.rm->physical_device_identity;
    expected.device_kind = desc.rm->device_kind;
    expected.transport_modes = desc.rm->transport_modes;
    return expected;
}

// One remote segment whose registered metadata anchors the peer identity:
// topology id 0 carries the peer's NIC and the matching device entry publishes
// the UB transport metadata.
SegmentDesc makePeerSegment(const std::string& name, const DeviceInfo& device) {
    SegmentDesc segment;
    segment.name = name;
    segment.type = SegmentType::Memory;
    segment.rpc_server_addr = "127.0.0.1:9000";
    MemorySegmentDesc memory;
    Topology::NicEntry nic;
    nic.name = device.topology_name;
    nic.type = Topology::NIC_UB;
    nic.numa_node = 0;
    memory.topology.nic_list_.push_back(std::move(nic));
    DeviceDesc device_desc;
    device_desc.name = device.topology_name;
    device_desc.transport_attrs[TransportType::UB] =
        encodeDeviceMetadata(0, device);
    memory.devices.push_back(std::move(device_desc));
    segment.detail = std::move(memory);
    return segment;
}

ProbeBootstrapPort makeResponsePort(const std::string& topology_name,
                                    const std::string& eid) {
    ProbeBootstrapPort port;
    port.port_id = "P0";
    port.topology_name = topology_name;
    port.eid = eid;
    port.target_epoch = 1;
    port.jetty = RemoteJettyRef{eid, 401, 501, 0xACFE};
    port.area_descriptor = makeDescriptor(0xA00000, 4096);
    port.area_length = 4096;
    port.area_epoch = 1;
    port.area_token = 0xACFE;
    port.node_gate_ok = true;
    port.port_gate_ok = true;
    port.profile_gate_ok = true;
    return port;
}

TEST(UbProbePeerSourceTest,
     RepeatedHandshakeFailuresDegradeThePublishedAnchor) {
    const auto device = rmCapableDevice();
    auto adapter = std::make_shared<RmCapableUrmaAdapter>(device);
    ASSERT_TRUE(adapter->initialize().ok());
    ContextPtr probe_context;
    ASSERT_TRUE(adapter->openContext(device, probe_context).ok());

    ProbeParams params;
    params.enabled = true;
    params.jfc_depth = 64;
    // The refresh loop rescans on a fixed 250 ms tick, so the retry backoff and
    // the refresh interval only have to stay near that tick for the three
    // failures to land inside the polling window. These are the smallest values
    // ProbeParams::valid() accepts.
    params.handshake.refresh_interval_ms = 1000;
    params.handshake.retry_backoff_ms = 100;
    params.handshake.timeout_ms = 100;
    ASSERT_TRUE(params.valid());

    StandaloneProbeResourceProvider provider(
        adapter, params, {ProbeLocalPortConfig{0, probe_context, nullptr, 1}},
        nullptr);
    const auto prepared = provider.prepareLocal();
    ASSERT_TRUE(prepared.ok()) << prepared.ToString();
    ASSERT_EQ(provider.publication().ports.size(), 1U);

    auto ub_context = std::make_shared<UbContext>(0, device, adapter);
    ASSERT_TRUE(ub_context->initialize(1, JfcOptions{}).ok());
    auto endpoint = std::make_shared<UbEndpoint>(
        UbEndpointKey{0, 123, 0, "peer/ub:fake0:eid0"}, ub_context, adapter, 1,
        rmJettyOptions());
    ASSERT_TRUE(endpoint->prepare().ok());

    UbBootstrapDesc local;
    ASSERT_TRUE(endpoint
                    ->makeBootstrapDescV2("seg-a", "seg-a/ub:fake0:eid0",
                                          "seg-b/ub:fake0:eid0", 5, 3, 9, local)
                    .ok());
    auto peer = local;
    peer.segment_name = "seg-b";
    peer.local_nic_path = "seg-b/ub:fake0:eid0";
    peer.peer_nic_path = "seg-a/ub:fake0:eid0";
    const auto bound = endpoint->bindRm(peer, expectedForRmPeer(peer));
    ASSERT_TRUE(bound.ok()) << bound.ToString();
    ASSERT_TRUE(endpoint->ready());
    const uint64_t peer_topology_epoch = endpoint->peerTopologyEpoch();
    ASSERT_NE(peer_topology_epoch, 0U);

    const auto segment = makePeerSegment("peer-node", device);
    constexpr uint64_t kPeerIncarnation = 7;

    std::atomic<bool> fail_handshake{false};
    ConnectedProbePeerSource source(
        provider, params, 8,
        [&](const std::string&, const ProbeBootstrapRequest&,
            ProbeBootstrapResponse& response) -> Status {
            if (fail_handshake.load(std::memory_order_acquire)) {
                return Status::InternalError("injected bootstrap failure");
            }
            response.responder_segment = segment.name;
            response.node_incarnation = kPeerIncarnation;
            response.topology_epoch = peer_topology_epoch;
            response.publication_epoch = 1;
            response.ports.push_back(
                makeResponsePort(device.topology_name, device.eid));
            return Status::OK();
        });
    ASSERT_TRUE(source.start().ok());
    source.observe(endpoint, segment, kPeerIncarnation);

    auto wait_for = [](auto&& predicate) {
        for (int attempt = 0; attempt < 400; ++attempt) {
            if (predicate()) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return predicate();
    };

    // One successful bootstrap publishes the descriptor with a live anchor.
    std::vector<ProbePeerDescriptor> descriptors;
    ASSERT_TRUE(wait_for([&] {
        if (!source.snapshot(descriptors).ok()) return false;
        return descriptors.size() == 1 &&
               descriptors.front().endpoint_generation != 0;
    }));
    ASSERT_EQ(descriptors.size(), 1U);
    EXPECT_EQ(descriptors.front().peer_segment_id, 123U);
    EXPECT_EQ(descriptors.front().topology_epoch, peer_topology_epoch);
    EXPECT_EQ(source.supplyStats().probe_anchor_stale, 0U);

    // From here on every bootstrap refresh fails.
    fail_handshake.store(true, std::memory_order_release);
    ASSERT_TRUE(wait_for(
        [&] { return source.supplyStats().probe_anchor_stale >= 1; }));

    const auto stats = source.supplyStats();
    EXPECT_GE(stats.probe_handshake_refresh_failed, 3U);
    EXPECT_EQ(stats.probe_anchor_stale, 1U);

    // The edge survives; only its anchor was degraded to "unknown".
    ASSERT_TRUE(source.snapshot(descriptors).ok());
    ASSERT_EQ(descriptors.size(), 1U);
    EXPECT_EQ(descriptors.front().endpoint_generation, 0U);
    EXPECT_EQ(descriptors.front().peer_segment_id, 123U);

    source.stop();
    EXPECT_TRUE(endpoint->retire().ok());
    EXPECT_TRUE(ub_context->shutdown().ok());
    ASSERT_TRUE(provider.shutdown().ok());
    EXPECT_TRUE(adapter->closeContext(probe_context).ok());
    EXPECT_TRUE(adapter->shutdown().ok());
}

}  // namespace
}  // namespace ub
}  // namespace tent
}  // namespace mooncake
