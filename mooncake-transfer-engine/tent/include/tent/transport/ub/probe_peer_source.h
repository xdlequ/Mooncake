// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// BootstrapProbePeerSource joins the declared topology with the peer
// publication registry and produces the descriptor list consumed by
// HandshakeProbePeerDirectory. It creates no resources and never invents an
// edge: every descriptor is one declared adjacency edge whose remote port has
// a current publication.

#ifndef TENT_TRANSPORT_UB_PROBE_PEER_SOURCE_H_
#define TENT_TRANSPORT_UB_PROBE_PEER_SOURCE_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <vector>

#include "tent/transport/ub/control_executor.h"
#include "tent/transport/ub/probe_bootstrap.h"
#include "tent/transport/ub/probe_peer_handshake.h"
#include "tent/transport/ub/probe_peer_registry.h"
#include "tent/transport/ub/probe_topology.h"

namespace mooncake {
namespace tent {
namespace ub {

class UbEndpoint;
class ProbeLinkManager;

// Learns the exact NIC pairs that completed a business RM handshake.
class ConnectedProbePeerSource final : public ProbePeerDescriptorSource {
   public:
    using HandshakeRpc =
        std::function<Status(const std::string&, const ProbeBootstrapRequest&,
                             ProbeBootstrapResponse&)>;

    ConnectedProbePeerSource(StandaloneProbeResourceProvider& provider,
                             const ProbeParams& params, size_t max_paths,
                             HandshakeRpc rpc);
    ~ConnectedProbePeerSource() override;

    Status start();
    void stop();
    // Set before start(). The manager outlives the source's worker thread.
    void setLinkManager(ProbeLinkManager* manager) { link_manager_ = manager; }
    void observe(const std::shared_ptr<UbEndpoint>& endpoint,
                 const SegmentDesc& segment, uint64_t peer_incarnation);
    void noteBusinessPathError(const ProbePathKey& key);
    Status snapshot(std::vector<ProbePeerDescriptor>& descriptors) override;

    // Handshake-side counters for the periodic probe link summary.
    [[nodiscard]] ProbeSupplyStats supplyStats() const;

   private:
    struct Path {
        std::weak_ptr<UbEndpoint> endpoint;
        uint64_t endpoint_generation{0};
        std::string peer;
        std::string rpc_addr;
        std::string remote_nic_name;
        std::string remote_eid;
        uint64_t peer_incarnation{0};
        uint64_t topology_epoch{0};
        uint64_t next_refresh_ns{0};
        uint64_t retry_delay_ns{0};
        // Consecutive bootstrap refreshes that did not produce a usable
        // response. The published anchor is degraded to "unknown" once this
        // reaches kAnchorDegradeFailures.
        uint32_t refresh_failures{0};
        std::optional<ProbePeerDescriptor> descriptor;
        bool retain_for_recovery{false};
        bool fault_pending{false};
    };

    void refresh();
    StandaloneProbeResourceProvider& provider_;
    const ProbeParams params_;
    const size_t max_paths_;
    const HandshakeRpc rpc_;
    ProbeLinkManager* link_manager_{nullptr};
    ThreadedControlExecutor executor_{"ub-connected-probe"};
    std::atomic<bool> running_{false};
    mutable std::mutex mutex_;
    std::map<ProbePathKey, Path> paths_;
    bool dirty_{false};
    ProbeSupplyStats stats_;
};

class BootstrapProbePeerSource final : public ProbePeerDescriptorSource {
   public:
    BootstrapProbePeerSource(const ProbeTopology* topology,
                             const ProbePeerRegistry* registry);

    Status snapshot(std::vector<ProbePeerDescriptor>& descriptors) override;

    [[nodiscard]] uint64_t skippedWithdrawn() const {
        return skipped_withdrawn_;
    }
    [[nodiscard]] uint64_t emittedEdges() const { return emitted_edges_; }

   private:
    const ProbeTopology* topology_;
    const ProbePeerRegistry* registry_;
    uint64_t skipped_withdrawn_{0};
    uint64_t emitted_edges_{0};
};

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // TENT_TRANSPORT_UB_PROBE_PEER_SOURCE_H_
