// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ub/probe_peer_source.h"

#include <algorithm>
#include <utility>

#include "tent/common/utils/string_builder.h"
#include "tent/transport/ub/endpoint.h"
#include "tent/transport/ub/identity_import.h"
#include "tent/transport/ub/probe_link_manager.h"
#include "tent/transport/ub/slice.h"

namespace mooncake::tent::ub {

namespace {

// Consecutive failed bootstrap refreshes after which the published anchor is
// degraded to "unknown". A handshake that keeps failing keeps the previous
// descriptor, and with it an anchor that may name an endpoint generation the
// business side has already left; publishing anchor 0 restores the documented
// "no anchor" fallback instead of dropping every piece of business evidence.
constexpr uint32_t kAnchorDegradeFailures = 3;

}  // namespace

ConnectedProbePeerSource::ConnectedProbePeerSource(
    StandaloneProbeResourceProvider& provider, const ProbeParams& params,
    size_t max_paths, HandshakeRpc rpc)
    : provider_(provider),
      params_(params),
      max_paths_(max_paths),
      rpc_(std::move(rpc)) {}

ConnectedProbePeerSource::~ConnectedProbePeerSource() { stop(); }

Status ConnectedProbePeerSource::start() {
    if (!executor_.start()) {
        return Status::InternalError(
            "cannot start connected UB probe discovery");
    }
    running_.store(true, std::memory_order_release);
    return executor_.submit([this] { refresh(); });
}

void ConnectedProbePeerSource::stop() {
    running_.store(false, std::memory_order_release);
    executor_.stop();
}

void ConnectedProbePeerSource::observe(
    const std::shared_ptr<UbEndpoint>& endpoint, const SegmentDesc& segment,
    uint64_t peer_incarnation) {
    if (!running_.load(std::memory_order_acquire) || !endpoint->ready()) return;
    const auto& endpoint_key = endpoint->key();
    const ProbePathKey key{endpoint_key.local_topology_id,
                           endpoint_key.remote_segment_id,
                           endpoint_key.remote_topology_id};
    const uint64_t topology_epoch = endpoint->peerTopologyEpoch();
    if (!key.valid() || peer_incarnation == 0 || topology_epoch == 0 ||
        segment.rpc_server_addr.empty()) {
        return;
    }
    UbExpectedPeerIdentity identity;
    if (!anchorPeerIdentityFromSegment(segment, key.remote_nic, identity)
             .ok()) {
        return;
    }
    const auto* nic = segment.getMemory().topology.getNicEntry(key.remote_nic);
    if (nic == nullptr) return;
    std::lock_guard<std::mutex> lock(mutex_);
    auto found = paths_.find(key);
    if (found != paths_.end() &&
        found->second.endpoint_generation == endpoint->generation()) {
        return;
    }
    if (found == paths_.end() && paths_.size() >= max_paths_) {
        std::erase_if(paths_, [&](const auto& entry) {
            if (entry.second.retain_for_recovery) return false;
            auto current = entry.second.endpoint.lock();
            if (current && current->ready()) return false;
            dirty_ = true;
            return true;
        });
        if (paths_.size() >= max_paths_) return;
    }
    Path path;
    path.endpoint = endpoint;
    path.endpoint_generation = endpoint->generation();
    path.peer = segment.name;
    path.rpc_addr = segment.rpc_server_addr;
    path.remote_nic_name = nic->name;
    path.remote_eid = identity.eid;
    path.peer_incarnation = peer_incarnation;
    path.topology_epoch = topology_epoch;
    if (found != paths_.end() &&
        found->second.peer_incarnation == peer_incarnation &&
        found->second.topology_epoch == topology_epoch &&
        found->second.remote_eid == identity.eid) {
        // Replacing a business Endpoint does not replace the probe target.
        // Preserve an outstanding fault until its probe campaign settles.
        path.descriptor = found->second.descriptor;
        if (path.descriptor) {
            path.descriptor->endpoint_generation = path.endpoint_generation;
        }
        path.retain_for_recovery = found->second.retain_for_recovery;
        path.fault_pending = found->second.fault_pending;
    }
    paths_.insert_or_assign(key, std::move(path));
    dirty_ = true;
}

void ConnectedProbePeerSource::noteBusinessPathError(
    const ProbePathKey& key) {
    if (!running_.load(std::memory_order_acquire)) return;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto found = paths_.find(key);
        if (found == paths_.end()) return;
        // The business Endpoint may retire immediately after this callback.
        // Keep its learned peer identity and probe descriptor for recovery.
        found->second.retain_for_recovery = true;
        found->second.fault_pending = true;
        found->second.next_refresh_ns = 0;
    }
    // The Worker has already reported the fault. Retry once outside the source
    // lock in case an edge was added between that report and this hint.
    if (link_manager_ && link_manager_->businessFaultEpoch(key) == 0) {
        link_manager_->onBusinessPathError(key, BusinessErrorKind::kPathFault);
    }
}

Status ConnectedProbePeerSource::snapshot(
    std::vector<ProbePeerDescriptor>& descriptors) {
    std::lock_guard<std::mutex> lock(mutex_);
    descriptors.clear();
    for (const auto& entry : paths_) {
        const auto& path = entry.second;
        auto endpoint = path.endpoint.lock();
        if (path.descriptor &&
            ((endpoint && endpoint->ready()) || path.retain_for_recovery)) {
            descriptors.push_back(*path.descriptor);
        }
    }
    return Status::OK();
}

ProbeSupplyStats ConnectedProbePeerSource::supplyStats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return stats_;
}

void ConnectedProbePeerSource::refresh() {
    if (!running_.load(std::memory_order_acquire)) return;
    const uint64_t now = steadyNowNs();
    using Peer = std::pair<std::string, std::string>;
    std::map<Peer, std::vector<std::pair<ProbePathKey, uint64_t>>> due;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = paths_.begin(); it != paths_.end();) {
            auto endpoint = it->second.endpoint.lock();
            if ((!endpoint || !endpoint->ready()) &&
                !it->second.retain_for_recovery) {
                it = paths_.erase(it);
                dirty_ = true;
                continue;
            }
            const auto& path = it->second;
            if (path.next_refresh_ns <= now) {
                due[{path.peer, path.rpc_addr}].emplace_back(
                    it->first, path.endpoint_generation);
            }
            ++it;
        }
    }
    if (!due.empty()) {
        const auto publication = provider_.publication();
        ProbeBootstrapRequest request;
        request.requester_segment = publication.segment;
        request.requester_node_incarnation = publication.node_incarnation;
        request.requester_topology_epoch = publication.topology_epoch;
        request.requester_publication_epoch = publication.publication_epoch;
        for (const auto& port : publication.ports) {
            request.declared_local_ports.push_back(port.port_id);
            request.ports.push_back(toProbeBootstrapPort(port));
        }
        for (const auto& [peer, keys] : due) {
            if (!running_.load(std::memory_order_acquire)) return;
            ProbeBootstrapResponse response;
            const bool received = !request.ports.empty() &&
                                  rpc_(peer.second, request, response).ok() &&
                                  validateProbeBootstrapResponse(response).ok();
            const uint64_t finished = steadyNowNs();
            std::lock_guard<std::mutex> lock(mutex_);
            for (const auto& [key, generation] : keys) {
                auto it = paths_.find(key);
                if (it == paths_.end() ||
                    it->second.endpoint_generation != generation) {
                    continue;
                }
                auto& path = it->second;
                if (!received) {
                    const uint64_t base =
                        params_.handshake.retry_backoff_ms * 1'000'000ULL;
                    path.retry_delay_ns =
                        std::min(std::max(base, path.retry_delay_ns * 2),
                                 params_.handshakeRefreshNs());
                    path.next_refresh_ns = finished + path.retry_delay_ns;
                    ++path.refresh_failures;
                    ++stats_.probe_handshake_refresh_failed;
                    if (path.descriptor &&
                        path.refresh_failures >= kAnchorDegradeFailures &&
                        path.descriptor->endpoint_generation != 0) {
                        // The descriptor is kept so the edge survives, but its
                        // anchor may name an endpoint generation the business
                        // side has already left. Publish "no anchor" instead of
                        // pinning business evidence to a stale incarnation.
                        path.descriptor->endpoint_generation = 0;
                        ++stats_.probe_anchor_stale;
                        dirty_ = true;
                        LOG_EVERY_N(WARNING, 100)
                            << "UB probe: peer bootstrap keeps failing for "
                               "local_nic="
                            << key.local_nic << " peer=" << key.segment_id
                            << " remote_nic=" << key.remote_nic
                            << "; published anchor degraded to unknown";
                    }
                    continue;
                }
                path.refresh_failures = 0;
                path.retry_delay_ns = 0;
                path.next_refresh_ns = finished + params_.handshakeRefreshNs();
                const auto port =
                    std::find_if(response.ports.begin(), response.ports.end(),
                                 [&](const ProbeBootstrapPort& candidate) {
                                     return candidate.topology_name ==
                                                path.remote_nic_name &&
                                            candidate.eid == path.remote_eid;
                                 });
                if (response.responder_segment != path.peer ||
                    response.node_incarnation != path.peer_incarnation ||
                    response.topology_epoch != path.topology_epoch ||
                    port == response.ports.end()) {
                    if (path.descriptor) {
                        path.descriptor.reset();
                        dirty_ = true;
                    }
                    continue;
                }
                ProbePeerDescriptor descriptor;
                descriptor.local_nic = key.local_nic;
                descriptor.peer_segment_id = key.segment_id;
                descriptor.remote_nic = key.remote_nic;
                descriptor.peer_nic_path =
                    MakeNicPath(path.peer, path.remote_nic_name);
                descriptor.topology_epoch = response.topology_epoch;
                descriptor.target_epoch = port->target_epoch;
                descriptor.area_descriptor = port->area_descriptor;
                descriptor.area_length = port->area_length;
                descriptor.area_epoch = port->area_epoch;
                descriptor.area_token = port->area_token;
                descriptor.remote_jetty = port->jetty;
                descriptor.node_gate_ok = port->node_gate_ok;
                descriptor.port_gate_ok = port->port_gate_ok;
                descriptor.profile_gate_ok = port->profile_gate_ok;
                descriptor.endpoint_generation = generation;
                if (path.retain_for_recovery && path.descriptor &&
                    (path.descriptor->topology_epoch !=
                         descriptor.topology_epoch ||
                     path.descriptor->target_epoch !=
                         descriptor.target_epoch)) {
                    // A new probe target resets the link manager's path row.
                    // Keep verification pending across that replacement.
                    path.fault_pending = true;
                }
                path.descriptor = std::move(descriptor);
                dirty_ = true;
            }
        }
    }
    bool dirty;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        dirty = std::exchange(dirty_, false);
    }
    bool graph_synced = true;
    if (dirty) {
        graph_synced = provider_.refreshPeerEdges().ok();
        if (!graph_synced) {
            std::lock_guard<std::mutex> lock(mutex_);
            dirty_ = true;
        }
    }
    if (graph_synced && link_manager_) {
        struct PendingFault {
            PathVersion version;
            uint64_t generation;
        };
        std::vector<PendingFault> pending;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            for (const auto& [key, path] : paths_) {
                if (path.fault_pending && path.descriptor) {
                    pending.push_back({PathVersion{key,
                                                   path.descriptor->topology_epoch,
                                                   path.descriptor->target_epoch},
                                       path.endpoint_generation});
                }
            }
        }
        const auto fault_recorded = [this](const PathVersion& version) {
            for (const auto& view : link_manager_->healthView()) {
                if (view.version == version && view.fault_epoch != 0) {
                    return true;
                }
            }
            return false;
        };
        for (const auto& [version, generation] : pending) {
            // A fault may precede the probe bootstrap. Reapply it only after
            // the provider has published the edge to the link manager.
            if (!fault_recorded(version)) {
                link_manager_->onBusinessPathError(version.path,
                                                   BusinessErrorKind::kPathFault);
            }
            if (!fault_recorded(version)) continue;
            std::lock_guard<std::mutex> lock(mutex_);
            auto found = paths_.find(version.path);
            if (found != paths_.end() &&
                found->second.endpoint_generation == generation &&
                found->second.descriptor &&
                found->second.descriptor->topology_epoch ==
                    version.topology_epoch &&
                found->second.descriptor->target_epoch ==
                    version.target_epoch) {
                found->second.fault_pending = false;
            }
        }
    }
    if (link_manager_) {
        // Once an orphaned business path has been verified healthy, its old
        // learned edge is no longer needed. Free the slot for future paths.
        std::vector<std::pair<ProbePathKey, PathVersion>> retired;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            for (const auto& [key, path] : paths_) {
                auto endpoint = path.endpoint.lock();
                if (path.retain_for_recovery && !path.fault_pending &&
                    (!endpoint || !endpoint->ready()) && path.descriptor) {
                    retired.emplace_back(
                        key, PathVersion{key, path.descriptor->topology_epoch,
                                         path.descriptor->target_epoch});
                }
            }
        }
        if (!retired.empty()) {
            const auto health = link_manager_->healthView();
            for (const auto& [key, version] : retired) {
                const auto recovered = std::any_of(
                    health.begin(), health.end(), [&](const auto& view) {
                        return view.version == version &&
                               view.fault_epoch != 0 &&
                               view.health == LinkHealth::kHealthy;
                    });
                if (!recovered) continue;
                std::lock_guard<std::mutex> lock(mutex_);
                auto found = paths_.find(key);
                if (found == paths_.end() || !found->second.descriptor ||
                    found->second.fault_pending ||
                    found->second.descriptor->topology_epoch !=
                        version.topology_epoch ||
                    found->second.descriptor->target_epoch !=
                        version.target_epoch) {
                    continue;
                }
                auto endpoint = found->second.endpoint.lock();
                if (endpoint && endpoint->ready()) continue;
                paths_.erase(found);
                dirty_ = true;
            }
        }
    }
    if (running_.load(std::memory_order_acquire)) {
        constexpr uint64_t kScanIntervalNs = 250'000'000;
        (void)executor_.scheduleAfter(kScanIntervalNs, [this] { refresh(); });
    }
}

BootstrapProbePeerSource::BootstrapProbePeerSource(
    const ProbeTopology* topology, const ProbePeerRegistry* registry)
    : topology_(topology), registry_(registry) {}

Status BootstrapProbePeerSource::snapshot(
    std::vector<ProbePeerDescriptor>& descriptors) {
    descriptors.clear();
    if (topology_ == nullptr || registry_ == nullptr) {
        return Status::InvalidArgument(
            "probe peer source has no topology or registry");
    }
    for (const auto& [peer, decl] : topology_->peerDecls()) {
        auto publication = registry_->find(peer);
        if (!publication || !publication->published) continue;
        const auto* edges = topology_->adjacencyFor(peer);
        if (edges == nullptr) continue;
        for (const auto& [local_id, remote_ids] : *edges) {
            const auto local_nic = topology_->localNic(local_id);
            if (!local_nic.has_value()) continue;
            for (const auto& remote_id : remote_ids) {
                const auto* declared_port =
                    topology_->peerPort(peer, remote_id);
                if (declared_port == nullptr) continue;
                auto port = std::find_if(
                    publication->ports.begin(), publication->ports.end(),
                    [&](const ProbePeerPortBinding& candidate) {
                        return candidate.id == remote_id;
                    });
                if (port == publication->ports.end() || port->withdrawn) {
                    ++skipped_withdrawn_;
                    continue;
                }
                if (port->remote_nic < 0 || port->target_epoch == 0 ||
                    !port->area_length || port->area_epoch == 0 ||
                    port->area_descriptor.hex.empty()) {
                    continue;
                }
                ProbePeerDescriptor descriptor;
                descriptor.local_nic = *local_nic;
                descriptor.peer_segment_id = publication->peer_id;
                descriptor.remote_nic = port->remote_nic;
                descriptor.peer_nic_path = port->peer_nic_path;
                descriptor.topology_epoch = publication->topology_epoch;
                descriptor.target_epoch = port->target_epoch;
                descriptor.area_descriptor = port->area_descriptor;
                descriptor.area_length = port->area_length;
                descriptor.area_epoch = port->area_epoch;
                descriptor.area_token = port->area_token;
                descriptor.remote_jetty = port->jetty;
                descriptor.node_gate_ok = port->node_gate_ok;
                descriptor.port_gate_ok = port->port_gate_ok;
                descriptor.profile_gate_ok = port->profile_gate_ok;
                // The probe graph is decoupled from business endpoint
                // generations; the identity mapping is the ProbePathKey.
                descriptor.endpoint_generation = 0;
                descriptors.push_back(std::move(descriptor));
                ++emitted_edges_;
            }
        }
    }
    return Status::OK();
}

}  // namespace mooncake::tent::ub
