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

#include "tent/transport/ub/probe_provider_standalone.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <set>
#include <unordered_set>
#include <utility>

#include <glog/logging.h>
#include <unistd.h>

#include "tent/transport/ub/device_selection.h"

namespace mooncake {
namespace tent {
namespace ub {
namespace {

size_t probePageSize() {
    const long page = ::sysconf(_SC_PAGESIZE);
    return page > 0 ? static_cast<size_t>(page) : 4096;
}

uint64_t steadyNowNs() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

// Token the peer must use when importing our probe area. P2 publishes it to
// peers through the handshake; the value is a placeholder until the bootstrap
// contract freezes the probe-area token.
constexpr uint32_t kProbeAreaToken = 0xACFE;

// Default fence budget for a probe Jetty that is retired without a caller
// timeout (rollback / shutdown paths). The provider requires the retirement
// state machine (READY -> ERROR -> flush fence -> RESET) even when the probe
// Jetty never posted a WR.
constexpr uint32_t kProbeRetireTimeoutMs = 1000;

Status buildProbeJettyOptions(const DeviceInfo& device, uint32_t depth,
                             JettyOptions& options) {
    // Prefer priority zero for probes, but select a CTP-capable priority from
    // this port's trusted local device profile just like the business JFS.
    LocalSendProfile profile;
    CHECK_STATUS(buildLocalSendProfile(device, 0, profile));
    options.depth = depth;
    options.priority = profile.priority;
    options.bind_tp_type_mask = profile.bind_tp_type_mask;
    options.max_sge = 1;
    options.transport_mode = JettyTransportMode::kRm;
    options.trans_mode = profile.trans_mode;
    return Status::OK();
}

// One retirement step: fence (ERROR + flush-done marker + software SQ drain)
// and only then RESET. A caller that gets a non-OK status must keep the native
// handle - the provider has not proven the fence, so neither RESET nor delete
// may follow.
Status retireProbeJetty(const std::shared_ptr<UrmaAdapter>& adapter,
                        const JettyPtr& jetty, uint32_t timeout_ms) {
    if (!adapter || !jetty) return Status::OK();
    if (!jetty->valid()) return Status::OK();
    const Status fenced = adapter->quiesceJettyAndDefer(jetty, timeout_ms);
    if (!fenced.ok()) return fenced;
    return adapter->resetJetty(jetty);
}

}  // namespace

StandaloneProbeResourceProvider::StandaloneProbeResourceProvider(
    std::shared_ptr<UrmaAdapter> adapter, ProbeParams params,
    TopologyIdResolver topology_resolver)
    : adapter_(std::move(adapter)),
      params_(std::move(params)),
      directory_(nullptr),
      topology_resolver_(std::move(topology_resolver)),
      owns_contexts_(true),
      auto_discover_(true),
      declared_mode_(!params_.local_ports.empty()) {
    maintenance_ = std::thread([this] { maintenanceLoop(); });
}

StandaloneProbeResourceProvider::StandaloneProbeResourceProvider(
    std::shared_ptr<UrmaAdapter> adapter, ProbeParams params,
    std::vector<ProbeLocalPortConfig> ports, ProbePeerDirectory* directory)
    : adapter_(std::move(adapter)),
      params_(std::move(params)),
      directory_(directory) {
    ports_.reserve(ports.size());
    for (auto& config : ports) {
        PortState state;
        state.config = std::move(config);
        state.source_generation = state.config.generation;
        ports_.push_back(std::move(state));
    }
    maintenance_ = std::thread([this] { maintenanceLoop(); });
}

StandaloneProbeResourceProvider::~StandaloneProbeResourceProvider() {
    if (!shutdown().ok()) {
        // Keep pages, registrations, Jetties and their parent handles together
        // if the caller drops the provider after an incomplete shutdown.
        struct Retained {
            std::shared_ptr<UrmaAdapter> adapter;
            std::vector<PortState> ports;
            std::vector<ProbeHandoff> handoffs;
            std::vector<RetiredPage> pages;
            std::vector<RetiredArea> areas;
        };
        (void)new Retained{adapter_, std::move(ports_), std::move(quarantine_),
                           std::move(retired_pages_),
                           std::move(retired_areas_)};
    }
}

Status StandaloneProbeResourceProvider::discover() {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    return discoverLocked();
}

Status StandaloneProbeResourceProvider::bindPorts(
    const std::vector<ProbePortSpec>& specs) {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    if (shut_down_ || !accepting_) {
        return Status::InvalidArgument(
            "standalone probe provider is shut down");
    }
    if (initialized_ || resources_ready_) {
        return Status::InvalidArgument(
            "probe ports must be bound before local resources are created");
    }
    if (ports_bound_ || !ports_.empty()) {
        return Status::InvalidArgument("probe ports are already bound");
    }
    if (specs.empty()) {
        return Status::InvalidArgument("no declared probe port was supplied");
    }
    std::unordered_set<std::string> port_ids;
    std::unordered_set<Topology::NicID> local_nics;
    for (const auto& spec : specs) {
        if (spec.port_id.empty()) {
            return Status::InvalidArgument("declared probe port has no id");
        }
        if (spec.local_nic < 0 || spec.device.topology_name.empty()) {
            return Status::InvalidArgument("declared probe port '" +
                                           spec.port_id +
                                           "' has no resolved device identity");
        }
        if (!port_ids.insert(spec.port_id).second) {
            return Status::InvalidArgument("declared probe port '" +
                                           spec.port_id + "' is duplicated");
        }
        if (!local_nics.insert(spec.local_nic).second) {
            return Status::InvalidArgument(
                "two declared probe ports bind the same local NIC " +
                std::to_string(spec.local_nic));
        }
        PortState port;
        port.config.local_nic = spec.local_nic;
        port.config.generation = spec.generation == 0 ? 1 : spec.generation;
        port.port_id = spec.port_id;
        port.eid = spec.eid;
        port.topology_name = spec.topology_name;
        port.native_device_name = spec.native_device_name;
        port.pending_device = spec.device;
        port.has_pending_device = true;
        port.source_generation = port.config.generation;
        ports_.push_back(std::move(port));
    }
    declared_mode_ = true;
    ports_bound_ = true;
    owns_contexts_ = true;
    LOG(INFO) << "UB probe: bound " << ports_.size()
              << " declared probe port(s)";
    return Status::OK();
}

Status StandaloneProbeResourceProvider::ensureBoundContextsLocked() {
    for (auto& port : ports_) {
        if (port.config.context && port.config.context->valid()) continue;
        if (!port.has_pending_device) continue;
        ContextPtr context;
        auto status = adapter_->openContext(port.pending_device, context);
        if (!status.ok() || !context || !context->valid()) {
            return Status::DeviceNotFound(
                "declared probe port '" + port.port_id +
                "' cannot open a probe context: " + status.ToString());
        }
        port.config.context = std::move(context);
        LOG(INFO) << "UB probe: opened declared probe context for port "
                  << port.port_id << " device "
                  << port.pending_device.native_device_name;
    }
    return Status::OK();
}

void StandaloneProbeResourceProvider::setPublicationChangedCallback(
    std::function<void(uint64_t)> callback) {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    publication_changed_ = std::move(callback);
}

void StandaloneProbeResourceProvider::setNodeIdentity(std::string segment,
                                                      uint64_t node_incarnation,
                                                      uint64_t topology_epoch) {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    publication_segment_ = std::move(segment);
    if (node_incarnation != 0) {
        publication_node_incarnation_ = node_incarnation;
    }
    if (topology_epoch != 0) publication_topology_epoch_ = topology_epoch;
}

ProbeLocalPublication StandaloneProbeResourceProvider::publicationLocked()
    const {
    ProbeLocalPublication result;
    result.segment = publication_segment_;
    result.node_incarnation = publication_node_incarnation_;
    result.topology_epoch = publication_topology_epoch_;
    result.publication_epoch = publication_epoch_;
    for (const auto& port : ports_) {
        if (port.lifecycle != PortLifecycle::kActive || !port.probe_jetty ||
            !port.area_segment) {
            continue;
        }
        ProbeLocalPortPublication published;
        published.port_id = port.port_id;
        published.topology_name = port.topology_name;
        published.eid = port.eid;
        if (published.eid.empty() && port.config.context) {
            published.eid = port.config.context->deviceInfo().eid;
        }
        published.target_epoch = port.config.generation;
        published.jetty.eid = published.eid;
        published.jetty.uasid = port.probe_jetty->uasid();
        published.jetty.id = port.probe_jetty->id();
        published.jetty.token = kProbeAreaToken;
        published.area_descriptor = port.area_segment->descriptor();
        published.area_length = port.area_size;
        published.area_epoch = port.area_epoch;
        published.area_token = kProbeAreaToken;
        published.node_gate_ok = !shut_down_ && accepting_;
        published.port_gate_ok = !port.lane_drained;
        const auto& device = port.config.context->deviceInfo();
        const uint16_t modes = device.capabilities.transport_modes;
        published.profile_gate_ok =
            device.kind == DeviceKind::PHYSICAL &&
            (modes == 0 || (modes & kUrmaTransportModeRm) != 0);
        result.ports.push_back(std::move(published));
    }
    return result;
}

std::vector<StandaloneProbeResourceProvider::PortView>
StandaloneProbeResourceProvider::portViewsLocked() const {
    std::vector<PortView> views;
    views.reserve(ports_.size());
    for (const auto& port : ports_) {
        if (port.lifecycle != PortLifecycle::kActive || !port.probe_jetty)
            continue;
        views.push_back(PortView{
            port.config.local_nic, port.config.generation,
            port.probe_jetty->id(),
            reinterpret_cast<uint64_t>(port.source_memory), 1,
            port.source_generation, port.owns_jfc, port.probe_jetty->uasid(),
            port.config.context ? port.config.context->deviceInfo().eid
                                : std::string(),
            port.topology_name, port.native_device_name});
    }
    return views;
}
void StandaloneProbeResourceProvider::publishSnapshotLocked() const noexcept {
    try {
        auto publication = publicationLocked();
        auto views = portViewsLocked();
        std::lock_guard<std::mutex> lock(snapshot_mutex_);
        cached_publication_ = std::move(publication);
        cached_port_views_ = std::move(views);
    } catch (...) {
        // Allocation failure must not leave a stale healthy publication.
        std::lock_guard<std::mutex> lock(snapshot_mutex_);
        cached_publication_ = {};
        cached_port_views_.clear();
    }
}

ProbeLocalPublication StandaloneProbeResourceProvider::publication() const {
    std::lock_guard<std::mutex> lock(snapshot_mutex_);
    return cached_publication_;
}

uint64_t StandaloneProbeResourceProvider::publicationEpoch() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return publication_epoch_;
}

void StandaloneProbeResourceProvider::bumpPublicationEpochLocked() {
    ++publication_epoch_;
    publication_bump_ns_ = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
    LOG(INFO) << "UB probe publication bumped to epoch " << publication_epoch_;
}

uint64_t StandaloneProbeResourceProvider::publicationBumpNs() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return publication_bump_ns_;
}

namespace {

std::string shortEidName(const DeviceInfo& device) {
    return device.native_device_name + ":eid" +
           std::to_string(device.eid_index);
}

bool matchesProbeFilter(const DeviceInfo& device,
                        const std::vector<std::string>& filter) {
    if (filter.empty()) return true;
    const std::string short_name = shortEidName(device);
    return std::find(filter.begin(), filter.end(), device.native_device_name) !=
               filter.end() ||
           std::find(filter.begin(), filter.end(), device.topology_name) !=
               filter.end() ||
           std::find(filter.begin(), filter.end(), short_name) != filter.end();
}

}  // namespace

Status StandaloneProbeResourceProvider::discoverLocked() {
    if (shut_down_ || !accepting_) {
        return Status::InvalidArgument(
            "standalone probe provider is shut down");
    }
    if (!ports_.empty()) return Status::OK();
    if (declared_mode_) {
        return Status::InvalidArgument(
            "declared probe topology requires bindPorts() before discovery");
    }
    if (!params_.valid()) {
        return Status::InvalidArgument("invalid probe parameters");
    }
    if (!adapter_) {
        return Status::InvalidArgument("probe provider has no URMA adapter");
    }
    auto status = validatePageSizeLocked();
    if (!status.ok()) return status;

    std::vector<DeviceInfo> devices;
    status = adapter_->discoverDevices(devices);
    if (!status.ok()) return status;
    if (devices.empty()) {
        return Status::DeviceNotFound("no URMA device is available for probe");
    }
    std::vector<DeviceInfo> physical;
    size_t bonding_skipped = 0;
    for (auto& device : devices) {
        if (!device.active) continue;
        // Bonding devices are always excluded: probe uses a physical port
        // directly and never shares the bond provider's device. On a bond
        // device probe could only observe the aggregate, never a member link,
        // and the probe resources it creates on the bond provider would gate
        // off a business path that works.
        if (isBondingDevice(device)) {
            ++bonding_skipped;
            continue;
        }
        if (!matchesProbeFilter(device, params_.device_filter)) continue;
        // Empty filter or a native-only entry selects every active EID of the
        // matching device(s). A native:eidN / topology entry selects exactly
        // that EID (and can coexist with other EIDs of the same device).
        physical.push_back(std::move(device));
    }
    if (physical.empty()) {
        if (bonding_skipped > 0) {
            return Status::DeviceNotFound(
                "probe requires a non-bonding physical port, but only "
                "bonding device(s) are available; disable "
                "transports/ub/probe/enabled or expose a physical port" LOC_MARK);
        }
        return Status::DeviceNotFound(
            "no non-bonding physical device matches probe/device_filter");
    }

    size_t matched = 0;
    size_t available = 0;
    ports_.reserve(physical.size());
    for (size_t index = 0; index < physical.size(); ++index) {
        PortState port;
        // Production resolves the business Topology NIC id so business
        // evidence (UbPostPath.local_topology_id) and probe paths share the
        // same key. Selftest/unit tests fall back to the discovery order.
        port.config.local_nic = static_cast<Topology::NicID>(index);
        if (topology_resolver_) {
            const auto resolved =
                topology_resolver_(physical[index].topology_name);
            if (resolved >= 0) {
                port.config.local_nic = resolved;
            } else {
                LOG(WARNING)
                    << "UB probe: device " << physical[index].native_device_name
                    << " topology=" << physical[index].topology_name
                    << " is not in the business topology; using "
                       "discovery index "
                    << index;
            }
        }
        port.config.generation = 1;
        port.source_generation = 1;
        port.topology_name = physical[index].topology_name;
        port.native_device_name = physical[index].native_device_name;
        ++matched;
        ContextPtr context;
        status = adapter_->openContext(physical[index], context);
        if (!status.ok() || !context || !context->valid()) {
            // Nothing was created for this port, so "destroyed" is vacuously
            // proven; kActive would make shutdown() try to release resources
            // that never existed.
            port.lifecycle = PortLifecycle::kDestroyed;
            LOG(WARNING) << "UB probe: cannot open probe context for "
                         << physical[index].native_device_name
                         << " status=" << status.ToString();
        } else {
            port.config.context = std::move(context);
            ++available;
            LOG(INFO) << "UB probe device "
                      << physical[index].native_device_name
                      << " topology=" << physical[index].topology_name
                      << " transport_modes="
                      << physical[index].capabilities.transport_modes;
        }
        ports_.push_back(std::move(port));
    }
    if (matched == 0) {
        ports_.clear();
        return Status::DeviceNotFound(
            "no non-bonding probe device matches probe/device_filter");
    }
    if (available == 0) {
        for (auto& port : ports_) {
            if (port.config.context) {
                (void)adapter_->closeContext(port.config.context);
            }
        }
        ports_.clear();
        return Status::DeviceNotFound(
            "cannot open any probe context on the selected devices");
    }
    LOG(INFO) << "UB probe: discovered " << available << " probe port(s) of "
              << matched << " selected device(s)";
    return Status::OK();
}

std::map<Topology::NicID, ContextPtr>
StandaloneProbeResourceProvider::contexts() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::map<Topology::NicID, ContextPtr> result;
    for (const auto& port : ports_) {
        if (port.lifecycle != PortLifecycle::kActive || !port.config.context)
            continue;
        result.emplace(port.config.local_nic, port.config.context);
    }
    return result;
}

void StandaloneProbeResourceProvider::setRemoteDirectory(
    ProbePeerDirectory* directory) {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    directory_ = directory;
}

Status StandaloneProbeResourceProvider::validatePageSizeLocked() const {
    if (params_.source_page_size == 0) return Status::OK();
    const size_t system_page = probePageSize();
    if (params_.source_page_size < system_page ||
        params_.source_page_size % system_page != 0) {
        return Status::InvalidArgument(
            "transports/ub/probe/source_page_size must be a page-aligned "
            "multiple of the system page size");
    }
    return Status::OK();
}

size_t StandaloneProbeResourceProvider::pageSize() const {
    return params_.source_page_size == 0
               ? probePageSize()
               : static_cast<size_t>(params_.source_page_size);
}

uint32_t StandaloneProbeResourceProvider::probeDepth(
    const PortState& port) const {
    // UMDK's own RM health probe uses a 1024-deep JFC/Jetty. Smaller depths
    // were rejected by some providers with URMA_EINVAL; clamp to the device
    // capability when it is known.
    uint32_t depth = std::max<uint32_t>(params_.jfc_depth, 1024);
    if (port.config.context) {
        const auto& caps = port.config.context->deviceInfo().capabilities;
        if (caps.max_jfc_depth != 0) {
            depth = std::min(depth, caps.max_jfc_depth);
        }
        if (caps.max_jetty_depth != 0) {
            depth = std::min(depth, caps.max_jetty_depth);
        }
    }
    return std::max<uint32_t>(depth, 8);
}

Status StandaloneProbeResourceProvider::createPortLocked(PortState& port) {
    if (!params_.valid()) {
        return Status::InvalidArgument("invalid probe parameters");
    }
    if (!adapter_) {
        return Status::InvalidArgument("probe provider has no URMA adapter");
    }
    if (!port.config.context || !port.config.context->valid()) {
        return Status::InvalidArgument("probe port has no active context");
    }
    if (port.config.local_nic < 0) {
        return Status::InvalidArgument("probe port has an invalid local NIC");
    }
    if (port.config.generation == 0) {
        return Status::InvalidArgument(
            "probe port generation must be non-zero");
    }

    JettyOptions jetty_options;
    CHECK_STATUS(buildProbeJettyOptions(port.config.context->deviceInfo(),
                                       probeDepth(port), jetty_options));

    // Adopt each allocation immediately. createLocalResourcesLocked rolls
    // back through destroyPortLocked, preserving every failed phase for retry.
    JfcPtr& jfc = port.probe_jfc;
    bool& owns_jfc = port.owns_jfc;
    if (params_.jfc_mode == ProbeJfcMode::kDedicated) {
        owns_jfc = true;
        JfcOptions options;
        options.depth = probeDepth(port);
        // The probe JFC only carries completions; mirror UMDK's health-probe
        // JFR (depth 1, no receive token).
        options.receiver_depth = 1;
        options.token = 0;
        options.enable_completion_events = false;
        options.transport_mode = JettyTransportMode::kRm;
        auto status = adapter_->createJfc(port.config.context, options, jfc);
        if (!status.ok()) return status;
        if (!jfc) {
            return Status::InternalError("URMA adapter returned no probe JFC");
        }
        owns_jfc = true;
    } else {
        jfc = port.config.shared_jfc;
        if (!jfc || !jfc->valid()) {
            return Status::InvalidArgument(
                "shared probe mode requires an active business JFC");
        }
    }

    JettyPtr& jetty = port.probe_jetty;
    auto status =
        adapter_->createJetty(port.config.context, jfc, jetty_options, jetty);
    if (!status.ok() || !jetty) {
        return status.ok() ? Status::InternalError(
                                 "URMA adapter returned no probe Jetty")
                           : status;
    }

    const size_t page = pageSize();
    void*& memory = port.source_memory;
    port.source_size = page;
    if (::posix_memalign(&memory, page, page) != 0 || memory == nullptr) {
        return Status::InternalError("Cannot allocate the probe source page");
    }
    // Content is irrelevant: the peer never reads it and the payload is a
    // single constant byte. It must still cover a whole page because that is
    // the registration granularity (payload=1 != registration length 1).
    std::memset(memory, 0x5A, page);

    SegmentOptions segment_options;
    segment_options.access = SEGMENT_ACCESS_LOCAL_ONLY;
    // The source page is never imported by the peer, so it must not carry the
    // SegmentOptions default token; the lane-rebuild path already registers it
    // with token 0 and both paths have to agree.
    segment_options.token = 0;
    LocalSegmentPtr& segment = port.source_segment;
    LOG(INFO) << "UB probe: register source page va=0x" << std::hex
              << reinterpret_cast<uint64_t>(memory) << " len=0x" << page
              << std::dec << " access=" << segment_options.access;
    status = adapter_->registerLocalSegment(port.config.context,
                                            reinterpret_cast<uint64_t>(memory),
                                            page, segment_options, segment);
    if (!status.ok() || !segment) {
        return status.ok()
                   ? Status::InternalError(
                         "URMA adapter returned no probe source segment")
                   : status;
    }

    // Local probe area page: the peer writes its 1-byte probes here. It needs
    // remote-write permission and its own token; the local side never reads it.
    void*& area_memory = port.area_memory;
    port.area_size = page;
    if (::posix_memalign(&area_memory, page, page) != 0 ||
        area_memory == nullptr) {
        return Status::InternalError(
            "Cannot allocate the local probe area page");
    }
    std::memset(area_memory, 0, page);
    SegmentOptions area_options;
    // Some providers reject a write-only segment. The peer only writes this
    // page, but granting read as well keeps the registration portable.
    area_options.access = SEGMENT_ACCESS_READ | SEGMENT_ACCESS_WRITE;
    area_options.token = kProbeAreaToken;
    LocalSegmentPtr& area_segment = port.area_segment;
    LOG(INFO) << "UB probe: register local area page va=0x" << std::hex
              << reinterpret_cast<uint64_t>(area_memory) << " len=0x" << page
              << std::dec << " access=" << area_options.access
              << " token=" << area_options.token;
    status = adapter_->registerLocalSegment(
        port.config.context, reinterpret_cast<uint64_t>(area_memory), page,
        area_options, area_segment);
    if (!status.ok() || !area_segment) {
        return status.ok() ? Status::InternalError(
                                 "URMA adapter returned no probe area segment")
                           : status;
    }

    port.source_generation = port.config.generation;
    port.area_epoch = port.config.generation;
    return Status::OK();
}

Status StandaloneProbeResourceProvider::destroyPortLocked(PortState& port) {
    if (port.lifecycle == PortLifecycle::kDestroyed) return Status::OK();
    port.lifecycle = PortLifecycle::kClosing;

    // A missing handle is its own proof: no native object exists that could
    // still reach the pages, so the corresponding stage is vacuous.
    if (!port.probe_jetty) port.jetty_destroyed = true;
    if (!port.source_segment) port.source_seg_unregistered = true;
    if (!port.area_segment) port.area_seg_unregistered = true;
    if (!port.owns_jfc || !port.probe_jfc) port.jfc_destroyed = true;

    const bool has_resources = port.probe_jetty || port.probe_jfc ||
                               port.source_segment || port.area_segment ||
                               port.source_memory != nullptr ||
                               port.area_memory != nullptr;
    if (!adapter_) {
        if (!has_resources) {
            port.lifecycle = PortLifecycle::kDestroyed;
            return Status::OK();
        }
        return orphanLocked(port, "adapter",
                            Status::InternalError(
                                "no URMA adapter to release probe resources"));
    }

    // Stage 1: fence the Jetty. If it cannot be proven gone, delete is not
    // attempted and the pages are not touched (INV-1).
    if (!port.jetty_destroyed) {
        // deleteJetty requires the retirement state machine. Probe has no
        // in-flight WRs at this point (the transport drains the PLM before
        // provider shutdown), but the provider still rejects READY -> RESET:
        // the ERROR + flush fence runs first.
        const Status reset = retireProbeJetty(
            adapter_, port.probe_jetty, kProbeRetireTimeoutMs);
        if (!reset.ok()) return orphanLocked(port, "resetJetty", reset);
        const Status del = adapter_->deleteJetty(port.probe_jetty);
        if (!del.ok()) return orphanLocked(port, "deleteJetty", del);
        port.jetty_destroyed = true;
        port.probe_jetty.reset();
    }

    // Stage 1b: replaced generations retained by a rebuild whose provider
    // reset/delete failed. They are no longer published and no page they could
    // reach is still registered, so a failure here must not orphan the port;
    // the handle simply stays for the next shutdown() retry (INV-1).
    // deleteJetty() takes a mutable reference, so erase-remove is not used.
    retryRetainedLocked();
    if (!port.retained_jetties.empty()) {
        return orphanLocked(port, "retainedJettys",
                            Status::TooManyRequests(
                                "replaced probe Jetties still await deletion"));
    }

    // Stage 2: JFC and local segments. These are independent of the Jetty's
    // DMA reachability, so each can be retried on its own.
    if (!port.jfc_destroyed) {
        const Status status = adapter_->deleteJfc(port.probe_jfc);
        if (!status.ok()) return orphanLocked(port, "deleteJfc", status);
        port.jfc_destroyed = true;
        port.probe_jfc.reset();
    }
    if (!port.source_seg_unregistered) {
        const Status status =
            adapter_->unregisterLocalSegment(port.source_segment);
        if (!status.ok()) {
            return orphanLocked(port, "unregisterSource", status);
        }
        port.source_seg_unregistered = true;
        port.source_segment.reset();
    }
    if (!port.area_seg_unregistered) {
        const Status status =
            adapter_->unregisterLocalSegment(port.area_segment);
        if (!status.ok()) {
            return orphanLocked(port, "unregisterArea", status);
        }
        port.area_seg_unregistered = true;
        port.area_segment.reset();
    }

    // Stage 3 (INV-CLOSE-1): free a page only when this attempt holds both
    // proofs for it. Anything unproven keeps its memory and orphan the port.
    if (port.source_memory != nullptr) {
        if (!(port.jetty_destroyed && port.source_seg_unregistered)) {
            return orphanLocked(
                port, "source_page",
                Status::InternalError(
                    "probe source page free attempted without proof"));
        }
        std::free(port.source_memory);
        port.source_memory = nullptr;
    }
    if (port.area_memory != nullptr) {
        if (!(port.jetty_destroyed && port.area_seg_unregistered)) {
            return orphanLocked(
                port, "area_page",
                Status::InternalError(
                    "probe area page free attempted without proof"));
        }
        std::free(port.area_memory);
        port.area_memory = nullptr;
    }

    port.probe_jfc.reset();
    port.owns_jfc = false;
    port.source_size = 0;
    port.source_generation = 0;
    port.area_size = 0;
    port.area_epoch = 0;
    port.lifecycle = PortLifecycle::kDestroyed;
    return Status::OK();
}

Status StandaloneProbeResourceProvider::orphanLocked(PortState& port,
                                                     const char* stage,
                                                     const Status& cause) {
    port.lifecycle = PortLifecycle::kOrphaned;
    if (port.orphan_since_ns == 0) port.orphan_since_ns = steadyNowNs();
    LOG_EVERY_N(WARNING, 10)
        << "UB probe port " << port.config.local_nic << " orphaned at stage "
        << stage << ": " << cause.ToString()
        << "; keeping Jetty/JFC/segments/pages for a shutdown() retry";
    return cause;
}

void StandaloneProbeResourceProvider::reArmPortLocked(PortState& port) {
    // A port whose resources are proven released may be created again by a
    // later snapshot(). Only a port that actually has a usable Context is
    // re-armed: a discovery-time context-open failure stays destroyed.
    if (!port.config.context || !port.config.context->valid()) return;
    port.lifecycle = PortLifecycle::kActive;
    port.jetty_destroyed = false;
    port.jfc_destroyed = false;
    port.source_seg_unregistered = false;
    port.area_seg_unregistered = false;
    port.lane_drained = false;
    port.orphan_since_ns = 0;
}

void StandaloneProbeResourceProvider::rollbackPortsLocked() {
    // A rollback always leaves the provider without a usable local resource
    // set, even if a port survives as kOrphaned. Without this the next
    // snapshot() would skip creation entirely (resources_ready_ still true)
    // and publish an empty graph.
    resources_ready_ = false;
    for (auto& port : ports_) {
        if (port.lifecycle == PortLifecycle::kDestroyed) continue;
        const Status status = destroyPortLocked(port);
        if (!status.ok()) {
            // Orphaned: kept in ports_ so a later retry can finish.
            continue;
        }
        reArmPortLocked(port);
    }
}

bool StandaloneProbeResourceProvider::portDestroyedLocked(
    Topology::NicID local_nic) const {
    for (const auto& port : ports_) {
        if (port.config.local_nic != local_nic) continue;
        return port.lifecycle == PortLifecycle::kDestroyed;
    }
    // No owning port is left, so no native handle can still reach the entry.
    return true;
}

void StandaloneProbeResourceProvider::releaseProvenQuarantineLocked() {
    if (quarantine_.empty()) return;
    std::vector<ProbeHandoff> retained;
    retained.reserve(quarantine_.size());
    for (auto& handoff : quarantine_) {
        if (portDestroyedLocked(handoff.lane.local_nic)) continue;
        retained.push_back(std::move(handoff));
    }
    const size_t released = quarantine_.size() - retained.size();
    if (released != 0) {
        LOG(INFO) << "UB standalone probe provider: released " << released
                  << " quarantined probe handoff(s) whose port is proven "
                     "destroyed";
    }
    if (!retained.empty()) {
        LOG(WARNING) << "UB standalone probe provider: retaining "
                     << retained.size()
                     << " quarantined probe handoff(s) whose port is not "
                        "proven destroyed";
    }
    quarantine_ = std::move(retained);
}

ProbePortSupply StandaloneProbeResourceProvider::makePortSupplyLocked(
    const PortState& port) const {
    ProbePortSupply supply;
    supply.local_nic = port.config.local_nic;
    supply.context = port.config.context;
    supply.probe_jetty = port.lane_drained ? nullptr : port.probe_jetty;
    supply.jetty_generation = port.config.generation;
    supply.previous_generation = port.previous_generation;
    supply.previous_drained = port.previous_drained;
    supply.probe_jfc = port.owns_jfc ? port.probe_jfc : nullptr;
    supply.source_segment = port.source_segment;
    supply.source_address = reinterpret_cast<uint64_t>(port.source_memory);
    supply.source_length = 1;
    supply.source_generation = port.source_generation;
    supply.control_credit = 1;
    supply.peer_budget = params_.peer_budget;
    return supply;
}

Status StandaloneProbeResourceProvider::buildGraphLocked(ProbeGraph& graph) {
    std::vector<ProbeEdgeSupply> edges;
    if (directory_ == nullptr) {
        return Status::InvalidArgument("probe provider has no peer directory");
    }
    auto status = directory_->snapshotEdges(edges);
    if (!status.ok()) return status;

    std::set<PathVersion> versions;
    std::set<Topology::NicID> available_ports;
    std::set<Topology::NicID> known_ports;
    for (const auto& port : ports_) {
        known_ports.insert(port.config.local_nic);
        if (port.lifecycle == PortLifecycle::kActive)
            available_ports.insert(port.config.local_nic);
    }

    std::vector<ProbeEdgeSupply> kept_edges;
    kept_edges.reserve(edges.size());
    size_t skipped_edges = 0;
    for (auto& edge : edges) {
        if (!edge.version.valid()) {
            return Status::InvalidArgument(
                "probe directory returned an invalid path version");
        }
        if (!edge.peer.valid()) {
            return Status::InvalidArgument(
                "probe directory returned an invalid peer");
        }
        if (!edge.area_segment || edge.area_length == 0 ||
            edge.area_epoch == 0) {
            return Status::InvalidArgument(
                "probe directory returned an invalid probe area");
        }
        if (available_ports.find(edge.version.path.local_nic) ==
            available_ports.end()) {
            if (known_ports.find(edge.version.path.local_nic) !=
                known_ports.end()) {
                // The local port exists but was filtered out or failed to
                // open; its remote descriptors are simply not used.
                ++skipped_edges;
                continue;
            }
            return Status::InvalidArgument(
                "probe directory edge references an unknown local port");
        }
        if (!versions.insert(edge.version).second) {
            return Status::InvalidArgument(
                "probe directory returned a duplicate path version");
        }
        kept_edges.push_back(std::move(edge));
    }
    if (skipped_edges != 0) {
        LOG(INFO) << "UB probe: ignoring " << skipped_edges
                  << " edge(s) on unavailable local port(s)";
    }

    ProbeGraph built;
    built.graph_epoch = next_graph_epoch_;
    built.ports.reserve(available_ports.size());
    for (const auto& port : ports_) {
        if (port.lifecycle == PortLifecycle::kActive)
            built.ports.push_back(makePortSupplyLocked(port));
    }
    built.edges = std::move(kept_edges);
    graph = std::move(built);
    return Status::OK();
}

Status StandaloneProbeResourceProvider::prepareLocal() {
    if (auto_discover_) {
        auto status = discover();
        if (!status.ok()) return status;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    if (shut_down_ || !accepting_) {
        return Status::InvalidArgument(
            "standalone probe provider is shut down");
    }
    if (initialized_ || resources_ready_) return Status::OK();
    if (!params_.enabled) {
        return Status::InvalidArgument("probe is disabled by configuration");
    }
    return createLocalResourcesLocked();
}

Status StandaloneProbeResourceProvider::createLocalResourcesLocked() {
    CHECK_STATUS(ensureBoundContextsLocked());
    auto page_status = validatePageSizeLocked();
    if (!page_status.ok()) return page_status;

    // D3: a port orphaned by an earlier failed teardown (a rollback or
    // snapshot whose destroy could not be proven) must get another chance
    // here instead of silently leaving the probe graph forever. Retry the
    // destroy; on success its resources are proven gone, so re-arm it.
    for (auto& port : ports_) {
        if (port.lifecycle != PortLifecycle::kOrphaned) continue;
        if (!destroyPortLocked(port).ok()) continue;
        reArmPortLocked(port);
        ++recovered_orphaned_ports_;
        LOG(INFO) << "UB probe port " << port.config.local_nic
                  << " recovered from orphaned state on resource creation";
    }

    std::set<Topology::NicID> local_nics;
    size_t available = 0;
    for (const auto& port : ports_) {
        if (port.lifecycle != PortLifecycle::kActive) continue;
        if (port.config.local_nic < 0 ||
            !local_nics.insert(port.config.local_nic).second ||
            port.config.generation == 0 || !port.config.context ||
            !port.config.context->valid()) {
            return Status::InvalidArgument(
                "invalid or duplicate local probe port");
        }
        ++available;
    }
    if (available == 0) {
        return Status::InvalidArgument("probe provider has no available port");
    }

    for (auto& port : ports_) {
        if (port.lifecycle != PortLifecycle::kActive) continue;
        auto status = createPortLocked(port);
        if (!status.ok()) {
            rollbackPortsLocked();
            return status;
        }
    }
    resources_ready_ = true;
    return Status::OK();
}

Status StandaloneProbeResourceProvider::snapshot(ProbeGraph& graph) {
    if (auto_discover_) {
        auto status = discover();
        if (!status.ok()) return status;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    if (shut_down_ || !accepting_) {
        return Status::InvalidArgument(
            "standalone probe provider is shut down");
    }
    if (initialized_) {
        return Status::InvalidArgument(
            "standalone probe provider is already snapshotted");
    }
    if (!params_.valid()) {
        return Status::InvalidArgument("invalid probe parameters");
    }
    if (!params_.enabled) {
        return Status::InvalidArgument("probe is disabled by configuration");
    }
    if (directory_ == nullptr) {
        return Status::InvalidArgument("probe provider has no peer directory");
    }
    if (!resources_ready_) {
        auto status = createLocalResourcesLocked();
        if (!status.ok()) return status;
    }
    size_t available = 0;
    for (const auto& port : ports_) {
        if (port.lifecycle == PortLifecycle::kActive) ++available;
    }

    ProbeGraph built;
    auto status = buildGraphLocked(built);
    if (!status.ok()) {
        rollbackPortsLocked();
        return status;
    }
    ++next_graph_epoch_;
    graph_epoch_ = built.graph_epoch;
    event_seq_ = 0;
    current_edges_.clear();
    for (const auto& edge : built.edges) {
        current_edges_.emplace(edge.version, edge);
    }
    initialized_ = true;
    graph = std::move(built);
    LOG(INFO) << "UB standalone probe provider created " << available
              << " probe port(s)";
    return Status::OK();
}

Status StandaloneProbeResourceProvider::refreshPeerEdges() {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    return refreshEdgesLocked();
}

Status StandaloneProbeResourceProvider::refreshEdgesLocked() {
    if (shut_down_ || !accepting_) return Status::OK();
    if (!initialized_ || graph_epoch_ == 0) {
        return Status::InvalidArgument("probe graph is not initialized");
    }
    if (directory_ == nullptr || availability_sink_ == nullptr) {
        return Status::OK();
    }
    std::vector<ProbeEdgeSupply> edges;
    auto status = directory_->snapshotEdges(edges);
    if (!status.ok()) return status;
    std::map<PathVersion, ProbeEdgeSupply> next;
    for (auto& edge : edges) {
        if (!edge.version.valid()) continue;
        next.emplace(edge.version, std::move(edge));
    }
    return applyEdgeDiffLocked(next);
}

void StandaloneProbeResourceProvider::requestAreaReimport(
    const PathVersion& path) {
    {
        std::lock_guard<std::mutex> lock(reimport_mutex_);
        if (pending_reimports_.size() >= 256) {
            LOG_EVERY_N(WARNING, 100)
                << "UB standalone probe provider: re-import queue is full; "
                   "dropping request for local_nic="
                << path.path.local_nic;
            return;
        }
        pending_reimports_.push_back(path);
    }
    rebuild_cv_.notify_one();
}

void StandaloneProbeResourceProvider::requestIncarnationRefresh(
    Topology::NicID local_nic) {
    if (local_nic < 0) return;
    bool area_queue_full = false;
    {
        std::lock_guard<std::mutex> lock(reimport_mutex_);
        if (pending_area_reregistrations_.size() >= 256) {
            area_queue_full = true;
        } else if (std::find(pending_area_reregistrations_.begin(),
                             pending_area_reregistrations_.end(),
                             local_nic) ==
                   pending_area_reregistrations_.end()) {
            pending_area_reregistrations_.push_back(local_nic);
        }
    }
    // The lane pass alone cannot repair what a peer cached against the probe
    // Jetty, so it is queued through the proven retire path as well. Its queue
    // space is checked before the throttle window is consumed: a request that
    // cannot be queued must not delay the next real one.
    bool lane_queue_has_room = false;
    {
        std::lock_guard<std::mutex> lock(rebuild_mutex_);
        lane_queue_has_room = !rebuild_stopping_ && rebuild_queue_.size() < 64;
    }

    RetireRequest request;
    bool queued_lane = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (area_queue_full) {
            ++stats_.probe_incarnation_refresh_dropped;
            LOG_EVERY_N(WARNING, 100)
                << "UB standalone probe provider: incarnation refresh queue "
                   "is full; dropping request for local_nic="
                << local_nic;
        }
        if (initialized_ && !shut_down_) {
            auto port = std::find_if(
                ports_.begin(), ports_.end(),
                [&](const PortState& candidate) {
                    return candidate.config.local_nic == local_nic;
                });
            const uint64_t now = steadyNowNs();
            if (port != ports_.end() && port->probe_jetty &&
                port->lifecycle == PortLifecycle::kActive) {
                if (port->last_incarnation_refresh_ns != 0 &&
                    now - port->last_incarnation_refresh_ns <
                        kIncarnationRefreshMinIntervalNs) {
                    ++stats_.probe_incarnation_refresh_throttled;
                } else if (!lane_queue_has_room) {
                    ++stats_.probe_incarnation_refresh_dropped;
                } else {
                    port->last_incarnation_refresh_ns = now;
                    request.lane =
                        LaneKey{local_nic, port->probe_jetty->id(),
                                port->config.generation};
                    request.generation = port->config.generation;
                    request.error_epoch = 0;
                    request.path = PathVersion{};
                    request.path.path.local_nic = local_nic;
                    request.reason = Status::InternalError(
                        "peer incarnation advanced; refresh the probe lane");
                    queued_lane = true;
                }
            }
        }
    }
    if (queued_lane) {
        {
            std::lock_guard<std::mutex> lock(rebuild_mutex_);
            if (!rebuild_stopping_ && rebuild_queue_.size() < 64) {
                rebuild_queue_.push_back(std::move(request));
            }
        }
        rebuild_cv_.notify_one();
    }
    rebuild_cv_.notify_one();
}

void StandaloneProbeResourceProvider::processAreaReregistrations(
    const std::vector<Topology::NicID>& nics) {
    for (const auto local_nic : nics) {
        uint64_t publication_epoch = 0;
        std::function<void(uint64_t)> publication_changed;
        Status failure;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            SnapshotUpdate snapshot_update{this};
            if (shut_down_ || !initialized_) continue;
            auto port = std::find_if(
                ports_.begin(), ports_.end(),
                [&](const PortState& candidate) {
                    return candidate.config.local_nic == local_nic;
                });
            if (port == ports_.end()) {
                LOG_EVERY_N(WARNING, 100)
                    << "UB standalone probe provider: area re-registration for "
                       "unknown local port "
                    << local_nic;
                continue;
            }
            const Status status = reregisterAreaLocked(*port);
            if (!status.ok()) {
                ++stats_.probe_area_reregistration_failed;
                LOG_EVERY_N(ERROR, 100)
                    << "UB probe: local area re-registration failed: "
                       "local_nic="
                    << local_nic << " status=" << status.ToString();
                failure = status;
            } else {
                publication_epoch = publication_epoch_;
                publication_changed = publication_changed_;
            }
        }
        if (!failure.ok()) {
            // A port whose area publication cannot be refreshed must not keep
            // advertising a descriptor its peers cannot import: escalate to a
            // lane rebuild instead of failing silently.
            escalateAreaRefreshFailure(local_nic, failure);
            continue;
        }
        if (publication_epoch != 0 && publication_changed) {
            publication_changed(publication_epoch);
        }
    }
}

void StandaloneProbeResourceProvider::escalateAreaRefreshFailure(
    Topology::NicID local_nic, const Status& cause) {
    RetireRequest request;
    bool queued = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto port = std::find_if(
            ports_.begin(), ports_.end(), [&](const PortState& candidate) {
                return candidate.config.local_nic == local_nic;
            });
        if (port != ports_.end() && port->probe_jetty &&
            port->lifecycle == PortLifecycle::kActive) {
            request.lane = LaneKey{local_nic, port->probe_jetty->id(),
                                   port->config.generation};
            request.generation = port->config.generation;
            request.error_epoch = 0;
            request.path = PathVersion{};
            request.path.path.local_nic = local_nic;
            request.reason = cause;
            queued = true;
        }
    }
    if (!queued) return;
    {
        std::lock_guard<std::mutex> lock(rebuild_mutex_);
        if (rebuild_stopping_ || rebuild_queue_.size() >= 64) return;
        rebuild_queue_.push_back(std::move(request));
    }
    rebuild_cv_.notify_one();
    LOG_EVERY_N(ERROR, 100)
        << "UB probe: local area publication could not be refreshed for "
           "local_nic="
        << local_nic << " (" << cause.ToString()
        << "); queued a probe lane rebuild";
}

Status StandaloneProbeResourceProvider::reregisterAreaLocked(PortState& port) {
    if (port.lifecycle != PortLifecycle::kActive ||
        port.area_memory == nullptr) {
        return Status::InvalidArgument("probe port has no local area page");
    }

    const uint64_t old_epoch = port.area_epoch;
    const uint64_t next_epoch = std::max(old_epoch, port.config.generation) + 1;
    if (port.area_segment && port.area_segment->valid() &&
        !port.area_seg_unregistered) {
        // In-place re-publication. The registration itself is still valid: a
        // probe Jetty rebuild keeps the Context and never touches the area
        // page, so nothing local has to change. Publishing the same descriptor
        // with a bumped area_epoch is what makes a peer drop its cached import
        // - the peer directory re-imports whenever the epoch moves. No page is
        // allocated, no segment is registered and no retired area is produced,
        // so a burst of incumbent replacements can never exhaust the
        // retired-area budget and deadlock the refresh.
        port.area_epoch = next_epoch;
        bumpPublicationEpochLocked();
        ++stats_.probe_area_republished;
        LOG(INFO) << "UB probe: re-published local probe area in place: "
                     "local_nic="
                  << port.config.local_nic << " area_epoch=" << old_epoch
                  << " -> " << port.area_epoch;
        return Status::OK();
    }

    // The current registration is gone, so a replacement page is the only way
    // to publish a writable area again. Replaced registrations are never
    // released while the port lives, so this path stays budgeted.
    size_t retired_for_port = 0;
    for (const auto& area : retired_areas_) {
        if (area.local_nic == port.config.local_nic) ++retired_for_port;
    }
    if (retired_for_port >= kMaxRetiredAreasPerPort) {
        ++stats_.probe_area_reregistration_refused;
        return Status::TooManyRequests("probe retired area limit");
    }

    const size_t page = pageSize();
    void* memory = nullptr;
    if (::posix_memalign(&memory, page, page) != 0 || memory == nullptr) {
        return Status::InternalError(
            "Cannot allocate the replacement probe area page");
    }
    std::memset(memory, 0, page);
    SegmentOptions options;
    // Same contract as the initial registration: the peer only writes this
    // page, but a write-only mask is rejected by some providers.
    options.access = SEGMENT_ACCESS_READ | SEGMENT_ACCESS_WRITE;
    options.token = kProbeAreaToken;
    LocalSegmentPtr segment;
    const Status status = adapter_->registerLocalSegment(
        port.config.context, reinterpret_cast<uint64_t>(memory), page, options,
        segment);
    if (!status.ok() || !segment) {
        std::free(memory);
        return status.ok() ? Status::InternalError(
                                 "URMA adapter returned no replacement probe "
                                 "area segment")
                           : status;
    }

    // A peer that has not refreshed yet still writes through its import of the
    // previous registration, so both the segment and its page stay alive until
    // the port is proven destroyed (INV-1).
    retired_areas_.push_back(
        RetiredArea{std::move(port.area_segment), port.area_memory,
                    port.area_size, old_epoch, port.config.local_nic});
    port.area_segment = std::move(segment);
    port.area_memory = memory;
    port.area_size = page;
    port.area_epoch = next_epoch;
    bumpPublicationEpochLocked();
    LOG(INFO) << "UB probe: re-registered local probe area: local_nic="
              << port.config.local_nic << " area_epoch=" << old_epoch << " -> "
              << port.area_epoch
              << " retired_areas=" << retired_areas_.size();
    return Status::OK();
}

void StandaloneProbeResourceProvider::releaseProvenRetiredAreasLocked() {
    if (retired_areas_.empty()) return;
    std::vector<RetiredArea> retained;
    retained.reserve(retired_areas_.size());
    for (auto& area : retired_areas_) {
        // Only a proven-destroyed port proves that no peer import can still
        // reach the replaced registration.
        if (!portDestroyedLocked(area.local_nic)) {
            retained.push_back(std::move(area));
            continue;
        }
        if (area.segment) {
            const Status status =
                adapter_->unregisterLocalSegment(area.segment);
            if (!status.ok()) {
                retained.push_back(std::move(area));
                continue;
            }
        }
        if (area.memory != nullptr) std::free(area.memory);
    }
    if (!retained.empty()) {
        LOG(WARNING) << "UB standalone probe provider: retaining "
                     << retained.size()
                     << " retired probe area page(s) whose port is not proven "
                        "destroyed";
    }
    retired_areas_ = std::move(retained);
}

void StandaloneProbeResourceProvider::processReimports(
    const std::vector<PathVersion>& paths) {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    if (directory_ == nullptr) return;
    auto status = directory_->invalidateEdges(paths);
    if (!status.ok()) {
        LOG_EVERY_N(WARNING, 100)
            << "UB standalone probe provider: area re-import invalidation "
               "failed: "
            << status.ToString();
        return;
    }
    // The remote-target import cache lives on the local probe Jetty and is
    // keyed without a peer incarnation, so a peer that re-created its Jetty
    // under a reused id keeps this side posting through a destroyed
    // incarnation. Area re-import cannot reach that cache: detach it here so
    // the next WR imports the target afresh.
    for (const auto& path : paths) {
        auto port = std::find_if(
            ports_.begin(), ports_.end(), [&](const PortState& candidate) {
                return candidate.config.local_nic == path.path.local_nic;
            });
        if (port == ports_.end() || !port->probe_jetty) continue;
        const Status detach =
            adapter_->invalidateTargetImports(port->probe_jetty);
        if (!detach.ok()) {
            LOG_EVERY_N(WARNING, 100)
                << "UB standalone probe provider: target import detach failed "
                   "for local_nic="
                << path.path.local_nic << " status=" << detach.ToString();
        }
    }
    status = refreshEdgesLocked();
    if (!status.ok()) {
        LOG_EVERY_N(WARNING, 100)
            << "UB standalone probe provider: area re-import refresh failed: "
            << status.ToString();
    }
}

Status StandaloneProbeResourceProvider::applyEdgeDiffLocked(
    const std::map<PathVersion, ProbeEdgeSupply>& next) {
    auto emit = [&](ProbeEventKind kind, const ProbeEdgeSupply& edge,
                    const std::optional<PathVersion>& version) -> Status {
        ProbeEvent event;
        event.kind = kind;
        event.local_nic = edge.version.path.local_nic;
        event.graph_epoch = graph_epoch_;
        event.event_seq = event_seq_ + 1;
        event.version = version;
        event.edge = edge;
        auto status = availability_sink_->onPoolAvailabilityChange(event);
        if (status.ok()) {
            ++event_seq_;
            LOG(INFO) << "UB probe graph event: kind="
                      << probeEventKindName(kind)
                      << " peer=" << edge.peer.segment_id
                      << " local_nic=" << edge.version.path.local_nic
                      << " remote_nic=" << edge.version.path.remote_nic
                      << " topology_epoch=" << edge.version.topology_epoch
                      << " target_epoch=" << edge.version.target_epoch
                      << " area_epoch=" << edge.area_epoch
                      << " event_seq=" << event_seq_;
        }
        return status;
    };
    const auto same_volatile = [](const ProbeEdgeSupply& lhs,
                                  const ProbeEdgeSupply& rhs) {
        // The imported area handle is part of the volatile state: a re-import
        // of the same published descriptor produces a new segment that the
        // link manager must adopt, otherwise it keeps probing through the
        // stale import.
        return lhs.area_segment.get() == rhs.area_segment.get() &&
               lhs.area_epoch == rhs.area_epoch &&
               lhs.area_address == rhs.area_address &&
               lhs.area_length == rhs.area_length &&
               lhs.remote_jetty.id == rhs.remote_jetty.id &&
               lhs.remote_jetty.uasid == rhs.remote_jetty.uasid &&
               lhs.remote_jetty.token == rhs.remote_jetty.token &&
               lhs.node_gate_ok == rhs.node_gate_ok &&
               lhs.port_gate_ok == rhs.port_gate_ok &&
               lhs.profile_gate_ok == rhs.profile_gate_ok &&
               lhs.endpoint_generation == rhs.endpoint_generation;
    };
    const auto same_path = [](const PathVersion& lhs, const PathVersion& rhs) {
        return lhs.path == rhs.path;
    };
    auto applied = current_edges_;

    // 1. New adjacency edges.
    for (const auto& [version, edge] : next) {
        if (applied.count(version) != 0) continue;
        bool replaces_version = false;
        for (const auto& [old_version, old_edge] : applied) {
            (void)old_edge;
            if (same_path(old_version, version)) {
                replaces_version = true;
                break;
            }
        }
        if (replaces_version) continue;
        auto status = emit(ProbeEventKind::kEdgeAdded, edge, std::nullopt);
        if (!status.ok()) {
            current_edges_ = std::move(applied);
            return status;
        }
        applied.emplace(version, edge);
    }

    // 2. Same PathVersion, refreshed volatile handles/gates.
    for (const auto& [version, edge] : next) {
        auto existing = applied.find(version);
        if (existing == applied.end()) continue;
        if (same_volatile(existing->second, edge)) continue;
        auto status = emit(ProbeEventKind::kAreaReplaced, edge, std::nullopt);
        if (!status.ok()) {
            current_edges_ = std::move(applied);
            return status;
        }
        existing->second = edge;
    }

    // 3. Same adjacency path, new topology/target epoch: replace atomically.
    for (const auto& [version, edge] : next) {
        if (applied.count(version) != 0) continue;
        std::vector<PathVersion> replaced;
        for (const auto& [old_version, old_edge] : applied) {
            (void)old_edge;
            if (same_path(old_version, version))
                replaced.push_back(old_version);
        }
        if (replaced.empty()) continue;
        auto status =
            emit(ProbeEventKind::kTargetEpochChanged, edge, std::nullopt);
        if (!status.ok()) {
            current_edges_ = std::move(applied);
            return status;
        }
        for (const auto& old_version : replaced) applied.erase(old_version);
        applied.emplace(version, edge);
    }

    // 4. Edges that disappeared (and were not replaced by a newer version).
    for (auto it = applied.begin(); it != applied.end();) {
        if (next.count(it->first) != 0) {
            ++it;
            continue;
        }
        bool replaced = false;
        for (const auto& [version, edge] : next) {
            (void)edge;
            if (same_path(version, it->first)) {
                replaced = true;
                break;
            }
        }
        if (replaced) {
            ++it;
            continue;
        }
        ProbeEvent event;
        event.kind = ProbeEventKind::kEdgeRemoved;
        event.local_nic = it->first.path.local_nic;
        event.graph_epoch = graph_epoch_;
        event.event_seq = event_seq_ + 1;
        event.version = it->first;
        auto status = availability_sink_->onPoolAvailabilityChange(event);
        if (!status.ok()) {
            current_edges_ = std::move(applied);
            return status;
        }
        ++event_seq_;
        it = applied.erase(it);
    }

    current_edges_ = std::move(applied);
    return Status::OK();
}

void StandaloneProbeResourceProvider::retireProbeLane(const LaneKey& lane,
                                                      uint64_t jetty_generation,
                                                      uint64_t error_epoch,
                                                      const PathVersion& path,
                                                      const Status& reason) {
    ++retire_calls_;
    {
        std::lock_guard<std::mutex> lock(rebuild_mutex_);
        if (rebuild_stopping_) return;
        // A retire for the same lane already queued is the same request.
        const bool duplicate = std::any_of(
            rebuild_queue_.begin(), rebuild_queue_.end(),
            [&](const RetireRequest& queued) {
                return queued.lane.local_nic == lane.local_nic &&
                       queued.generation == jetty_generation;
            });
        if (duplicate) return;
        if (rebuild_queue_.size() >= 64) {
            // Dropping the newest request used to lose the retirement for
            // good: the link manager marks the port pending and never
            // re-reports, so the lane stayed down with no further escalation.
            // Evict the oldest entry instead and keep this one; the link
            // manager re-requests a dropped retirement (see
            // ProbeLinkManager::pendingActions).
            LOG_EVERY_N(ERROR, 100)
                << "UB standalone probe provider: rebuild queue is full; "
                   "evicting the oldest retire to keep local_nic="
                << lane.local_nic;
            rebuild_queue_.erase(rebuild_queue_.begin());
        }
        rebuild_queue_.push_back(
            RetireRequest{lane, jetty_generation, error_epoch, path, reason});
    }
    rebuild_cv_.notify_one();
}

void StandaloneProbeResourceProvider::retryRetainedLocked() {
    for (auto& port : ports_) {
        for (auto it = port.retained_jetties.begin();
             it != port.retained_jetties.end();) {
            if (!it->retryable) {
                ++it;
                continue;
            }
            if (!it->reset_done) {
                const Status reset = retireProbeJetty(adapter_, it->jetty,
                                                      kProbeRetireTimeoutMs);
                if (!reset.ok()) {
                    ++it;
                    continue;
                }
                it->reset_done = true;
            }
            const auto outcome = adapter_->deleteJettyWithOutcome(it->jetty);
            if (outcome.kind == DeleteOutcome::Kind::kConsumed) {
                it->proof->destroyed = true;
                it = port.retained_jetties.erase(it);
            } else {
                it->retryable = outcome.kind == DeleteOutcome::Kind::kRetained;
                ++it;
            }
        }
    }
    releaseProvenRetiredPagesLocked();
    releaseProvenRetiredAreasLocked();
}

void StandaloneProbeResourceProvider::maintenanceLoop() {
    for (;;) {
        RetireRequest request;
        std::vector<PathVersion> reimports;
        std::vector<Topology::NicID> area_reregistrations;
        {
            std::unique_lock<std::mutex> lock(rebuild_mutex_);
            const bool ready = rebuild_cv_.wait_for(
                lock, std::chrono::milliseconds(50), [this] {
                    return rebuild_stopping_ || !rebuild_queue_.empty();
                });
            if (rebuild_stopping_ && rebuild_queue_.empty()) break;
            {
                std::lock_guard<std::mutex> reimport_lock(reimport_mutex_);
                reimports.swap(pending_reimports_);
                area_reregistrations.swap(pending_area_reregistrations_);
            }
            if (!ready && rebuild_queue_.empty() && reimports.empty() &&
                area_reregistrations.empty()) {
                lock.unlock();
                std::lock_guard<std::mutex> state(mutex_);
                if (!shut_down_) retryRetainedLocked();
                continue;
            }
            if (rebuild_queue_.empty()) {
                // Only area re-imports/re-registrations are pending: run them
                // on this thread so no native import ever happens on a poller.
                lock.unlock();
                if (!area_reregistrations.empty()) {
                    processAreaReregistrations(area_reregistrations);
                }
                if (!reimports.empty()) processReimports(reimports);
                continue;
            }
            const auto now = steadyNowNs();
            auto due = std::find_if(
                rebuild_queue_.begin(), rebuild_queue_.end(),
                [now](const auto& item) { return item.retry_at_ns <= now; });
            if (due == rebuild_queue_.end()) {
                rebuild_cv_.wait_for(lock, std::chrono::milliseconds(50));
                continue;
            }
            request = std::move(*due);
            rebuild_queue_.erase(due);
            rebuild_active_ = true;
        }
        processRetire(request);
        if (!area_reregistrations.empty()) {
            processAreaReregistrations(area_reregistrations);
        }
        if (!reimports.empty()) processReimports(reimports);
        {
            std::lock_guard<std::mutex> lock(rebuild_mutex_);
            rebuild_active_ = false;
            if (rebuild_queue_.empty()) rebuild_idle_cv_.notify_all();
        }
    }
}

void StandaloneProbeResourceProvider::processRetire(
    const RetireRequest& request) {
    std::vector<Completion> completions;
    Status rebuild_status = Status::OK();
    uint64_t publication_epoch = 0;
    std::function<void(uint64_t)> publication_changed;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        SnapshotUpdate snapshot_update{this};
        if (!initialized_ || shut_down_) return;

        auto port = std::find_if(
            ports_.begin(), ports_.end(), [&](const PortState& candidate) {
                return candidate.config.local_nic == request.lane.local_nic;
            });
        if (port == ports_.end()) {
            LOG_EVERY_N(WARNING, 100)
                << "UB standalone probe provider: retire for unknown local "
                   "port "
                << request.lane.local_nic;
            return;
        }
        if (port->config.generation != request.generation ||
            !port->probe_jetty ||
            port->probe_jetty->id() != request.lane.native_jetty_id) {
            LOG_EVERY_N(WARNING, 100)
                << "UB standalone probe provider: stale lane retire ignored: "
                   "local_nic="
                << request.lane.local_nic
                << " generation=" << request.generation
                << " current=" << port->config.generation;
            return;
        }
        if (!completion_sink_ || !availability_sink_) {
            LOG_EVERY_N(WARNING, 100)
                << "UB standalone probe provider: lane retire recorded but no "
                   "completion/availability sink is configured; the lane "
                   "stays down (local_nic="
                << request.lane.local_nic << ")";
            return;
        }

        rebuild_status =
            rebuildPortLocked(*port, request.error_epoch, completions);
        // A shared JFC also carries business WRs and other Jettys' entity
        // events. Publish even partial failure results to its normal poller,
        // never to the probe-only completion sink.
        if (!port->owns_jfc && port->config.shared_jfc) {
            port->config.shared_jfc->deferCompletions(completions);
        }
        // Failure also publishes the closed lane with a new epoch.
        publication_epoch = publication_epoch_;
        publication_changed = publication_changed_;
        if (rebuild_status.ok()) {
            LOG(INFO) << "UB standalone probe provider: rebuilt probe lane "
                      << request.path.path.local_nic << "/"
                      << request.path.path.segment_id << "/"
                      << request.path.path.remote_nic << " generation "
                      << request.generation << " -> "
                      << port->config.generation;
        }
    }
    if (publication_epoch != 0 && publication_changed) {
        publication_changed(publication_epoch);
    }

    // Dispatch quiesced completions outside the provider lock: the sink may
    // call back into handoffUnproven on this worker thread.
    ProbeCompletionSink sink;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        SnapshotUpdate snapshot_update{this};
        sink = completion_sink_;
    }
    if (sink) {
        for (const auto& completion : completions) {
            auto dispatched = sink(completion);
            if (!dispatched.ok()) {
                LOG_EVERY_N(WARNING, 100)
                    << "UB standalone probe provider: quiesced completion "
                       "dispatch failed token="
                    << completion.token << " status=" << dispatched.ToString();
            }
        }
    }
    if (rebuild_status.IsTooManyRequests()) {
        std::lock_guard<std::mutex> lock(rebuild_mutex_);
        if (!rebuild_stopping_ && rebuild_queue_.size() < 64) {
            auto retry = request;
            retry.retry_at_ns = steadyNowNs() + 50'000'000ULL;
            rebuild_queue_.push_back(std::move(retry));
            rebuild_cv_.notify_all();
        }
    }
    if (!rebuild_status.ok()) {
        LOG_EVERY_N(ERROR, 100)
            << "UB standalone probe provider: lane rebuild failed: local_nic="
            << request.lane.local_nic << " generation=" << request.generation
            << " status=" << rebuild_status.ToString()
            << " reason=" << request.reason.ToString();
    }
}

bool StandaloneProbeResourceProvider::waitForRebuilds(uint64_t timeout_ms) {
    std::unique_lock<std::mutex> lock(rebuild_mutex_);
    return rebuild_idle_cv_.wait_for(
        lock, std::chrono::milliseconds(timeout_ms),
        [this] { return rebuild_queue_.empty() && !rebuild_active_; });
}

void StandaloneProbeResourceProvider::handoffUnproven(
    const ProbeHandoff& handoff) {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    quarantine_.push_back(handoff);
    LOG_EVERY_N(INFO, 100)
        << "UB standalone probe provider: quarantined probe handoff token="
        << handoff.token
        << " reason=" << static_cast<int>(handoff.orphan_reason);
}

void StandaloneProbeResourceProvider::setAvailabilitySink(
    ProbeAvailabilitySink* sink) {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    availability_sink_ = sink;
}

void StandaloneProbeResourceProvider::setCompletionSink(
    ProbeCompletionSink sink) {
    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    completion_sink_ = std::move(sink);
}

Status StandaloneProbeResourceProvider::rebuildPortLocked(
    PortState& port, uint64_t error_epoch,
    std::vector<Completion>& completions) {
    (void)error_epoch;
    retryRetainedLocked();
    // Count distinct retirement proofs: a segment-only retirement and a
    // handle-only rollback can belong to different generations.
    size_t retired = port.retained_jetties.size();
    for (const auto& page : retired_pages_) {
        if (page.local_nic != port.config.local_nic) continue;
        const bool counted = std::any_of(
            port.retained_jetties.begin(), port.retained_jetties.end(),
            [&](const auto& handle) { return handle.proof == page.proof; });
        if (!counted) ++retired;
    }
    if (retired >= params_.max_retired_generations_per_port)
        return Status::TooManyRequests("probe retired generation limit");
    const uint64_t old_generation = port.config.generation;
    if (!port.probe_jetty || (!port.probe_jfc && !port.config.shared_jfc)) {
        return Status::InvalidArgument("probe port has no Jetty/JFC");
    }

    JettyOptions jetty_options;
    CHECK_STATUS(buildProbeJettyOptions(port.config.context->deviceInfo(),
                                       probeDepth(port), jetty_options));

    const uint32_t timeout_ms = static_cast<uint32_t>(
        std::min<uint64_t>(params_.timeout_ms, UINT32_MAX));
    // Publish a real versioned admission change before the irreversible ERROR
    // transition. Readers never infer health from mutex availability.
    port.lane_drained = true;
    bumpPublicationEpochLocked();
    publishSnapshotLocked();
    auto status =
        adapter_->quiesceJetty(port.probe_jetty, timeout_ms, completions);
    if (!status.ok()) return status;

    JettyPtr old_jetty = port.probe_jetty;
    JfcPtr jfc = port.owns_jfc ? port.probe_jfc : port.config.shared_jfc;
    JettyPtr new_jetty;
    LocalSegmentPtr new_source;
    void* new_source_memory = nullptr;
    const size_t page = pageSize();
    auto rollback_replacement = [&] {
        auto proof = std::make_shared<RetirementProof>();
        proof->destroyed = !new_jetty;
        if (new_jetty) {
            const Status reset =
                retireProbeJetty(adapter_, new_jetty, kProbeRetireTimeoutMs);
            DeleteOutcome outcome;
            outcome.kind = DeleteOutcome::Kind::kRetained;
            if (reset.ok())
                outcome = adapter_->deleteJettyWithOutcome(new_jetty);
            proof->destroyed = outcome.kind == DeleteOutcome::Kind::kConsumed;
            if (!proof->destroyed) {
                port.retained_jetties.push_back(RetiredJetty{
                    std::move(new_jetty), proof, reset.ok(),
                    outcome.kind == DeleteOutcome::Kind::kRetained});
            }
        }
        if (new_source && proof->destroyed)
            (void)adapter_->unregisterLocalSegment(new_source);
        if (new_source) {
            retired_pages_.push_back(
                RetiredPage{std::move(new_source), new_source_memory, page,
                            old_generation, port.config.local_nic, proof});
        } else if (new_source_memory) {
            std::free(new_source_memory);
        }
        new_source_memory = nullptr;
    };
    status = adapter_->createJetty(port.config.context, jfc, jetty_options,
                                   new_jetty);
    if (!status.ok() || !new_jetty) {
        rollback_replacement();
        return status.ok()
                   ? Status::InternalError(
                         "URMA adapter returned no replacement probe Jetty")
                   : status;
    }
    auto allocate_page = [&](uint32_t access, uint32_t token, int fill,
                             LocalSegmentPtr& segment,
                             void*& memory) -> Status {
        void* buffer = nullptr;
        if (::posix_memalign(&buffer, page, page) != 0 || buffer == nullptr) {
            return Status::InternalError(
                "Cannot allocate a probe generation page");
        }
        std::memset(buffer, fill, page);
        memory = buffer;
        SegmentOptions options;
        options.access = access;
        options.token = token;
        LOG(INFO) << "UB probe: rebuild register page va=0x" << std::hex
                  << reinterpret_cast<uint64_t>(buffer) << " len=0x" << page
                  << std::dec << " access=" << access << " token=" << token;
        auto registered = adapter_->registerLocalSegment(
            port.config.context, reinterpret_cast<uint64_t>(buffer), page,
            options, segment);
        if (!registered.ok() || !segment) {
            return registered.ok()
                       ? Status::InternalError(
                             "URMA adapter returned no probe generation "
                             "segment")
                       : registered;
        }
        memory = buffer;
        return Status::OK();
    };

    status = allocate_page(SEGMENT_ACCESS_LOCAL_ONLY, 0, 0x5A, new_source,
                           new_source_memory);
    if (!status.ok()) {
        rollback_replacement();
        return status;
    }

    const uint64_t next_generation = old_generation + 1;
    PortState next = port;
    next.probe_jetty = new_jetty;
    next.lane_drained = false;
    next.source_segment = new_source;
    next.source_memory = new_source_memory;
    next.source_size = page;
    next.config.generation = next_generation;
    next.source_generation = next_generation;
    // F12: the quiesce above already succeeded, so the replacement is proven.
    // These two fields MUST be written together: the LM treats "previous_
    // generation names my live generation" as the replacement signal and only
    // then requires previous_drained. Writing the generation without the
    // receipt (or resetting the receipt alone) would flip an ordinary
    // republication into a fail-closed replacement.
    next.previous_generation = old_generation;
    next.previous_drained = true;
    // next.area_* deliberately unchanged: peer descriptors stay valid.

    // Publish only after the new source page and generation are ready. The old
    // Jetty is NOT reset before this point: if the event fails the old
    // generation must stay fully usable so the next rebuild retries with the
    // same old_generation (H2). Only the new resources are released here.
    status = emitHandleReplacedLocked(makePortSupplyLocked(next));
    if (!status.ok()) {
        next.probe_jetty.reset();
        next.source_segment.reset();
        rollback_replacement();
        return status;
    }

    // Hold the old page locally until the old Jetty's fate is known below:
    // a proven-destroyed Jetty can no longer DMA into it, so the page is
    // released right here instead of accumulating in retired_pages_ until
    // shutdown (M7). Only an unproven old Jetty keeps the page parked.
    LocalSegmentPtr old_source = std::move(port.source_segment);
    void* old_source_memory = port.source_memory;
    const size_t old_source_size = port.source_size;
    port.source_memory = nullptr;
    port.source_size = 0;
    port.probe_jetty = std::move(new_jetty);
    port.lane_drained = false;
    port.source_segment = std::move(new_source);
    port.source_memory = new_source_memory;
    port.source_size = page;
    port.config.generation = next_generation;
    port.source_generation = next_generation;
    port.previous_generation = old_generation;
    port.previous_drained = true;
    // A probe Jetty rebuild changes target_epoch: peers must refresh quickly
    // instead of waiting for the periodic handshake (design §6.6).
    bumpPublicationEpochLocked();
    // The replacement is published, so the old generation is no longer
    // reachable. Retire it through the provider state machine (fence ->
    // reset -> delete); a failure here only affects reclamation and must never
    // roll back the published generation. Keep the handle for a shutdown retry
    // instead of dropping an unproven native object.
    auto proof = std::make_shared<RetirementProof>();
    const Status reset_status =
        retireProbeJetty(adapter_, old_jetty, kProbeRetireTimeoutMs);
    DeleteOutcome outcome;
    outcome.kind = DeleteOutcome::Kind::kRetained;
    if (reset_status.ok())
        outcome = adapter_->deleteJettyWithOutcome(old_jetty);
    proof->destroyed = outcome.kind == DeleteOutcome::Kind::kConsumed;
    const bool old_jetty_proven_gone = proof->destroyed;
    if (!old_jetty_proven_gone)
        port.retained_jetties.push_back(
            RetiredJetty{std::move(old_jetty), proof, reset_status.ok(),
                         outcome.kind == DeleteOutcome::Kind::kRetained});
    if (!old_jetty_proven_gone) {
        // The old Jetty is unproven: its page stays registered and parked so
        // no in-flight DMA can land in freed memory (INV-1).
        retired_pages_.push_back(RetiredPage{
            std::move(old_source), old_source_memory, old_source_size,
            old_generation, port.config.local_nic, proof});
    } else if (old_jetty_proven_gone && old_source) {
        // The old Jetty is proven gone: release its page now.
        const Status unregistered =
            adapter_->unregisterLocalSegment(old_source);
        if (unregistered.ok()) {
            if (old_source_memory != nullptr) std::free(old_source_memory);
        } else {
            LOG(WARNING) << "UB probe: old source page unregister failed, "
                            "retained for shutdown: "
                         << unregistered.ToString();
            retired_pages_.push_back(RetiredPage{
                std::move(old_source), old_source_memory, old_source_size,
                old_generation, port.config.local_nic, proof});
        }
    }
    return Status::OK();
}

Status StandaloneProbeResourceProvider::emitHandleReplacedLocked(
    const ProbePortSupply& supply) {
    if (availability_sink_ == nullptr) {
        return Status::InvalidArgument(
            "probe provider has no availability sink");
    }
    if (graph_epoch_ == 0) {
        return Status::InvalidArgument("probe graph epoch is not initialized");
    }
    ProbeEvent event;
    event.kind = ProbeEventKind::kProbeHandleReplaced;
    event.local_nic = supply.local_nic;
    event.graph_epoch = graph_epoch_;
    event.event_seq = event_seq_ + 1;
    event.port = supply;
    auto status = availability_sink_->onPoolAvailabilityChange(event);
    if (status.ok()) ++event_seq_;
    return status;
}

void StandaloneProbeResourceProvider::releaseProvenRetiredPagesLocked() {
    if (retired_pages_.empty()) return;
    std::vector<RetiredPage> retained;
    retained.reserve(retired_pages_.size());
    for (auto& page : retired_pages_) {
        // A retired generation is only unreachable once its port is proven
        // destroyed: the replacement Jetty delete of a rebuild may have failed.
        if (!(page.proof && page.proof->destroyed) &&
            !portDestroyedLocked(page.local_nic)) {
            retained.push_back(std::move(page));
            continue;
        }
        if (page.segment) {
            const Status status =
                adapter_->unregisterLocalSegment(page.segment);
            if (!status.ok()) {
                retained.push_back(std::move(page));
                continue;
            }
        }
        if (page.memory != nullptr) std::free(page.memory);
    }
    if (!retained.empty()) {
        LOG(WARNING) << "UB standalone probe provider: retaining "
                     << retained.size()
                     << " retired probe page(s) whose port is not proven "
                        "destroyed";
    }
    retired_pages_ = std::move(retained);
}

size_t StandaloneProbeResourceProvider::retiredPageCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return retired_pages_.size();
}

size_t StandaloneProbeResourceProvider::retiredAreaCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return retired_areas_.size();
}

ProbeSupplyStats StandaloneProbeResourceProvider::supplyStats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    ProbeSupplyStats stats = stats_;
    stats.probe_retired_area_count = retired_areas_.size();
    return stats;
}

Status StandaloneProbeResourceProvider::shutdown() {
    {
        std::lock_guard<std::mutex> lock(rebuild_mutex_);
        rebuild_stopping_ = true;
        rebuild_queue_.clear();
    }
    rebuild_cv_.notify_all();
    if (maintenance_.joinable()) maintenance_.join();

    std::lock_guard<std::mutex> lock(mutex_);
    SnapshotUpdate snapshot_update{this};
    if (shut_down_) return Status::OK();
    // "Stop taking work" is independent of "resources are released": a failed
    // cleanup keeps shut_down_ false so this call can be retried, while
    // accepting_ already blocks new probe graph work.
    accepting_ = false;
    bumpPublicationEpochLocked();
    publishSnapshotLocked();

    Status first_error = Status::OK();
    size_t orphaned = 0;
    for (auto& port : ports_) {
        const Status status = destroyPortLocked(port);
        if (!status.ok()) {
            if (first_error.ok()) first_error = status;
            ++orphaned;
        }
    }

    // INV-CLOSE-3: state may only disappear once every port is proven
    // destroyed. On failure this is an explicit "leaks but stays safe" choice:
    // ports, contexts and pages are retained for a later shutdown() retry.
    if (orphaned != 0) {
        shutdown_incomplete_ = true;
        resources_ready_ = false;
        initialized_ = false;
        LOG(ERROR) << "UB probe provider shutdown incomplete: " << orphaned
                   << " port(s) orphaned; resources retained for a retry";
        return first_error;
    }

    // Every port is proven destroyed, so no native handle can still reach a
    // quarantined or retired generation: release both under that proof.
    releaseProvenQuarantineLocked();
    releaseProvenRetiredPagesLocked();
    releaseProvenRetiredAreasLocked();
    if (!retired_pages_.empty() || !retired_areas_.empty()) {
        shutdown_incomplete_ = true;
        return Status::TooManyRequests("retired probe pages await unregister");
    }
    if (owns_contexts_) {
        for (auto& port : ports_) {
            if (!port.config.context) continue;
            auto status = adapter_->closeContext(port.config.context);
            if (first_error.ok() && !status.ok()) first_error = status;
        }
        if (!first_error.ok()) {
            shutdown_incomplete_ = true;
            return first_error;
        }
        ports_.clear();
    }
    resources_ready_ = false;
    initialized_ = false;
    shutdown_incomplete_ = false;
    shut_down_ = true;
    LOG(INFO) << "UB standalone probe provider shut down";
    return first_error;
}

StandaloneProbeResourceProvider::CloseStats
StandaloneProbeResourceProvider::closeStats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    CloseStats stats;
    stats.shutdown_incomplete = shutdown_incomplete_;
    stats.recovered_ports = recovered_orphaned_ports_;
    for (const auto& port : ports_) {
        if (port.lifecycle != PortLifecycle::kOrphaned) continue;
        ++stats.orphaned_ports;
        if (port.source_memory != nullptr) ++stats.orphaned_pages;
        if (port.area_memory != nullptr) ++stats.orphaned_pages;
    }
    return stats;
}

std::vector<StandaloneProbeResourceProvider::PortView>
StandaloneProbeResourceProvider::portViews() const {
    std::lock_guard<std::mutex> lock(snapshot_mutex_);
    return cached_port_views_;
}

std::vector<StandaloneProbeResourceProvider::LocalAreaView>
StandaloneProbeResourceProvider::localAreaViews() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<LocalAreaView> views;
    views.reserve(ports_.size());
    for (const auto& port : ports_) {
        if (port.lifecycle != PortLifecycle::kActive || !port.area_segment)
            continue;
        LocalAreaView view;
        view.local_nic = port.config.local_nic;
        view.generation = port.config.generation;
        view.address = reinterpret_cast<uint64_t>(port.area_memory);
        view.length = port.area_size;
        view.token = kProbeAreaToken;
        view.epoch = port.area_epoch;
        view.descriptor = port.area_segment->descriptor();
        views.push_back(std::move(view));
    }
    return views;
}

size_t StandaloneProbeResourceProvider::quarantineCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return quarantine_.size();
}

uint64_t StandaloneProbeResourceProvider::retireCalls() const {
    return retire_calls_.load(std::memory_order_relaxed);
}

bool StandaloneProbeResourceProvider::initialized() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return initialized_;
}

}  // namespace ub
}  // namespace tent
}  // namespace mooncake
