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
// Standalone probe resource provider (P1). It owns the per-port probe
// resources directly through the URMA adapter, so link probing does not depend
// on the business Jetty pool:
//
//   * one dedicated probe JFC per port (or a borrowed business JFC in shared
//     mode; the provider never deletes a borrowed JFC),
//   * one probe Jetty per port (no local RC bind),
//   * one page-aligned probe source page per port and generation.
//
// Remote probe areas and remote probe Jetty identities come through
// ProbePeerDirectory. Production builds it from the ProbeBootstrapUb handshake
// and ProbePeerRegistry; tests inject a stub. Lane retire/rebuild performs a
// native Jetty rebuild and emits kProbeHandleReplaced.
//
// Design: docs/analyze/tent-ub-probe-standalone-supply.md.

#ifndef TENT_TRANSPORT_UB_PROBE_PROVIDER_STANDALONE_H_
#define TENT_TRANSPORT_UB_PROBE_PROVIDER_STANDALONE_H_

#include <cstddef>
#include <cstdint>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "tent/common/status.h"
#include "tent/transport/ub/probe_resources.h"
#include "tent/transport/ub/urma_adapter.h"

namespace mooncake {
namespace tent {
namespace ub {

// One local probe port supplied by the transport. `generation` is the probe
// channel generation (non-zero); `shared_jfc` is required in shared mode and
// ignored in dedicated mode.
struct ProbeLocalPortConfig {
    Topology::NicID local_nic{-1};
    ContextPtr context;
    JfcPtr shared_jfc;
    uint64_t generation{1};
};

// One declared probe port supplied by ProbeTopology. In declared mode the
// provider never discovers devices: the binding comes from configuration and
// the context is the business context (never closed by the provider).
struct ProbePortSpec {
    std::string port_id;
    Topology::NicID local_nic{-1};
    // Probe-owned context target. The provider opens (and owns) its own
    // Context for a declared port; business contexts are a different type and
    // must not be shared with the probe JFC/Jetty.
    DeviceInfo device;
    std::string topology_name;
    std::string native_device_name;
    std::string eid;
    uint64_t generation{1};
};

// Supplies the remote half of the probe graph: per-edge probe area descriptor
// and remote probe Jetty identity. Production uses the bootstrap handshake
// publication; the provider itself does not parse peer metadata. The directory
// must outlive the provider and must not call back into it.
class ProbePeerDirectory {
   public:
    virtual ~ProbePeerDirectory() = default;

    virtual Status snapshotEdges(std::vector<ProbeEdgeSupply>& edges) = 0;

    // Drops the cached remote area imports of the given paths so the next
    // snapshotEdges() imports them again. A directory without cached imports
    // has nothing to invalidate.
    virtual Status invalidateEdges(const std::vector<PathVersion>& versions) {
        (void)versions;
        return Status::OK();
    }
};

// Creates and owns probe-native resources independently of the business Jetty
// pool. Not copyable; all entry points are safe to call from different
// threads.
class StandaloneProbeResourceProvider final : public ProbeResourceProvider {
   public:
    // Maps a probe device's topology_name to the business Topology NIC id.
    // Without a resolver (selftest/unit tests) the discovery index is used.
    using TopologyIdResolver =
        std::function<Topology::NicID(const std::string& topology_name)>;
    // Self-owned mode (v1.7): discovers non-bonding physical devices, opens
    // probe-only Contexts and creates JFC/Jetty/pages. The remote directory is
    // attached with setRemoteDirectory() after discover().
    StandaloneProbeResourceProvider(std::shared_ptr<UrmaAdapter> adapter,
                                    ProbeParams params,
                                    TopologyIdResolver topology_resolver = {});
    // Injected mode: used by unit tests and the legacy pool seam.
    StandaloneProbeResourceProvider(std::shared_ptr<UrmaAdapter> adapter,
                                    ProbeParams params,
                                    std::vector<ProbeLocalPortConfig> ports,
                                    ProbePeerDirectory* directory);
    ~StandaloneProbeResourceProvider() override;

    // Bound on the replaced local area registrations kept alive per port. Past
    // this the re-registration is refused instead of growing without limit.
    static constexpr size_t kMaxRetiredAreasPerPort = 8;

    // Minimum spacing between two incarnation refreshes of one port: the
    // transport can report a burst of replacements, and each refresh replaces
    // the probe Jetty.
    static constexpr uint64_t kIncarnationRefreshMinIntervalNs = 1'000'000'000ULL;

    StandaloneProbeResourceProvider(const StandaloneProbeResourceProvider&) =
        delete;
    StandaloneProbeResourceProvider& operator=(
        const StandaloneProbeResourceProvider&) = delete;

    // Discovers the probe physical ports (bond devices are filtered out) and
    // opens one probe Context per port. Idempotent.
    Status discover();

    // Declared mode (design §6.2): installs exactly the configured ports.
    // Must be called before snapshot()/prepareLocal() and replaces discovery.
    // A duplicate id or NIC is a configuration error.
    Status bindPorts(const std::vector<ProbePortSpec>& specs);

    // Recomputes the peer edge set and emits the incremental graph events
    // (kEdgeAdded / kAreaReplaced / kTargetEpochChanged / kEdgeRemoved) under
    // one graph epoch. Runs on the coordinator thread, never on a poller.
    Status refreshPeerEdges();

    // Node identity published in ProbeBootstrapUb. Supplied by the transport;
    // defaults keep selftest/unit builds usable.
    void setNodeIdentity(std::string segment, uint64_t node_incarnation,
                         uint64_t topology_epoch);

    // Invoked after a local probe Jetty rebuild bumps publication_epoch, so
    // the coordinator can push the new publication immediately instead of
    // waiting for its periodic refresh.
    void setPublicationChangedCallback(std::function<void(uint64_t)> callback);

    // Responder snapshot (design §6.3/§7.2). Available once the local
    // resources exist; ports without a Jetty/area are omitted.
    [[nodiscard]] ProbeLocalPublication publication() const;
    [[nodiscard]] uint64_t publicationEpoch() const;
    // Steady-clock timestamp of the latest publication bump (0 if never).
    [[nodiscard]] uint64_t publicationBumpNs() const;

    // Creates JFC/Jetty/source page/local area page without building the graph.
    // Used by the two-node selftest to publish the local identity before the
    // peer descriptors are available. snapshot() reuses these resources.
    Status prepareLocal();

    // Probe-local Contexts keyed by the stable local port index; used to build
    // the remote directory.
    [[nodiscard]] std::map<Topology::NicID, ContextPtr> contexts() const;

    // Attaches the remote descriptor source before snapshot().
    void setRemoteDirectory(ProbePeerDirectory* directory);

    // Interface 4: creates the local resources once and returns the full
    // graph. A second call after success is rejected; a failed call rolls back
    // every resource it created.
    Status snapshot(ProbeGraph& graph) override;

    // Interface 2. Quiesces the old probe Jetty, dispatches its completions
    // through the completion sink, replaces the Jetty/source page/area page on
    // the same JFC and emits kProbeHandleReplaced (interface 7). Requires both
    // sinks; without them the request is recorded and no native rebuild is
    // attempted.
    void retireProbeLane(const LaneKey& lane, uint64_t jetty_generation,
                         uint64_t error_epoch, const PathVersion& path,
                         const Status& reason) override;

    // Queues a remote area re-import for `path`. The directory invalidation and
    // the graph refresh run on the maintenance thread, never on the caller's
    // (poller) thread.
    void requestAreaReimport(const PathVersion& path) override;

    // Queues a refresh of everything this port published to its peers after a
    // peer incarnation advanced: the probe Jetty (peers cache a remote-target
    // import against it) and the local probe area page (peers import it). The
    // Jetty is replaced through the normal retire/rebuild path. The area is
    // re-published in place: the registration itself never became invalid (a
    // rebuild keeps the probe Context and the area page), so the only thing a
    // peer has to do is drop its cached import, and a bumped area_epoch is
    // enough for that. Re-publishing in place allocates no page and registers
    // no segment, so it consumes no retired-area budget and a burst of
    // incumbent replacements can never deadlock the refresh. Runs on the
    // maintenance thread; the caller (an RPC thread) never touches native
    // resources.
    void requestIncarnationRefresh(Topology::NicID local_nic);

    // Unresolved responsibility handoff. References stay quarantined until
    // shutdown; retired pages are unregistered only after both the quarantine
    // and the retired-page list are released.
    void handoffUnproven(const ProbeHandoff& handoff) override;

    // Releases every local probe resource. Idempotent; must run before the
    // owning contexts are shut down. Stops the maintenance thread first.
    Status shutdown();

    // Waits until every queued lane rebuild has been processed. Intended for
    // tests and orderly handoff; production callers rely on the async worker.
    bool waitForRebuilds(uint64_t timeout_ms = 5000);

    // Interface 7 sink (ProbeLinkManager) and interface-2 completion sink
    // (workers dispatcher). Both are required before a lane can be rebuilt.
    void setAvailabilitySink(ProbeAvailabilitySink* sink) override;
    void setCompletionSink(ProbeCompletionSink sink) override;

    struct PortView {
        Topology::NicID local_nic{-1};
        uint64_t generation{0};
        uint32_t native_jetty_id{0};
        uint64_t source_address{0};
        uint64_t source_length{0};
        uint64_t source_generation{0};
        bool owns_jfc{false};
        uint32_t native_jetty_uasid{0};
        std::string device_eid;
        std::string topology_name;
        std::string native_device_name;
    };

    // Local probe area page: the page peers write their 1-byte probes into.
    // It is registered with remote-write permission and published to peers by
    // the handshake layer; the PLM never needs it.
    struct LocalAreaView {
        Topology::NicID local_nic{-1};
        uint64_t generation{0};
        uint64_t address{0};
        uint64_t length{0};
        uint32_t token{0};
        uint64_t epoch{0};
        SegmentDescriptor descriptor;
    };

    [[nodiscard]] std::vector<PortView> portViews() const;
    [[nodiscard]] std::vector<LocalAreaView> localAreaViews() const;
    [[nodiscard]] size_t quarantineCount() const;
    [[nodiscard]] size_t retiredPageCount() const;
    [[nodiscard]] size_t retiredAreaCount() const;
    [[nodiscard]] uint64_t retireCalls() const;
    [[nodiscard]] bool initialized() const;
    // Supply-side counters for the periodic probe link summary.
    [[nodiscard]] ProbeSupplyStats supplyStats() const;

    // F1 close accounting. These are *current* values: a resource retained by
    // an incomplete shutdown is counted until a retry proves it released, so a
    // failed-then-successful retry ends at zero instead of inflating.
    struct CloseStats {
        uint64_t orphaned_ports{0};  // ports currently retained unproven
        uint64_t orphaned_pages{0};  // pages currently retained unproven
        // Ports that were orphaned and later re-armed by a successful destroy
        // retry (D3). Cumulative.
        uint64_t recovered_ports{0};
        bool shutdown_incomplete{false};
    };
    [[nodiscard]] CloseStats closeStats() const;

   private:
    // Explicit port lifecycle (F1). `kDestroyed` is the only state in which the
    // port provably holds no native resource, so it is the only state that
    // permits the owning pages to be freed or `ports_` to be cleared.
    // `kOrphaned` means at least one native object could not be proven
    // destroyed: every handle and page is kept so a later shutdown() retry can
    // finish, instead of turning a failed cleanup into a silently lost state.
    enum class PortLifecycle : uint8_t {
        kActive = 0,
        kClosing = 1,
        kDestroyed = 2,
        kOrphaned = 3,
    };

    struct RetirementProof {
        bool destroyed = false;
    };
    struct RetiredJetty {
        JettyPtr jetty;
        std::shared_ptr<RetirementProof> proof;
        bool reset_done = false;
        bool retryable = true;
    };
    struct PortState {
        ProbeLocalPortConfig config;
        std::string port_id;
        std::string eid;
        std::string topology_name;
        std::string native_device_name;
        DeviceInfo pending_device;
        bool has_pending_device{false};
        PortLifecycle lifecycle{PortLifecycle::kActive};
        // Per-resource destruction proofs (INV-1). A page is released only
        // when the Jetty that could still write through it is proven gone and
        // the segment that maps it is proven unregistered.
        bool jetty_destroyed{false};
        bool lane_drained{false};
        bool jfc_destroyed{false};
        bool source_seg_unregistered{false};
        bool area_seg_unregistered{false};
        uint64_t orphan_since_ns{0};
        // F12: what the next kProbeHandleReplaced publication must claim about
        // the generation it replaces.
        uint64_t previous_generation{0};
        bool previous_drained{false};
        JfcPtr probe_jfc;
        bool owns_jfc{false};
        JettyPtr probe_jetty;
        // Replaced probe Jetty generations whose native reset/delete did not
        // succeed at rebuild time. They are retained so shutdown() can retry
        // the provider contract instead of dropping an unproven handle (INV-1).
        std::vector<RetiredJetty> retained_jetties;
        LocalSegmentPtr source_segment;
        void* source_memory{nullptr};
        size_t source_size{0};
        uint64_t source_generation{1};
        LocalSegmentPtr area_segment;
        void* area_memory{nullptr};
        size_t area_size{0};
        uint64_t area_epoch{0};
        // Last time an incarnation refresh was queued for this port; the
        // transport can report a burst of replacements, and each refresh
        // replaces the probe Jetty, so the requests are rate limited.
        uint64_t last_incarnation_refresh_ns{0};
    };

    struct RetireRequest {
        LaneKey lane;
        uint64_t generation{0};
        uint64_t error_epoch{0};
        PathVersion path;
        Status reason;
        uint64_t retry_at_ns{0};
    };

    struct RetiredPage {
        LocalSegmentPtr segment;
        void* memory{nullptr};
        size_t size{0};
        uint64_t generation{0};
        Topology::NicID local_nic{-1};
        std::shared_ptr<RetirementProof> proof;
    };

    // A replaced local probe area registration. Peers may still hold an import
    // of it, so neither the segment nor its page is released until the owning
    // port is proven destroyed.
    struct RetiredArea {
        LocalSegmentPtr segment;
        void* memory{nullptr};
        size_t size{0};
        uint64_t area_epoch{0};
        Topology::NicID local_nic{-1};
    };

    struct SnapshotUpdate {
        const StandaloneProbeResourceProvider* owner;
        ~SnapshotUpdate() { owner->publishSnapshotLocked(); }
    };
    ProbeLocalPublication publicationLocked() const;
    std::vector<PortView> portViewsLocked() const;
    void publishSnapshotLocked() const noexcept;
    void retryRetainedLocked();
    void maintenanceLoop();
    void processRetire(const RetireRequest& request);
    // Invalidates the queued remote area imports in the directory and applies
    // the refreshed edge set. Runs on the maintenance thread.
    void processReimports(const std::vector<PathVersion>& paths);
    // Re-registers the queued local probe area pages. Runs on the maintenance
    // thread.
    void processAreaReregistrations(const std::vector<Topology::NicID>& nics);
    // Re-publishes the local probe area of `port` with a bumped area_epoch so
    // peers drop their cached import. The registration is re-published in place
    // while it is still valid; a replacement page is registered only when the
    // current registration is gone, and that path is bounded by
    // kMaxRetiredAreasPerPort.
    Status reregisterAreaLocked(PortState& port);
    // Port-level escalation for a failed area refresh: queues a lane rebuild so
    // the port gets a fresh Jetty and source page instead of silently keeping a
    // publication no peer can import. Runs on the maintenance thread.
    void escalateAreaRefreshFailure(Topology::NicID local_nic,
                                    const Status& cause);
    void releaseProvenRetiredAreasLocked();
    Status refreshEdgesLocked();
    Status discoverLocked();
    uint32_t probeDepth(const PortState& port) const;
    Status createLocalResourcesLocked();
    Status validatePageSizeLocked() const;
    size_t pageSize() const;

    Status createPortLocked(PortState& port);
    Status destroyPortLocked(PortState& port);
    // Re-arms a port whose resources are proven released so a later creation
    // attempt can use it again.
    void reArmPortLocked(PortState& port);
    // Downgrades the port to kOrphaned, keeps every handle and page, and
    // returns the causing status. Counters are bumped only on the transition.
    Status orphanLocked(PortState& port, const char* stage,
                        const Status& cause);
    void rollbackPortsLocked();
    void bumpPublicationEpochLocked();
    Status ensureBoundContextsLocked();
    // Proof-gated release (INV-1/INV-CLOSE-4): entries are dropped only when
    // the port they belong to is kDestroyed, i.e. no native object left alive
    // can still reach the memory they keep registered.
    void releaseProvenQuarantineLocked();
    void releaseProvenRetiredPagesLocked();
    bool portDestroyedLocked(Topology::NicID local_nic) const;
    Status buildGraphLocked(ProbeGraph& graph);
    ProbePortSupply makePortSupplyLocked(const PortState& port) const;
    Status rebuildPortLocked(PortState& port, uint64_t error_epoch,
                             std::vector<Completion>& completions);
    Status emitHandleReplacedLocked(const ProbePortSupply& supply);
    Status applyEdgeDiffLocked(
        const std::map<PathVersion, ProbeEdgeSupply>& next);

    mutable std::mutex mutex_;
    std::thread maintenance_;
    std::mutex rebuild_mutex_;
    std::condition_variable rebuild_cv_;
    std::condition_variable rebuild_idle_cv_;
    std::deque<RetireRequest> rebuild_queue_;
    std::mutex reimport_mutex_;
    std::vector<PathVersion> pending_reimports_;
    std::vector<Topology::NicID> pending_area_reregistrations_;
    bool rebuild_stopping_{false};
    bool rebuild_active_{false};
    const std::shared_ptr<UrmaAdapter> adapter_;
    const ProbeParams params_;
    std::vector<PortState> ports_;
    ProbePeerDirectory* directory_;
    const TopologyIdResolver topology_resolver_;
    bool owns_contexts_{false};
    bool auto_discover_{false};
    bool declared_mode_{false};
    bool ports_bound_{false};
    mutable std::mutex snapshot_mutex_;
    mutable ProbeLocalPublication cached_publication_;
    mutable std::vector<PortView> cached_port_views_;
    std::string publication_segment_;
    uint64_t publication_node_incarnation_{1};
    uint64_t publication_topology_epoch_{1};
    uint64_t publication_epoch_{1};
    uint64_t publication_bump_ns_{0};
    std::vector<ProbeHandoff> quarantine_;
    std::vector<RetiredPage> retired_pages_;
    std::vector<RetiredArea> retired_areas_;
    ProbeAvailabilitySink* availability_sink_{nullptr};
    std::function<void(uint64_t)> publication_changed_;
    ProbeCompletionSink completion_sink_;
    uint64_t graph_epoch_{0};
    uint64_t event_seq_{0};
    std::map<PathVersion, ProbeEdgeSupply> current_edges_;
    std::atomic<uint64_t> retire_calls_{0};
    // Written under mutex_ and copied out by supplyStats().
    ProbeSupplyStats stats_;
    uint64_t next_graph_epoch_{1};
    bool resources_ready_{false};
    bool initialized_{false};
    // `shut_down_` means "every native resource is released" (the only
    // condition under which ports_ may be cleared). `accepting_` is the
    // independent "may I take new probe work?" edge used by shutdown().
    bool shut_down_{false};
    bool accepting_{true};
    bool shutdown_incomplete_{false};
    uint64_t recovered_orphaned_ports_{0};
};

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // TENT_TRANSPORT_UB_PROBE_PROVIDER_STANDALONE_H_
