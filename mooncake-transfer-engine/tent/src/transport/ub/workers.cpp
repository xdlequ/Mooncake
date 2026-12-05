#include "transfer_spdiag.h"
// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ub/workers.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <limits>
#include <new>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <unordered_set>
#include <utility>

#if defined(__linux__)
#include <sys/prctl.h>
#endif

#include <glog/logging.h>
#include "mooncake_logging.h"

#include "tent/transport/ub/cold_resolve_scheduler.h"

#include "tent/runtime/platform.h"
#include "tent/transport/ub/endpoint.h"
#include "tent/transport/ub/device_selection.h"
#include "tent/transport/ub/task_trace.h"

namespace mooncake::tent::ub {
namespace {

uint64_t deadlineAfter(uint64_t now_ns, uint64_t timeout_ns) {
    return timeout_ns > std::numeric_limits<uint64_t>::max() - now_ns
               ? std::numeric_limits<uint64_t>::max()
               : now_ns + timeout_ns;
}

bool retryableStatus(const Status& status) {
    return status.IsDeviceNotFound() || status.IsNeedsRefreshCache() ||
           status.IsRpcServiceError() || status.IsInternalError() ||
           status.IsRdmaError();
}

// Business-side identity mapping (design §5.4). The conversion lives on the
// owner side, never in the shared kernel, so a P0-D change to UbPostPath cannot
// drag the probe side along with it.
RecordPath makeBusinessRecordPath(const UbPostPath& path) {
    return RecordPath{path.local_topology_id, path.remote_segment_id,
                      path.remote_device_id};
}

// Rail health and quota are keyed by the physical rail, which deliberately
// excludes the endpoint generation (see UbRailKey). These read-only probes
// therefore only need a generation that satisfies UbPostPath::valid(); real
// endpoint generations are monotonic and never below this value.
// W3g-c: pre-resolution health queries are path-level, not generation-level.
// Zero means "no generation claim" to the PLM, so a bootstrap-published edge
// with a real endpoint-generation anchor does not report every candidate as
// `probe_evidence_unmapped`. The claim-time check still uses the real
// generation and remains strict.
constexpr uint64_t kRailProbeEndpointGeneration = 0;

// Number of candidates always taken in pre-score order, regardless of which
// local device they belong to. Two is the floor that keeps tryAcquireFirst from
// deferring a slice when its top pick is preempted by another worker, including
// on a single-local-device topology where per-device coverage alone would leave
// only one candidate.
constexpr size_t kMinResolvedCandidates = 2;

// Re-evaluation floor for deferred items whose bucket has no reliable bump
// source (device recovery cooldown, PLM health without a business wake seam,
// pool creation repeatedly failing). 10ms keeps the retry cheap while staying
// far below any user-visible timeout; the epoch bumps remain the fast path.
constexpr uint64_t kTimedDeferNs = 10'000'000ULL;
constexpr size_t kRouteMetadataPruneInterval = 64;

bool sliceChipDiagnosticsEnabled() {
    static const bool enabled = [] {
        const char* value = std::getenv("MC_UB_SLICE_CHIP_DIAG");
        if (!value) return false;
        const std::string token(value);
        return token == "1" || token == "on" || token == "true" ||
               token == "yes";
    }();
    return enabled;
}

// Idle-spin pause (yuanhao-1113, performance). Cheaper than a scheduler
// handoff while a poller or the posting spinner is waiting for work.
inline void cpuRelax() {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#else
    std::this_thread::yield();
#endif
}

}  // namespace

struct UbWorkers::Route {
    SegmentDescRef pin;
    BufferDesc* remote_buffer{nullptr};
    // Shared only while the immutable segment snapshot is pinned.
    std::shared_ptr<const UbBufferMetadata> metadata;
    // Remote device id -> its published EID, decoded once per slice so the
    // scope filter does not re-walk the metadata per candidate.
    std::unordered_map<Topology::NicID, std::string> remote_eids;
    std::vector<Topology::NicID> remote_devices;
    // Declaration gate for this peer, computed once per route.
    AdjacencyView adjacency;
    // Synthetic peer id for the probe graph; 0 when the peer is not declared.
    uint64_t probe_peer_id{LOCAL_SEGMENT_ID};
    // Local buffer location, resolved once per slice (yuanhao-1113). A buffer
    // whose registration resolved to one concrete location makes this a cached
    // string, so the posting path issues no NUMA probe per slice.
    std::string local_location{kWildcardLocation};
};

// Owner-side half of a completion record (design §5.3). The shared kernel
// holds identity and one-shot facts; everything below belongs to the business
// data path and never leaks into the gate.
struct UbWorkers::BusinessRecord {
    CompletionRecord core;
    PendingSlice pending;
    // Full business identity: slice settlement needs it, and the gate's
    // attempt_key is only an observability/claiming scalar.
    UbAttemptToken attempt;
    UbPostPath path;
    ProbePathKey probe_key;
    std::shared_ptr<UbEndpoint> endpoint;
    LocalSegmentPtr local_segment;
    RemoteSegmentPtr remote_segment;
    QuotaReservation quota;
    uint64_t posted_ns{0};
    uint64_t deadline_ns{0};
    // F6c: the deadline above came from Request::deadline_ns (it was earlier
    // than posted + slice_timeout), so the fence is executing the request
    // deadline rather than a WR budget overrun.
    bool deadline_from_request{false};

    // ---- W3 pooled ownership (design §5.1) --------------------------------
    // nullptr means the W2 legacy path: nothing below is touched, and the
    // member-return code never runs (D-2 mode gate).
    std::shared_ptr<SendJettyPool> pool;
    // Handed over exactly once to returnOnce()/retireFaulted() from
    // onOwners(). A lease still valid at destruction is a responsibility leak
    // and the pool quarantines the member (diagnostic, not a release path).
    SliceJettyLease lease;
    // Identity of the leased member for the lane-scoped drain query. The lease
    // itself is handed over on the finalize path, so the lane is snapshotted
    // here while the lease is still valid.
    PoolLaneKey pooled_lane{};
    // S1-1: immutable identity snapshot of the leased member, saved before
    // the record is published. The timeout scan uses it to start the
    // two-phase retirement (beginAsyncRetire) without touching the lease,
    // which the completion path may hand over concurrently.
    PooledLeaseIdentity pooled_identity{};
    // Context incarnation of the leased member. The lane ledger spans all
    // Contexts, so pooled_lane.lane_generation alone is ambiguous (INV-ID-3).
    uint64_t context_incarnation{0};
    size_t credit_jfc_index{0};
    uint64_t credit_token{0};
    // The claim anchor: snapshotted before the lease, compared after it, and
    // written into core.fault_epoch so business evidence is generation-mapped
    // (design §5.1/§10.4).
    uint64_t fault_epoch_snapshot{0};
    // True while this record owns one task-level K slot (D-6).
    bool attempt_slot_held{false};
    // C04: the path-registry load charge this WR holds. Move-only and released
    // on destruction, i.e. at the same point as the quota release in
    // onOwners(). Invalid on RC / unpooled RM, where PathLoadLedger is used.
    UbPathLoadCharge path_charge;
};

UbWorkers::UbWorkers(std::shared_ptr<UrmaAdapter> adapter,
                     std::vector<UbContextPtr> contexts,
                     std::shared_ptr<Topology> local_topology,
                     SegmentManager* segment_manager, UbBufferManager* buffers,
                     RailMonitor* rail_monitor, QuotaManager* quota,
                     UbParams params, EndpointResolver endpoint_resolver,
                     EndpointRetirer endpoint_retirer,
                     LocalDeviceFailureHandler local_device_failure_handler,
                     ProbeLinkManager* probe_manager,
                     std::vector<ProbeJfcSlot> probe_jfcs,
                     std::shared_ptr<TombstoneTable> tombstones,
                     const ProbeTopology* probe_topology,
                     std::shared_ptr<ControlExecutor> control_executor,
                     std::shared_ptr<UbPathRegistry> path_registry,
                     EndpointResolver cached_resolver,
                     std::shared_ptr<AsyncColdResolveScheduler> cold_resolver)
    : adapter_(std::move(adapter)),
      contexts_(std::move(contexts)),
      local_topology_(std::move(local_topology)),
      segment_manager_(segment_manager),
      buffers_(buffers),
      rail_monitor_(rail_monitor),
      quota_(quota),
      params_(std::move(params)),
      endpoint_resolver_(std::move(endpoint_resolver)),
      endpoint_retirer_(std::move(endpoint_retirer)),
      local_device_failure_handler_(std::move(local_device_failure_handler)),
      probe_manager_(probe_manager),
      probe_topology_(probe_topology),
      param_error_edges_(
          params_.probe.adjacency_policy.param_error_invalidate_threshold),
      local_access_error_edges_(params_.probe.failure_threshold),
      tombstones_(std::move(tombstones)),
      control_executor_(std::move(control_executor)),
      path_registry_(std::move(path_registry)),
      cached_endpoint_resolver_(std::move(cached_resolver)),
      cold_resolver_(std::move(cold_resolver)) {
    gate_ctx_.retry_timeout_write = params_.retry_timeout_write;
    for (const auto& context : contexts_) {
        if (!context) continue;
        context_by_topology_id_[context->topologyId()] = context;
        auto drain = context->drainController();
        for (const auto& jfc : context->jfcs()) {
            if (jfc) {
                business_slots_.push_back(BusinessSlot{jfc, context, drain});
            }
        }
    }
    for (auto& slot : probe_jfcs) {
        if (!slot.jfc) continue;
        auto context = context_by_topology_id_.find(slot.local_nic);
        if (context == context_by_topology_id_.end() || !context->second) {
            LOG(WARNING) << "UB probe JFC for local NIC " << slot.local_nic
                         << " has no matching context; its completions will "
                            "not be polled";
            continue;
        }
        probe_slots_.push_back(ProbeSlot{std::move(slot.jfc), context->second});
    }
}

UbWorkers::~UbWorkers() { (void)stop(); }

thread_local bool UbWorkers::fail_probe_poller_start_for_test_ = false;

Status UbWorkers::start() {
    bool expected = false;
    if (!accepting_.compare_exchange_strong(expected, true,
                                            std::memory_order_acq_rel)) {
        return Status::InvalidArgument("UB workers already started" LOC_MARK);
    }
    if (!adapter_ || contexts_.empty() || business_slots_.empty() ||
        !segment_manager_ || !buffers_ || !rail_monitor_ || !quota_ ||
        !endpoint_resolver_ || params_.worker_count == 0 ||
        params_.poller_count == 0) {
        accepting_.store(false, std::memory_order_release);
        return Status::InvalidArgument(
            "UB workers have incomplete dependencies" LOC_MARK);
    }

    for (const auto& context : contexts_) {
        if (context && context->pooledSendPool()) {
            context->pooledSendPool()->setAvailabilityCallback(
                [this] { notePoolAvailable(); });
        }
    }
    // F6a: the poller only discovers and enqueues deadline fences. A refused
    // thread degrades to the inline path instead of failing the transport.
    posting_.store(true, std::memory_order_release);
    polling_.store(true, std::memory_order_release);
    timeout_scans_enabled_.store(true, std::memory_order_release);
    try {
        startControlExecutor();
        posting_threads_.reserve(params_.worker_count);
        for (uint32_t i = 0; i < params_.worker_count; ++i) {
            posting_threads_.emplace_back(&UbWorkers::postingLoop, this, i);
        }
        const size_t poller_count =
            std::min<size_t>(params_.poller_count, business_slots_.size());
        polling_threads_.reserve(poller_count);
        for (size_t i = 0; i < poller_count; ++i) {
            polling_threads_.emplace_back(&UbWorkers::pollingLoop, this, i);
        }
        if (!probe_slots_.empty()) {
            if (std::exchange(fail_probe_poller_start_for_test_, false)) {
                throw std::system_error(std::make_error_code(
                    std::errc::resource_unavailable_try_again));
            }
            probe_polling_thread_ =
                std::thread(&UbWorkers::probePollingLoop, this);
        }
        LOG(INFO) << "UB pollers started: business_pollers=" << poller_count
                  << " probe_pollers=" << (probe_slots_.empty() ? 0 : 1)
                  << " business_jfcs=" << business_slots_.size()
                  << " probe_jfcs=" << probe_slots_.size();
    } catch (const std::exception& error) {
        accepting_.store(false, std::memory_order_release);
        posting_.store(false, std::memory_order_release);
        stopPolling();
        timeout_scans_enabled_.store(false, std::memory_order_release);
        queue_cv_.notify_all();
        for (auto& thread : posting_threads_) {
            if (thread.joinable()) thread.join();
        }
        for (auto& thread : polling_threads_) {
            if (thread.joinable()) thread.join();
        }
        if (probe_polling_thread_.joinable()) probe_polling_thread_.join();
        posting_threads_.clear();
        polling_threads_.clear();
        stopControlExecutor();
        for (const auto& context : contexts_) {
            if (context && context->pooledSendPool()) {
                context->pooledSendPool()->setAvailabilityCallback({});
            }
        }
        return Status::InternalError(std::string("Cannot start UB workers: ") +
                                     error.what() + LOC_MARK);
    }
    return Status::OK();
}

Status UbWorkers::stop() {
    const auto stop_deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(params_.jetty_pool.stop_timeout_ms);
    const auto remaining_stop_ms = [&] {
        const auto now = std::chrono::steady_clock::now();
        if (now >= stop_deadline) return uint32_t{0};
        return static_cast<uint32_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                stop_deadline - now)
                .count());
    };
    for (const auto& context : contexts_) {
        if (context && context->pooledSendPool()) {
            context->pooledSendPool()->setAvailabilityCallback({});
        }
    }
    accepting_.store(false, std::memory_order_release);
    // Fence retry enqueue before draining the queues. A completion racing
    // with shutdown will turn its retry-pending slice into CANCELED instead of
    // leaving a new queue entry behind the drain pass.
    posting_.store(false, std::memory_order_release);
    timeout_scans_enabled_.store(false, std::memory_order_release);
    queue_cv_.notify_all();
    // No new probe may be posted once the posting side is closed (design
    // §11.4). Timeout scans continue until the scheduler is joined below.
    if (probe_manager_ != nullptr) probe_manager_->stopPosting();

    std::vector<PendingSlice> abandoned;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        for (auto& queue : queues_) {
            while (!queue.empty()) {
                abandoned.push_back(std::move(queue.front()));
                queue.pop_front();
            }
        }
        queued_ = 0;
        queued_hint_.store(0, std::memory_order_release);
        // Nothing may stay parked across a stop: every deferred slice is pulled
        // out and canceled below, so a parked item can never outlive the
        // posting threads that would have reflowed it (design §11.2).
        while (defer_.drainAll(abandoned, params_.defer_reflow_batch) != 0) {
        }
    }
    for (auto& pending : abandoned) {
        if (pending.slice) pending.slice->requestCancellation();
    }

    for (auto& thread : posting_threads_) {
        if (thread.joinable()) thread.join();
    }
    posting_threads_.clear();

    // Pool stop ordering (design §11.2): beginStop() runs after the posting
    // threads are joined, so no new lease can appear, but *before* the business
    // quiesce below, which still settles in-flight records through
    // returnOnce()/retireFaulted(). A stopping pool turns every later return
    // into a retirement, which is exactly the wanted shutdown semantic.
    for (const auto& context : contexts_) {
        if (!context) continue;
        if (auto pool = context->pooledSendPool()) pool->beginStop();
    }

    // Wait for a timeout scan that began before the flag change. scanTimeouts
    // rechecks under this mutex, so no new endpoint can enter the drain set
    // after this barrier and escape the shutdown snapshot.
    {
        std::lock_guard<std::mutex> lock(endpoint_drain_mutex_);
    }
    // S1-2: the pooled registration section of scanTimeouts() is covered by
    // its own short lock; take it as the same shutdown barrier so no
    // beginAsyncRetire registration can appear behind this point.
    {
        std::lock_guard<std::mutex> lock(pooled_retire_mutex_);
    }
    // F6a/F6a2: scans are disabled and the barrier above proves no scan is in
    // its claim section any more, so every job that can still touch a native
    // endpoint is already queued. Let them finish before this function starts
    // its own shutdown fences, then retire the executor.
    if (params_.jetty_pool.enable) {
        std::unique_lock<std::mutex> lock(control_jobs_mutex_);
        if (!control_jobs_cv_.wait_for(
                lock, std::chrono::milliseconds(remaining_stop_ms()),
                [this] { return control_jobs_pending_ == 0; })) {
            return Status::TooManyRequests(
                "pooled stop awaits control jobs; dependencies retained");
        }
    } else {
        drainPendingControlJobs();
    }
    stopControlExecutor();

    // Snapshot all native work after posting threads have joined; no new WR
    // can cross the adapter boundary beyond this point. Quiesce each endpoint
    // before stopping pollers. A failed fence leaves pollers, tokens, native
    // segments, quota, and endpoints intact so uninstall can be retried
    // safely; fixed sleeps are never treated as proof that DMA stopped.
    std::vector<std::shared_ptr<BusinessRecord>> still_inflight;
    std::vector<std::shared_ptr<UbEndpoint>> endpoints_to_fence;
    // W3 D-14/W3-IN-10: a pooled record's WR rode a leased member, so its
    // fence target is that member's Jetty. Fencing the endpoint instead would
    // prove nothing about the WR that is actually outstanding.
    std::vector<std::pair<JettyPtr, int>> pooled_jetties_to_fence;
    {
        std::lock_guard<std::mutex> lock(records_mutex_);
        still_inflight.reserve(records_.size());
        for (const auto& [_, record] : records_) {
            still_inflight.push_back(record);
            if (!record) continue;
            if (record->pool && record->pool->asyncRetireAvailable()) continue;
            if (record->pool && record->lease.valid()) {
                const auto member = record->lease.member();
                if (member && member->jetty) {
                    pooled_jetties_to_fence.emplace_back(
                        member->jetty, record->core.path.local_nic);
                }
                continue;
            }
            if (record->endpoint) {
                endpoints_to_fence.push_back(record->endpoint);
            }
        }
        for (const auto& [_, endpoint] : draining_endpoints_) {
            if (endpoint) endpoints_to_fence.push_back(endpoint);
        }
    }
    for (const auto& record : still_inflight) {
        if (record && record->pending.slice) {
            record->pending.slice->requestCancellation();
        }
    }

    Status fence_error = Status::OK();
    std::unordered_set<UbEndpoint*> fenced;
    for (const auto& endpoint : endpoints_to_fence) {
        if (!endpoint || !fenced.insert(endpoint.get()).second) {
            continue;
        }
        std::vector<Completion> drained;
        auto status = endpoint->quiesce(params_.slice_timeout_ms, drained);
        for (const auto& completion : drained) {
            dispatchCompletion(completion, endpoint->key().local_topology_id);
        }
        if (!status.ok()) {
            rememberEndpointDrain(endpoint);
            if (fence_error.ok()) fence_error = status;
            continue;
        }
        forgetEndpointDrain(endpoint);
        if (endpoint_retirer_) endpoint_retirer_(endpoint);
    }
    if (!fence_error.ok()) {
        return fence_error;
    }
    // Production pooled RM drains through the existing controller while
    // Poll, gates and worker callbacks are still live.
    for (const auto& record : still_inflight) {
        if (!record || !record->pool || !record->pool->asyncRetireAvailable())
            continue;
        (void)gate::onTimeout(record->core);
        registerPooledTimeoutRetire(record);
    }
    for (const auto& context : contexts_) {
        if (context && context->pooledSendPool() &&
            context->pooledSendPool()->asyncRetireAvailable()) {
            CHECK_STATUS(
                params_.jetty_pool.enable
                    ? context->pooledSendPool()->drainIdle(remaining_stop_ms())
                    : context->pooledSendPool()->drainIdle());
        }
    }
    // Pooled fences run after the endpoint fences and before the pollers stop.
    // A failed fence means responsibility is unproven, so the member must NOT
    // be deleted: every record keeps its lease, and the failure is reported so
    // uninstall can be retried (same contract as the endpoint fence above, and
    // the same reason the bottom-out below is not reached in that case).
    for (const auto& [jetty, local_nic] : pooled_jetties_to_fence) {
        std::vector<Completion> drained;
        auto status =
            adapter_->quiesceJetty(jetty, params_.slice_timeout_ms, drained);
        for (const auto& completion : drained) {
            dispatchCompletion(completion, local_nic);
        }
        if (!status.ok()) {
            LOG_EVERY_N(WARNING, 100)
                << "Cannot establish the pooled UB shutdown fence: "
                << status.ToString();
            if (fence_error.ok()) fence_error = status;
        }
    }
    if (!fence_error.ok()) {
        // Deliberately before the probe drain, the poller join and the
        // onUnposted bottom-out: the records still own their leases, so no
        // member is retired on unproven evidence.
        return fence_error;
    }
    {
        std::lock_guard<std::mutex> lock(records_mutex_);
        if (!draining_endpoints_.empty()) {
            return Status::InternalError(
                "UB endpoint drain set changed during shutdown" LOC_MARK);
        }
    }

    // Business quiesce is complete and the pollers are still running: join the
    // probe scheduler, let outstanding probe completions settle, and hand off
    // whatever remains (design §9.6/§11.4). The scheduler is joined before the
    // pollers stop so no timeout scan or interface-2 report can race them.
    if (probe_manager_ != nullptr) {
        const auto drained = probe_manager_->drainBeforePollStop(0);
        if (!drained.drained) {
            LOG(WARNING) << "UB probe shutdown handed off " << drained.unproven
                         << " unproven probe record(s) after draining "
                         << drained.settled;
        }
    }

    // Successful endpoint fences prove that any token still missing from the
    // JFC can no longer touch memory. Let pollers consume already-queued CRs,
    // then stop them and safely resolve any provider-lost token.
    if (!still_inflight.empty()) {
        std::unique_lock<std::mutex> lock(records_mutex_);
        (void)inflight_cv_.wait_for(lock, std::chrono::milliseconds(100),
                                    [this] { return records_.empty(); });
    }
    stopPolling();
    for (auto& thread : polling_threads_) {
        if (thread.joinable()) thread.join();
    }
    polling_threads_.clear();
    if (probe_polling_thread_.joinable()) probe_polling_thread_.join();

    still_inflight.clear();
    {
        std::lock_guard<std::mutex> lock(records_mutex_);
        for (auto& [_, record] : records_) {
            still_inflight.push_back(std::move(record));
        }
        records_.clear();
        pooled_lane_refs_.clear();
    }
    for (const auto& record : still_inflight) {
        // The bottom-out shares every claim bit with the CQE and timeout exits:
        // if any of them already disposed of the record, this call only
        // supplies the missing settlement, so a double release is impossible
        // (design §6.9). In pooled mode this also settles the lease: an
        // unposted record finalizes, retires its member and releases its
        // credit exactly once.
        gate::onUnposted(record->core, RecordDropReason::kShutdown, *this,
                         gate_ctx_);
    }
    inflight_cv_.notify_all();

    // Idle members are deleted only after the pollers are joined: an idle
    // member's JFC may still have marker/flush completions to consume
    // (design §11.2, RK6). Quarantined members are retried last; a delete that
    // still fails stays quarantined and keeps its budget.
    Status pool_error = Status::OK();
    for (const auto& context : contexts_) {
        if (!context) continue;
        auto pool = context->pooledSendPool();
        if (!pool) continue;
        const Status drained = params_.jetty_pool.enable
                                   ? pool->drainIdle(remaining_stop_ms())
                                   : pool->drainIdle();
        // Timeout may leave a pinned shutdown task inside the provider or
        // waiting for the pump. Preserve workers and the entire parent graph
        // until that same task finishes; do not dispatch/close underneath it.
        if (!drained.ok()) return drained;
        // A non-zero count means a native
        // handle, its budget hold or a live lease survived the shutdown
        // barrier; the caller must keep the ownership graph and retry instead
        // of closing the parent JFC under live members.
        const size_t unproven = pool->unprovenCount();
        if (unproven == 0) continue;
        LOG(ERROR) << "UB worker shutdown left " << unproven
                   << " unproven pooled send member(s)/lease(s); keeping the "
                      "ownership graph alive for a retry"
                   << LOC_MARK;
        if (pool_error.ok()) {
            pool_error = Status::InternalError(
                "UB worker shutdown could not prove every pooled send member "
                "destroyed" LOC_MARK);
        }
    }
    // Pool cleanup can fence a shared JFC after the pollers have joined.
    // Deliver its queued CQEs before the parent queues can be closed.
    std::vector<Completion> deferred;
    for (const auto& slot : business_slots_) {
        const auto handle = slot.jfc ? slot.jfc->handle() : nullptr;
        if (!handle) continue;
        while (handle->takeDeferredCompletions(64, deferred) != 0) {
            for (const auto& completion : deferred) {
                dispatchCompletion(completion, slot.context->topologyId(),
                                   slot.jfc->index());
            }
            deferred.clear();
        }
    }
    for (const auto& slot : probe_slots_) {
        while (slot.jfc->takeDeferredCompletions(64, deferred) != 0) {
            for (const auto& completion : deferred) {
                dispatchCompletion(completion, slot.context->topologyId());
            }
            deferred.clear();
        }
    }
    return pool_error;
}

Status UbWorkers::submit(const UbTask::Ptr& task, uint64_t device_mask) {
    if (!task) {
        return Status::InvalidArgument("Cannot submit a null UB task" LOC_MARK);
    }
    return submitBatch({task}, device_mask);
}

thread_local bool UbWorkers::fail_second_enqueue_for_test_ = false;

Status UbWorkers::submitBatch(const std::vector<UbTask::Ptr>& tasks,
                              uint64_t device_mask) {
    const bool trace_clocks = ubTaskTraceClocksEnabled();
    const uint64_t submit_started_ns = trace_clocks ? steadyNowNs() : 0;
    const bool fail_second_enqueue =
        std::exchange(fail_second_enqueue_for_test_, false);
    if (!accepting_.load(std::memory_order_acquire)) {
        return Status::InvalidArgument(
            "UB workers are not accepting work" LOC_MARK);
    }

    // ---- Phase 1: validate the whole batch before any slice state changes ---
    // yuanhao-1113 introduced the batch entry point; tent_merge's W3a rule is
    // that every verdict which can reject the work is taken *before*
    // markQueued(), because kQueued has no unmark path. Running the structural
    // checks for the entire batch first preserves that rule for a batch: a
    // null, duplicated or unsealed task can never leave an earlier task of the
    // same batch half-submitted.
    std::unordered_set<const UbTask*> unique_tasks;
    for (const auto& task : tasks) {
        if (!task) {
            return Status::InvalidArgument(
                "Cannot submit a null UB task" LOC_MARK);
        }
        if (!unique_tasks.insert(task.get()).second) {
            return Status::InvalidArgument(
                "Cannot submit the same UB task twice in one batch" LOC_MARK);
        }
        if (!task->snapshot().sealed) {
            return Status::InvalidArgument(
                "UB task must be sealed before submission" LOC_MARK);
        }
    }

    // ---- Phase 2: one capacity verdict for the batch, then mark and insert --
    // `need` counts only slices that can actually be queued: a slice that is
    // already terminal or canceled must not inflate the estimate, or a
    // cancellation storm would backpressure healthy submissions. Parked slices
    // count against the same budget: a slice waiting for a lease is just as
    // much queued work as one waiting for a lane.
    size_t need = 0;
    for (const auto& task : tasks) {
        for (const auto& slice : task->slices()) {
            if (slice && slice->queuedEligible()) ++need;
        }
    }

    uint64_t queue_locked_ns = 0;
    bool stopped_during_submit = false;
    bool budget_exhausted = false;
    bool enqueue_failed = false;
    size_t marked_count = 0;
    size_t inserted_count = 0;
    std::array<size_t, PRIO_LOW + 1> inserted_counts{};
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        queue_locked_ns = trace_clocks ? steadyNowNs() : 0;
        if (!accepting_.load(std::memory_order_relaxed)) {
            stopped_during_submit = true;
        } else if (!businessQueueAdmits(
                       params_.queue_budget, static_cast<uint64_t>(queued_),
                       static_cast<uint64_t>(defer_.parkedTotal()),
                       static_cast<uint64_t>(need))) {
            budget_exhausted = true;
        } else {
            try {
                for (const auto& task : tasks) {
                    const int priority = std::clamp(task->request().priority,
                                                    static_cast<int>(PRIO_HIGH),
                                                    static_cast<int>(PRIO_LOW));
                    for (const auto& slice : task->slices()) {
                        if (!slice || !slice->markQueued()) continue;
                        ++marked_count;
                        if (fail_second_enqueue && inserted_count == 1) {
                            throw std::length_error(
                                "Injected UB enqueue failure");
                        }
                        PendingSlice entry{task,
                                           slice,
                                           device_mask,
                                           priority,
                                           task->request().target_id,
                                           task->request().opcode};
                        entry.submit_ns = steadyNowNs();
                        queues_[priority].push_back(std::move(entry));
                        ++inserted_counts[priority];
                        ++inserted_count;
                        ++queued_;
                    }
                }
            } catch (const std::bad_alloc&) {
                enqueue_failed = true;
            } catch (const std::length_error&) {
                enqueue_failed = true;
            }
            if (enqueue_failed) {
                // Roll the queues back to their pre-batch shape. The slices
                // stay marked kQueued because there is no unmark path, so the
                // whole batch is canceled below instead of left unqueueable.
                for (size_t priority = 0; priority < queues_.size();
                     ++priority) {
                    while (inserted_counts[priority] != 0) {
                        queues_[priority].pop_back();
                        --queued_;
                        --inserted_counts[priority];
                    }
                }
            }
            // Single write under queue_mutex_: the hint can never drift from
            // the authoritative count.
            queued_hint_.store(queued_, std::memory_order_release);
        }
    }
    if (enqueue_failed) {
        // A markQueued() failure or enqueue exception may occur after earlier
        // slices changed state. None of them are visible to posting workers;
        // cancel every task of the batch so no slice remains orphaned in
        // kQueued and the queue budget stays honest.
        for (const auto& task : tasks) {
            (void)task->requestCancellation();
        }
        queue_cv_.notify_all();
        return Status::InternalError(
            "Unable to enqueue UB task batch" LOC_MARK);
    }
    if (stopped_during_submit) {
        return Status::InvalidArgument(
            "UB workers stopped during submission" LOC_MARK);
    }
    // A short mark is NOT an error. `need` is sampled before the lock and a
    // concurrent cancellation can make a slice non-queueable in between; such a
    // slice is already terminal, so skipping it leaves nothing to do. Failing
    // here would return an error while the remaining slices are already in
    // queues_, i.e. the caller would see "rejected" for work that will run, and
    // a retry would submit the prefix twice.
    if (marked_count < need) {
        submit_partial_cancelled_.fetch_add(need - marked_count,
                                            std::memory_order_relaxed);
    }
    if (budget_exhausted) {
        // Backpressure, not an error: the caller may resubmit the whole batch
        // and no slice was touched.
        submit_backpressure_.fetch_add(1, std::memory_order_relaxed);
        return Status::TooManyRequests(
            "UB business queue budget exhausted" LOC_MARK);
    }
    submit_accepted_.fetch_add(1, std::memory_order_relaxed);
    if (trace_clocks) {
        const uint64_t finished_ns = steadyNowNs();
        for (const auto& task : tasks) {
            if (!task || !task->traceEnabled()) continue;
            for (const auto& slice : task->slices()) {
                if (slice)
                    slice->noteSubmitStages(submit_started_ns, queue_locked_ns,
                                            finished_ns);
            }
        }
    }
    if (need != 0) queue_cv_.notify_all();
    return Status::OK();
}

Status UbWorkers::cancel(const UbTask::Ptr& task) {
    if (!task) {
        return Status::InvalidArgument("Cannot cancel a null UB task" LOC_MARK);
    }
    (void)task->requestCancellation();
    // A canceled slice that is currently parked would otherwise keep its queue
    // budget until some unrelated release bumps its bucket. Bumping every
    // bucket makes the next reflow visit it: the reflow cancels it (it is
    // already terminal) and frees the budget (design §6.1).
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        for (size_t index = 0; index < kDeferReasonCount; ++index) {
            bumpLocked(static_cast<DeferReason>(index));
        }
    }
    queue_cv_.notify_all();
    return Status::OK();
}

size_t UbWorkers::queuedCount() const {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    return queued_;
}

size_t UbWorkers::parkedCount() const {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    return defer_.parkedTotal();
}

UbBusinessStatsSnapshot UbWorkers::businessStats() const {
    UbBusinessStatsSnapshot out;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        out.queue_depth = queued_;
        out.parked_depth = defer_.parkedTotal();
        for (size_t i = 0; i < kDeferReasonCount; ++i) {
            out.defer_pending[i] =
                defer_pending_[i].load(std::memory_order_relaxed);
            out.defer_epoch_wakeup[i] =
                defer_epoch_wakeup_[i].load(std::memory_order_relaxed);
        }
    }
    out.submit_backpressure =
        submit_backpressure_.load(std::memory_order_relaxed);
    out.submit_accepted = submit_accepted_.load(std::memory_order_relaxed);
    out.defer_reflow_repark =
        defer_reflow_repark_.load(std::memory_order_relaxed);
    out.defer_bucket_snapshot_retry =
        defer_bucket_snapshot_retry_.load(std::memory_order_relaxed);
    out.reflow_requeued = reflow_requeued_.load(std::memory_order_relaxed);
    out.reflow_cancelled = reflow_cancelled_.load(std::memory_order_relaxed);
    out.task_K_wait = task_K_wait_.load(std::memory_order_relaxed);
    out.pool_lease_attempts =
        pool_lease_attempts_.load(std::memory_order_relaxed);
    out.pool_lease_misses = pool_lease_misses_.load(std::memory_order_relaxed);
    out.pool_stop_rejections =
        pool_stop_rejections_.load(std::memory_order_relaxed);
    out.pool_hard_errors = pool_hard_errors_.load(std::memory_order_relaxed);
    out.business_param_error_invalid_edge = param_error_edges_.invalidations();
    out.business_deadline_timeouts =
        business_deadline_timeouts_.load(std::memory_order_relaxed);
    out.expired_in_queue = expired_in_queue_.load(std::memory_order_relaxed);
    out.expired_parked = expired_parked_.load(std::memory_order_relaxed);
    out.expired_pre_post = expired_pre_post_.load(std::memory_order_relaxed);
    out.expired_inflight = expired_inflight_.load(std::memory_order_relaxed);
    out.pooled_lane_ref_unmapped =
        pooled_lane_ref_unmapped_.load(std::memory_order_relaxed);
    out.eid_scope_denied = eid_scope_denied_.load(std::memory_order_relaxed);
    out.timeout_fence_submitted =
        timeout_fence_submitted_.load(std::memory_order_relaxed);
    // S1-2: pooled two-phase retirements started by the timeout scan and
    // stale-identity rejections.
    out.pooled_async_retire_submitted =
        pooled_async_retire_submitted_.load(std::memory_order_relaxed);
    out.pooled_async_retire_rejected =
        pooled_async_retire_rejected_.load(std::memory_order_relaxed);
    out.timeout_fence_rejected =
        timeout_fence_rejected_.load(std::memory_order_relaxed);
    out.device_retire_rejected =
        device_retire_rejected_.load(std::memory_order_relaxed);
    out.declared_candidates_total =
        declared_candidates_total_.load(std::memory_order_relaxed);
    out.declared_candidates_denied =
        declared_candidates_denied_.load(std::memory_order_relaxed);
    out.claim_rejected_stopping =
        claim_rejected_stopping_.load(std::memory_order_relaxed);
    out.claim_rejected_member =
        claim_rejected_member_.load(std::memory_order_relaxed);
    out.claim_rejected_generation =
        claim_rejected_generation_.load(std::memory_order_relaxed);
    out.claim_rejected_error_epoch =
        claim_rejected_error_epoch_.load(std::memory_order_relaxed);
    out.claim_disabled = claim_disabled_.load(std::memory_order_relaxed);
    out.claim_after_isolation =
        claim_after_isolation_.load(std::memory_order_relaxed);
    out.unknown_token_tombstoned =
        unknown_token_tombstoned_.load(std::memory_order_relaxed);
    out.post_on_isolated_path =
        post_on_isolated_path_.load(std::memory_order_relaxed);
    out.pooled_return = pooled_return_.load(std::memory_order_relaxed);
    out.pooled_retire = pooled_retire_.load(std::memory_order_relaxed);
    out.path_inflight_peak = path_load_.peakWrs();
    // Saturating: an imbalance below zero is a bookkeeping defect that must
    // surface as zero rather than as a huge unsigned value.
    const uint64_t published = path_load_.publishedTotal();
    const uint64_t finalized = path_load_.finalizedTotal();
    out.path_load_imbalance = finalized > published ? 0 : published - finalized;
    // Pool-side double returns are the external counterpart of the gate's
    // one_shot_violations: both must stay at zero.
    uint64_t double_returns = 0;
    for (const auto& context : contexts_) {
        if (!context) continue;
        const auto pool = context->pooledSendPool();
        if (!pool) continue;
        double_returns += pool->stats().double_returns;
    }
    out.pool_return_double = double_returns;
    return out;
}

size_t UbWorkers::inflightCount() const {
    std::lock_guard<std::mutex> lock(records_mutex_);
    return records_.size();
}

bool UbWorkers::withinIdleSpin(uint64_t now_ns, uint64_t last_ns,
                               uint32_t window_us) const {
    if (window_us == 0 || last_ns == 0) return false;
    // last_ns may be published by another thread after now_ns was sampled.
    if (last_ns >= now_ns) return true;
    return now_ns - last_ns < static_cast<uint64_t>(window_us) * 1000ULL;
}

void UbWorkers::spinForPending() {
    if (params_.post_idle_spin_us == 0) return;
    if (queued_hint_.load(std::memory_order_acquire) != 0) return;
    bool expected = false;
    if (!post_spinner_active_.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel)) {
        return;
    }
    // Spin only while the previous post is recent. The caller always falls
    // through to the locked condition-variable wait, which rechecks the
    // queues, so leaving the spin early or late can never lose a wakeup.
    while (posting_.load(std::memory_order_acquire) &&
           queued_hint_.load(std::memory_order_acquire) == 0 &&
           withinIdleSpin(steadyNowNs(),
                          last_post_ns_.load(std::memory_order_relaxed),
                          params_.post_idle_spin_us)) {
        cpuRelax();
    }
    post_spinner_active_.store(false, std::memory_order_release);
}

UbWorkers::PopResult UbWorkers::popPending(PendingSlice& pending) {
    // Idle spin runs before the lock: it only shortens the handoff of a
    // pending queue, never replaces the locked predicate below.
    spinForPending();
    std::unique_lock<std::mutex> lock(queue_mutex_);
    // The wait is bounded by one millisecond instead of the W2 fixed 50us sleep
    // (design §7.4). Two things need it: a timed defer (a device in recovery
    // cooldown) has no release site that could bump a bucket, and a PLM health
    // transition may land without the scheduler being the bumper. The bound is
    // idle-only: as soon as any queue item or actionable parked item exists the
    // wait returns immediately.
    (void)queue_cv_.wait_for(lock, std::chrono::milliseconds(1), [this] {
        if (!posting_.load(std::memory_order_acquire)) return true;
        for (const auto& queue : queues_) {
            if (!queue.empty()) return true;
        }
        return defer_.hasActionable(steadyNowNs());
    });
    if (!posting_.load(std::memory_order_acquire)) return PopResult::kStopped;
    // F9.1: kReflow used to be reachable only when every queue was empty, so a
    // steady ready-queue supply starved parked items forever. Force one bounded
    // reflow opportunity per gap. Nothing is popped here yet, so the ready item
    // is only re-queued by the reflow pass: no work is lost, only one pop's
    // worth of latency is yielded every `defer_reflow_max_gap_ms`.
    const uint64_t reflow_gap_ns =
        static_cast<uint64_t>(params_.defer_reflow_max_gap_ms) * 1'000'000ULL;
    if (reflow_gap_ns != 0 && defer_.hasDirty()) {
        const uint64_t now = steadyNowNs();
        uint64_t last = last_reflow_ns_.load(std::memory_order_relaxed);
        if (now - last >= reflow_gap_ns &&
            last_reflow_ns_.compare_exchange_strong(
                last, now, std::memory_order_acq_rel)) {
            return PopResult::kReflow;
        }
    }
    for (auto& queue : queues_) {
        if (!queue.empty()) {
            pending = std::move(queue.front());
            queue.pop_front();
            if (queued_ != 0) --queued_;
            // Single write under queue_mutex_: the hint can never drift.
            queued_hint_.store(queued_, std::memory_order_relaxed);
            return PopResult::kPending;
        }
    }
    // Nothing runnable in the queue: hand the loop back so it can reflow the
    // stale/timed-out parked items. This replaces the W2 blind requeue.
    return PopResult::kReflow;
}

void UbWorkers::postingLoop(size_t worker_index) {
    while (posting_.load(std::memory_order_acquire)) {
        PendingSlice pending;
        switch (popPending(pending)) {
            case PopResult::kStopped:
                return;
            case PopResult::kReflow:
                (void)reflowDeferred();
                continue;
            case PopResult::kPending:
                // An empty `pending` means "woke up, nothing to do"; treating
                // it as work would dereference a null slice below.
                if (pending.slice) processPending(pending, worker_index);
                continue;
        }
    }
}

void UbWorkers::bumpLocked(DeferReason reason) { defer_.bump(reason); }

size_t UbWorkers::reflowDeferred() {
    std::vector<PendingSlice> ready;
    size_t drained = 0;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        std::array<uint64_t, kDeferReasonCount> wakeups{};
        drained = defer_.drainDirty(ready, params_.defer_reflow_batch,
                                    steadyNowNs(), &wakeups);
        for (size_t i = 0; i < kDeferReasonCount; ++i) {
            if (wakeups[i] != 0) {
                defer_epoch_wakeup_[i].fetch_add(wakeups[i],
                                                 std::memory_order_relaxed);
            }
        }
        const uint64_t reflow_now = steadyNowNs();
        for (auto& item : ready) {
            // F6c stage 2: waking up because the request deadline passed means
            // "cancel", never "requeue".
            if (requestExpired(item, reflow_now)) {
                expirePending(item, expired_parked_);
                continue;
            }
            // requeueAfterDefer(), not markQueued(): a slice deferred before
            // beginAttempt() is still kQueued and markQueued() would refuse it,
            // which used to cancel a healthy slice on every reflow (W3 review
            // B1).
            if (!posting_.load(std::memory_order_relaxed) || !item.slice ||
                item.slice->cancellationRequested() ||
                !item.slice->requeueAfterDefer()) {
                if (item.slice) item.slice->requestCancellation();
                reflow_cancelled_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            queues_[std::clamp(item.priority, static_cast<int>(PRIO_HIGH),
                               static_cast<int>(PRIO_LOW))]
                .push_back(std::move(item));
            ++queued_;
            queued_hint_.store(queued_, std::memory_order_release);
            reflow_requeued_.fetch_add(1, std::memory_order_relaxed);
        }
    }
    if (drained != 0) queue_cv_.notify_all();
    return drained;
}

void UbWorkers::pollingLoop(size_t poller_index) {
    // Business JFCs alone share the configured business poller budget.
#if defined(__linux__)
    // The default 50us timer slack would stretch the 20us idle sleep below
    // to as much as 70us of completion latency (yuanhao-1113).
    (void)prctl(PR_SET_TIMERSLACK, 1UL, 0UL, 0UL, 0UL);
#endif
    const size_t poller_count = std::max<size_t>(
        1, std::min<size_t>(params_.poller_count, business_slots_.size()));
    uint64_t last_timeout_scan = 0;
    // Idle-spin anchor for this poller (yuanhao-1113): the 20us sleep below is
    // the fallback only when neither a completion landed nor a post is recent.
    uint64_t last_progress_ns = 0;
    std::vector<Completion> completions;
    PollStats poll_stats;
    poll_stats.enabled = mooncake::logging::HiFreqLogSampleRate() > 0 &&
                         mooncake::logging::ShouldLog(google::INFO);
    poll_stats.trace_clocks = ubTaskTraceClocksEnabled();
    uint64_t last_stats_ns = 0;
    while (polling_.load(std::memory_order_acquire)) {
        bool progressed = false;
        // Shared-mode probe tokens still dispatch through these business JFCs.
        for (size_t index = poller_index; index < business_slots_.size();
             index += poller_count) {
            progressed =
                pollBusinessSlot(index, completions, poll_stats) || progressed;
        }
        const uint64_t now = steadyNowNs();
        if (timeout_scans_enabled_.load(std::memory_order_acquire) &&
            now - last_timeout_scan >= 1'000'000ULL) {
            scanTimeouts();
            last_timeout_scan = now;
        }
        logBusinessSummary(now);
        logPollStats(poll_stats, "business", poller_index, now, last_stats_ns);
        if (progressed) {
            last_progress_ns = now;
            continue;
        }
        // Keep polling while a post or completion is recent so a sparse
        // foreground transfer does not wait out a sleep after its WR lands.
        const uint64_t last_activity_ns = std::max(
            last_progress_ns, last_post_ns_.load(std::memory_order_relaxed));
        if (withinIdleSpin(now, last_activity_ns, params_.poll_idle_spin_us)) {
            cpuRelax();
            continue;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(20));
        if (poll_stats.enabled) ++poll_stats.idle_sleeps;
    }
}

void UbWorkers::stopPolling() {
    {
        // Publish the predicate under the wait mutex to avoid a lost stop
        // notification between the probe thread's predicate check and wait.
        std::lock_guard<std::mutex> lock(probe_poll_wait_mutex_);
        polling_.store(false, std::memory_order_release);
    }
    probe_poll_wait_cv_.notify_all();
}

uint32_t UbWorkers::probeIdleWaitUs() const {
    return probe_manager_ && probe_manager_->inflightCount() != 0 ? 20 : 1000;
}

void UbWorkers::probePollingLoop() {
#if defined(__linux__)
    (void)prctl(PR_SET_TIMERSLACK, 1UL, 0UL, 0UL, 0UL);
#endif
    std::vector<Completion> completions;
    PollStats poll_stats;
    poll_stats.enabled = mooncake::logging::HiFreqLogSampleRate() > 0 &&
                         mooncake::logging::ShouldLog(google::INFO);
    poll_stats.trace_clocks = ubTaskTraceClocksEnabled();
    uint64_t last_progress_ns = 0;
    uint64_t last_stats_ns = 0;
    while (polling_.load(std::memory_order_acquire)) {
        bool progressed = false;
        // One bounded batch (64 CQEs) per JFC per round. No completion is
        // dispatched with the wait mutex or a thread-management lock held.
        for (size_t index = 0; index < probe_slots_.size(); ++index) {
            if (!polling_.load(std::memory_order_acquire)) break;
            progressed =
                pollProbeSlot(index, completions, poll_stats) || progressed;
        }
        const uint64_t now = steadyNowNs();
        logPollStats(poll_stats, "probe", 0, now, last_stats_ns);
        if (progressed) {
            last_progress_ns = now;
            continue;
        }
        // Business posts must not extend this thread's spin window.
        if (withinIdleSpin(now, last_progress_ns, params_.poll_idle_spin_us)) {
            cpuRelax();
            continue;
        }
        const auto delay = std::chrono::microseconds(probeIdleWaitUs());
        std::unique_lock<std::mutex> lock(probe_poll_wait_mutex_);
        if (poll_stats.enabled) ++poll_stats.idle_sleeps;
        probe_poll_wait_cv_.wait_for(lock, delay, [this] {
            return !polling_.load(std::memory_order_acquire);
        });
    }
}

void UbWorkers::logPollStats(PollStats& stats, const char* role,
                             size_t poller_index, uint64_t now_ns,
                             uint64_t& last_stats_ns) {
    if (!stats.enabled || now_ns - last_stats_ns < 1'000'000'000ULL) return;
    if (last_stats_ns != 0) {
        MC_LOG_SAMPLED(INFO)
            << "ub_poller_stats role=" << role << " poller=" << poller_index
            << " business_jfcs=" << business_slots_.size()
            << " probe_jfcs=" << probe_slots_.size()
            << " poll_calls=" << stats.calls << " empty_polls=" << stats.empty
            << " completions=" << stats.completions
            << " poll_us=" << stats.elapsed_ns / 1000.0
            << " max_batch=" << stats.max_batch
            << " idle_sleeps=" << stats.idle_sleeps;
    }
    stats.calls = stats.empty = stats.completions = stats.elapsed_ns = 0;
    stats.max_batch = stats.idle_sleeps = 0;
    last_stats_ns = now_ns;
}

void UbWorkers::logBusinessSummary(uint64_t now_ns) {
    // One line every 5s, emitted by whichever poller wins the CAS. Only while
    // there is something to say, so an idle transport stays silent. This is the
    // production outlet for the W3 counters: without it the queue/defer/pool
    // numbers would only exist for tests.
    uint64_t last = last_business_log_ns_.load(std::memory_order_acquire);
    if (now_ns - last < 5'000'000'000ULL) return;
    if (!last_business_log_ns_.compare_exchange_strong(
            last, now_ns, std::memory_order_acq_rel)) {
        return;
    }
    const auto stats = businessStats();
    // Drain-chain summary (design §10.2). The controller owns the stage
    // counters; this is the periodic outlet that makes them observable without
    // a per-WR log line.
    DrainStats drain{};
    for (const auto& context : contexts_) {
        if (!context) continue;
        auto controller = context->drainController();
        if (!controller) continue;
        const DrainStats one = controller->stats();
        drain.drain_begin += one.drain_begin;
        drain.drain_begin_failed += one.drain_begin_failed;
        drain.drain_delete_ready += one.drain_delete_ready;
        drain.drain_timeout += one.drain_timeout;
        drain.drain_quarantined += one.drain_quarantined;
        drain.modify_error_ok += one.modify_error_ok;
        drain.modify_error_fail += one.modify_error_fail;
        drain.marker_flush_done += one.marker_flush_done;
        drain.marker_suspend_done += one.marker_suspend_done;
        drain.marker_dup += one.marker_dup;
        drain.marker_stale += one.marker_stale;
        drain.marker_before_error += one.marker_before_error;
        drain.entity_event_on_drain += one.entity_event_on_drain;
        drain.software_flush_calls += one.software_flush_calls;
        drain.software_flush_wrs += one.software_flush_wrs;
        drain.software_flush_unhandled += one.software_flush_unhandled;
        drain.drained_after_settle += one.drained_after_settle;
        drain.drain_pending += one.drain_pending;
        drain.drain_oldest_age_ms =
            std::max(drain.drain_oldest_age_ms, one.drain_oldest_age_ms);
        drain.async_drain_supported =
            drain.async_drain_supported && one.async_drain_supported;
        drain.async_drain_disabled += one.async_drain_disabled;
    }
    for (const auto& context : contexts_) {
        if (!context) continue;
        const auto pool = context->pooledSendPool();
        if (!pool) continue;
        const auto budget = pool->budgetSnapshot();
        if (!budget || budget->total_jetties == 0) continue;
        LOG(INFO) << "UB native budget: device_key=" << budget->device_key
                  << " configured=" << budget->configured_budget_jetties
                  << " reserve=" << budget->replacement_reserve_jetties
                  << " verified_limit=" << budget->verified_device_limit_jetties
                  << " total=" << budget->total_jetties
                  << " active=" << budget->active_jetties
                  << " creating=" << budget->creating_jetties
                  << " retiring=" << budget->retiring_jetties
                  << " quarantined=" << budget->quarantined_jetties
                  << " rejected=" << budget->rejected_reservations
                  << " leaked=" << budget->leaked_reservations;
    }
    if (stats.queue_depth == 0 && stats.parked_depth == 0 &&
        stats.pool_lease_attempts == 0 && drain.drain_begin == 0) {
        return;
    }
    uint64_t last_rail = last_rail_log_ns_.load(std::memory_order_acquire);
    if (now_ns - last_rail >= 30'000'000'000ULL &&
        last_rail_log_ns_.compare_exchange_strong(last_rail, now_ns,
                                                  std::memory_order_acq_rel) &&
        rail_monitor_ != nullptr) {
        for (const auto& rail : rail_monitor_->allStats(now_ns)) {
            LOG(INFO) << "UB rail business: local_topology_id="
                      << rail.key.local_topology_id
                      << " remote_device_id=" << rail.key.remote_device_id
                      << " remote_segment_id=" << rail.key.remote_segment_id
                      << " paused=" << (rail.paused ? 1 : 0)
                      << " ok=" << rail.successful_completions
                      << " err=" << rail.completion_errors
                      << " timeout=" << rail.timeouts
                      << " recoveries=" << rail.recoveries
                      << " rebuilds=" << rail.endpoint_rebuilds
                      << " pauses=" << rail.pauses << " ewma_lat_us="
                      << (rail.ewma_latency_ns < 0
                              ? -1.0
                              : rail.ewma_latency_ns / 1000.0)
                      << " ewma_bw_mbps="
                      << (rail.ewma_bandwidth_bytes_per_second < 0
                              ? -1.0
                              : rail.ewma_bandwidth_bytes_per_second * 8.0 /
                                    1e6);
        }
    }
    const auto gate = completionStats();
    LOG(INFO) << "UB business: queued=" << stats.queue_depth
              << " parked=" << stats.parked_depth
              << " submit_rejected=" << stats.submit_backpressure
              << " defer[k=" << stats.defer_pending[0]
              << ",quota=" << stats.defer_pending[1]
              << ",pool=" << stats.defer_pending[2]
              << ",path=" << stats.defer_pending[3]
              << "] wakeup[k=" << stats.defer_epoch_wakeup[0]
              << ",quota=" << stats.defer_epoch_wakeup[1]
              << ",pool=" << stats.defer_epoch_wakeup[2]
              << ",path=" << stats.defer_epoch_wakeup[3]
              << "] repark=" << stats.defer_reflow_repark
              << " k_wait=" << stats.task_K_wait
              << " lease{try=" << stats.pool_lease_attempts
              << ",miss=" << stats.pool_lease_misses
              << ",stopped=" << stats.pool_stop_rejections
              << ",hard=" << stats.pool_hard_errors
              << "} claim{stopping=" << stats.claim_rejected_stopping
              << ",member=" << stats.claim_rejected_member
              << ",gen=" << stats.claim_rejected_generation
              << ",epoch=" << stats.claim_rejected_error_epoch
              << ",disabled=" << stats.claim_disabled
              << ",isolated=" << stats.claim_after_isolation << "}"
              << " post_isolated=" << stats.post_on_isolated_path
              << " param_invalid_edge="
              << stats.business_param_error_invalid_edge
              << " declared_candidates=" << stats.declared_candidates_total
              << "/" << stats.declared_candidates_denied
              << " retire=" << stats.pooled_retire
              << " deadline_timeout=" << stats.business_deadline_timeouts
              << " path_peak=" << stats.path_inflight_peak
              << " imbalance=" << stats.path_load_imbalance
              << " double_return=" << stats.pool_return_double
              << " unknown_tombstoned=" << stats.unknown_token_tombstoned
              << " drain{begin=" << drain.drain_begin
              << ",begin_failed=" << drain.drain_begin_failed
              << ",ready=" << drain.drain_delete_ready
              << ",pending=" << drain.drain_pending
              << ",oldest_ms=" << drain.drain_oldest_age_ms
              << ",timeout=" << drain.drain_timeout
              << ",quarantine=" << drain.drain_quarantined
              << ",modify_ok=" << drain.modify_error_ok
              << ",modify_fail=" << drain.modify_error_fail
              << ",marker=" << drain.marker_flush_done
              << ",marker_stale=" << drain.marker_stale
              << ",marker_dup=" << drain.marker_dup
              << ",marker_early=" << drain.marker_before_error
              << ",event_on_drain=" << drain.entity_event_on_drain
              << ",flush=" << drain.software_flush_calls
              << ",flush_wrs=" << drain.software_flush_wrs
              << ",flush_marker=" << drain.software_flush_unhandled
              << ",settled_late=" << drain.drained_after_settle
              << ",supported=" << (drain.async_drain_supported ? 1 : 0)
              << ",disabled=" << drain.async_drain_disabled << "}"
              << " gate{post_return=" << gate.gate_blocked_by_post_return
              << ",cqe=" << gate.gate_blocked_by_cqe
              << ",responsibility=" << gate.gate_blocked_by_responsibility
              << ",refs=" << gate.gate_blocked_by_handler_refs
              << ",fault=" << gate.gate_blocked_by_fault
              << ",not_accepted=" << gate.gate_blocked_by_not_accepted
              << ",acceptance=" << gate.gate_blocked_by_acceptance << "}";
    if (probe_topology_ != nullptr) {
        const auto probe = probe_topology_->stats();
        LOG(INFO) << "UB probe topology: ports=" << probe.ports
                  << " edges=" << probe.edges
                  << " adjacency_allowed=" << probe.adjacency_allowed
                  << " adjacency_undeclared_peer="
                  << probe.adjacency_undeclared_peer
                  << " adjacency_undeclared_local="
                  << probe.adjacency_undeclared_local
                  << " adjacency_undeclared_remote="
                  << probe.adjacency_undeclared_remote
                  << " adjacency_peer_eid_unmatched="
                  << probe.adjacency_peer_eid_unmatched
                  << " adjacency_port_missing=" << probe.adjacency_port_missing
                  << " adjacency_peer_gate_blocked="
                  << probe.adjacency_peer_gate_blocked
                  << " adjacency_unverified_peer="
                  << probe.adjacency_unverified_peer;
    }
}

uint64_t UbWorkers::notePoll(PollStats& stats, uint64_t started_ns,
                             const std::vector<Completion>& completions) {
    const uint64_t returned_ns =
        stats.enabled || (!completions.empty() && stats.trace_clocks)
            ? steadyNowNs()
            : 0;
    if (stats.enabled) {
        ++stats.calls;
        if (completions.empty()) ++stats.empty;
        stats.completions += completions.size();
        stats.max_batch = std::max(stats.max_batch, completions.size());
        stats.elapsed_ns += returned_ns - started_ns;
    }
    return returned_ns;
}

bool UbWorkers::pollBusinessSlot(size_t slot_index,
                                 std::vector<Completion>& completions,
                                 PollStats& stats) {
    auto& slot = business_slots_[slot_index];
    completions.clear();
    const uint64_t started_ns = stats.enabled ? steadyNowNs() : 0;
    auto status = slot.jfc->poll(64, completions);
    const uint64_t cqe_seen_ns = notePoll(stats, started_ns, completions);
    if (!status.ok()) {
        if (slot.context) handleLocalDeviceFailure(slot.context);
        LOG_EVERY_N(WARNING, 1000)
            << "UB JFC poll failed: " << status.ToString();
        return false;
    }
    if (slot.context) {
        // Cleanup retries are native barriers too: keep them off the poller.
        enqueueDeviceRetire(slot.context);
        if (slot.context->recordPollSuccess(
                slot.jfc->index(),
                static_cast<uint64_t>(params_.endpoint_cooldown_ms) *
                    1'000'000ULL)) {
            LOG(INFO) << "Recovered UB device "
                      << slot.context->deviceInfo().topology_name
                      << " after endpoint retirement and an error-free JFC "
                         "cooldown";
            // F7: propagate the availability edge to the probe side. Without
            // it the paths DISABLED by onContextUnavailable() would stay
            // disabled forever, because probe recovery waits for a new graph
            // version that only a rebuild emits.
            if (probe_manager_ != nullptr) {
                const Status revived = probe_manager_->onContextAvailable(
                    slot.context->topologyId());
                if (!revived.ok()) {
                    LOG_EVERY_N(WARNING, 100)
                        << "UB probe context-available event was rejected: "
                        << revived.ToString();
                }
            }
        }
    }
    const int local_nic = slot.context ? slot.context->topologyId() : -1;
    const uint64_t jfc_index =
        slot.jfc ? static_cast<uint64_t>(slot.jfc->index()) : 0;
    for (const auto& completion : completions) {
        dispatchCompletion(completion, local_nic, jfc_index, cqe_seen_ns);
    }
    return !completions.empty();
}

bool UbWorkers::pollProbeSlot(size_t slot_index,
                              std::vector<Completion>& completions,
                              PollStats& stats) {
    auto& slot = probe_slots_[slot_index];
    completions.clear();
    const uint64_t started_ns = stats.enabled ? steadyNowNs() : 0;
    auto status = adapter_->pollWithDeferred(slot.jfc, 64, completions);
    const uint64_t cqe_seen_ns = notePoll(stats, started_ns, completions);
    if (!status.ok()) {
        // Probe JFC failures are treated exactly like business JFC failures
        // (design §11.1) and also disable the probe paths on that context.
        if (slot.context) handleLocalDeviceFailure(slot.context);
        LOG_EVERY_N(WARNING, 1000)
            << "UB probe JFC poll failed: " << status.ToString();
        return false;
    }
    if (slot.context) enqueueDeviceRetire(slot.context);
    // The probe JFC is provider-owned and not part of UbContext::jfcs(), so it
    // deliberately does not participate in the business JFC recovery epoch.
    const int local_nic = slot.context ? slot.context->topologyId() : -1;
    for (const auto& completion : completions) {
        dispatchCompletion(completion, local_nic, 0, cqe_seen_ns);
    }
    return !completions.empty();
}

bool UbWorkers::dispatchCompletion(const Completion& completion, int local_nic,
                                   uint64_t jfc_index, uint64_t cqe_seen_ns) {
    // Step 1: token 0 is reserved for a native marker / async event. W2 only
    // accounts for it: telling a marker from an AE needs the typed CR that
    // P0-B supplies, so the W4 classification hangs off this single call site
    // (IN-9: token 0 never reaches the business registry).
    if (completion.token == 0) {
        // W4 classification (design tent-ub-async-drain-design §4.3): a
        // token==0 record may be a provider entity marker owned by an
        // in-flight pooled drain. The controller claims it first; only an
        // unowned record falls through to the legacy accounting. The poller
        // performs one hash lookup and flag writes, never a provider call.
        const BusinessSlot* slot = nullptr;
        for (const auto& candidate : business_slots_) {
            if (candidate.jfc && candidate.jfc->index() == jfc_index &&
                candidate.context &&
                candidate.context->topologyId() == local_nic) {
                slot = &candidate;
                break;
            }
        }
        if (slot != nullptr && slot->drain != nullptr &&
            slot->drain->onEntityEvent(completion, jfc_index)) {
            return true;
        }
        // Classification is observation only here: a marker with no drain
        // owner still goes through the unknown-token path below (the controller
        // already counted an owned-but-unusable marker).
        EntityEventKind kind = EntityEventKind::kUnclassified;
        switch (adapter_ ? adapter_->classifyEntityMarker(completion)
                         : EntityMarkerKind::kNone) {
            case EntityMarkerKind::kFlushDone:
                kind = EntityEventKind::kMarkerFlushDone;
                break;
            case EntityMarkerKind::kSuspendDone:
                kind = EntityEventKind::kMarkerSuspendDone;
                break;
            case EntityMarkerKind::kNone:
                break;
        }
        EntityEvidence evidence;
        evidence.token = completion.token;
        evidence.jetty_id = completion.local_jetty_id;
        evidence.native_status = completion.native_status;
        evidence.completed_bytes = completion.completed_bytes;
        entity_events_.onEntityEvent(local_nic, EntityType::kJfc, jfc_index,
                                     kind, evidence);
        return false;
    }
    // Step 2: namespace first (probe design §11.2). A probe completion may
    // carry an error status that the business table would silently drop.
    if (probe_manager_ != nullptr && isProbeToken(completion.token)) {
        (void)probe_manager_->onProbeCompletion(completion);
        return true;
    }
    // Step 3: business registry. The handler reference brackets the settle
    // scope so the gate cannot dispose of the record while a poller still
    // touches reusable state (design §6.5).
    uint64_t locked_ns = 0;
    const bool trace_clocks = ubTaskTraceClocksEnabled();
    auto record =
        findRecord(completion.token, trace_clocks ? &locked_ns : nullptr);
    if (record) {
        if (trace_clocks && record->pending.task &&
            record->pending.task->traceEnabled()) {
            auto& slice = record->pending.slice;
            slice->noteCqeSeen(cqe_seen_ns != 0 ? cqe_seen_ns : locked_ns);
            slice->noteInflightLocked(locked_ns);
            // The gate keeps the record registered until owners settle.
            // Measure lookup completion, never move erase ahead of release.
            slice->noteInflightLookup(steadyNowNs());
        }
        // T-11 / G-04: the strict length check lives in makeWrFacts (it
        // flips a contradicting SUCCESS completion to kLengthMismatch); the
        // counter keeps the W3 D-15 observability seam so a broken provider
        // contract stays visible in the stats snapshot.
        gate::HandlerRef handler(record->core, *this, gate_ctx_);
        const WrFacts facts = makeWrFacts(completion, record.get());
        if (facts.outcome == CompletionOutcome::kLengthMismatch) {
            gate_ctx_.stats.completion_length_mismatch.fetch_add(
                1, std::memory_order_relaxed);
            LOG(WARNING)
                << "UB completion length mismatch: token=" << record->core.token
                << " completed_bytes=" << completion.completed_bytes
                << " requested=" << record->pending.slice->spec().length
                << "; failing the attempt closed and retiring the member";
        }
        gate::onRealCr(record->core, facts, *this, gate_ctx_);
        return true;
    }
    // Step 4: unknown / late / already disposed. Count it, report it, and keep
    // polling: one stray token never affects any other responsibility (IN-8).
    gate_ctx_.stats.unknown_token.fetch_add(1, std::memory_order_relaxed);
    // Attribute the token to a retired native entity when the tombstone table
    // still owns it. The entry proves the Jetty left service, so this is a
    // late completion of an unproven retirement, not a topology-wide fault.
    if (tombstones_ != nullptr && completion.local_jetty_id != 0) {
        const auto stone =
            tombstones_->lookup(EntityKind::kJetty, completion.local_jetty_id);
        if (stone.has_value()) {
            unknown_token_tombstoned_.fetch_add(1, std::memory_order_relaxed);
        }
    }
    EntityEvidence evidence;
    evidence.token = completion.token;
    evidence.jetty_id = completion.local_jetty_id;
    evidence.native_status = completion.native_status;
    evidence.completed_bytes = completion.completed_bytes;
    entity_events_.onEntityEvent(local_nic, EntityType::kJfc, jfc_index,
                                 EntityEventKind::kUnknownToken, evidence);
    return false;
}

void UbWorkers::enqueueRetry(const PendingSlice& pending) {
    if (!pending.slice) return;
    // Deliberately NOT subject to queue_budget: a retry is already
    // bounded by the slice's own bounded retry budget, and rejecting it here
    // would turn "the queue is momentarily full" into a transfer failure. The
    // budget exists for submit() backpressure (review minor).
    if (!posting_.load(std::memory_order_acquire) ||
        !pending.slice->markQueued()) {
        pending.slice->requestCancellation();
        return;
    }
    bool stopped = false;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (!posting_.load(std::memory_order_relaxed)) {
            stopped = true;
        } else {
            queues_[std::clamp(pending.priority, static_cast<int>(PRIO_HIGH),
                               static_cast<int>(PRIO_LOW))]
                .push_back(pending);
            ++queued_;
            queued_hint_.store(queued_, std::memory_order_release);
        }
    }
    if (stopped) {
        pending.slice->requestCancellation();
        return;
    }
    queue_cv_.notify_one();
}

UbWorkers::PendingSlice UbWorkers::withDeferralCount(
    const PendingSlice& pending) {
    PendingSlice parked = pending;
    // A slice that is parked again after a reflow means the wake-up source and
    // the admitted condition disagreed; count it (defer_reflow_repark).
    if (parked.deferrals > 0) {
        defer_reflow_repark_.fetch_add(1, std::memory_order_relaxed);
    }
    if (parked.deferrals != UINT32_MAX) ++parked.deferrals;
    return parked;
}

void UbWorkers::deferPending(const PendingSlice& pending, DeferReason reason,
                             uint64_t wait_epoch, uint64_t expire_ns) {
    if (!pending.slice) return;
    // F6c stage 2: a parked slice still owes its request deadline. Cap the wake
    // time (and give previously untimed defers a timer) so an expired request
    // is cancelled instead of being re-queued forever.
    const uint64_t request_deadline = requestDeadlineNs(pending);
    if (request_deadline != 0 &&
        (expire_ns == 0 || request_deadline < expire_ns)) {
        expire_ns = request_deadline;
    }
    // Diagnostics only (yuanhao-1113): a traced slice counts its deferrals so
    // the task trace can separate queue latency from device latency.
    if (pending.task && pending.task->traceEnabled()) {
        pending.slice->noteDeferred();
    }
    bool cancel = false;
    bool requeue = false;
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (!posting_.load(std::memory_order_relaxed) ||
            pending.slice->cancellationRequested()) {
            // Shutdown or cancellation while the attempt was being evaluated:
            // nothing may stay parked across a stop (design §8.3).
            cancel = true;
        } else if (!defer_.park(DeferRegistry<PendingSlice>::Item{
                       withDeferralCount(pending), reason, wait_epoch,
                       expire_ns})) {
            // The bucket advanced between "read epoch" and "park": re-queue
            // immediately instead of registering a wait that nobody will ever
            // wake (design §7.4, defer_bucket_snapshot_retry).
            defer_bucket_snapshot_retry_.fetch_add(1,
                                                   std::memory_order_relaxed);
            requeue = true;
        } else {
            defer_pending_[static_cast<size_t>(reason)].fetch_add(
                1, std::memory_order_relaxed);
        }
        if (requeue) {
            // Same state machine as the reflow above: the deferred slice may
            // still be kQueued (defer before beginAttempt), in which case it is
            // already admissible and must not be canceled.
            if (pending.slice->requeueAfterDefer()) {
                queues_[std::clamp(pending.priority,
                                   static_cast<int>(PRIO_HIGH),
                                   static_cast<int>(PRIO_LOW))]
                    .push_back(pending);
                ++queued_;
                queued_hint_.store(queued_, std::memory_order_release);
            } else {
                cancel = true;
            }
        }
    }
    if (cancel) pending.slice->requestCancellation();
    if (requeue) queue_cv_.notify_all();
}

Status UbWorkers::buildRoute(const PendingSlice& pending, Route& route) {
    mooncake::transfer_diag::Scope perf_scope_SD_TENT_ROUTE(
        PerfKey::SD_TENT_ROUTE);
    // Metadata sub-phase checkpoints for traced tasks: segment descriptor
    // resolved from cache -> buffer found -> metadata decoded -> remote
    // devices ordered.
    const bool traced = pending.task && pending.task->traceEnabled();
    uint64_t segment_cache_ns = 0;
    uint64_t find_buffer_ns = 0;
    uint64_t decode_metadata_ns = 0;
    uint64_t remote_order_ns = 0;
    auto status = segment_manager_->withCachedSegment(
        pending.target_id, route.pin, [&](SegmentDesc* segment) -> Status {
            if (traced) segment_cache_ns = steadyNowNs();
            if (!segment || segment->type != SegmentType::Memory) {
                return Status::InvalidMetadataType(
                    "UB target is not a memory segment" LOC_MARK);
            }
            auto* buffer =
                segment->findBuffer(pending.slice->spec().remote_address,
                                    pending.slice->spec().length);
            if (traced) find_buffer_ns = steadyNowNs();
            if (!buffer) {
                return Status::NeedsRefreshCache(
                    "UB target range is not registered" LOC_MARK);
            }
            auto attr = buffer->transport_attrs.find(TransportType::UB);
            if (attr == buffer->transport_attrs.end()) {
                return Status::NeedsRefreshCache(
                    "UB target buffer has no transport metadata" LOC_MARK);
            }
            // The encoded metadata is immutable inside the pinned snapshot,
            // so reuse the parsed form until the snapshot itself is dropped.
            // The first slice per (snapshot, buffer) pays the JSON decode;
            // every later slice takes a shared-lock hash lookup instead.
            std::shared_ptr<const UbBufferMetadata> metadata =
                cachedRouteMetadata(route.pin, *buffer);
            if (!metadata) {
                auto parsed = std::make_shared<UbBufferMetadata>();
                auto status = decodeBufferMetadata(attr->second, *parsed);
                if (traced) decode_metadata_ns = steadyNowNs();
                if (!status.ok()) return status;
                metadata = std::move(parsed);
                storeRouteMetadata(route.pin, *buffer, metadata);
            } else if (traced) {
                decode_metadata_ns = steadyNowNs();
            }
            route.remote_buffer = buffer;
            route.metadata = std::move(metadata);
            route.remote_eids.clear();
            for (const auto& remote : route.metadata->segments) {
                route.remote_eids.emplace(remote.topology_id, remote.eid);
            }
            if (probe_topology_ != nullptr) {
                route.adjacency =
                    probe_topology_->viewFor(segment->name, *segment);
                route.probe_peer_id =
                    probe_topology_->probePeerId(segment->name)
                        .value_or(LOCAL_SEGMENT_ID);
            }
            route.remote_devices =
                orderedRemoteDevices(*segment, *buffer, *route.metadata);
            if (traced) remote_order_ns = steadyNowNs();
            if (route.remote_devices.empty() &&
                !(route.adjacency.enforced &&
                  route.adjacency.peer_eid_unmatched)) {
                return Status::DeviceNotFound(
                    "UB target has no active advertised device" LOC_MARK);
            }
            return Status::OK();
        });
    if (traced && status.ok()) {
        pending.slice->noteRouteStages(segment_cache_ns, find_buffer_ns,
                                       decode_metadata_ns, remote_order_ns);
    }
    return status;
}

std::shared_ptr<const UbBufferMetadata> UbWorkers::cachedRouteMetadata(
    const SegmentDescRef& pin, const BufferDesc& buffer) const {
    std::shared_lock<std::shared_mutex> lock(route_metadata_mutex_);
    auto it = route_metadata_cache_.find({pin.get(), &buffer});
    if (it == route_metadata_cache_.end()) return nullptr;
    // Weak-handle validation: serve the entry only while the snapshot it was
    // decoded from is still the pinned object. A recycled segment address
    // can never pass here because the weak handle resolves to the exact
    // allocation, and that allocation is kept alive by the pin itself.
    auto snapshot = it->second.snapshot.lock();
    if (!snapshot || snapshot.get() != pin.get()) return nullptr;
    return it->second.metadata;
}

void UbWorkers::storeRouteMetadata(
    const SegmentDescRef& pin, const BufferDesc& buffer,
    std::shared_ptr<const UbBufferMetadata> metadata) {
    std::unique_lock<std::shared_mutex> lock(route_metadata_mutex_);
    // Overwrite unconditionally: concurrent posters parsed the same
    // immutable string, and this also refreshes an entry raced in after its
    // snapshot died.
    auto& entry = route_metadata_cache_[{pin.get(), &buffer}];
    entry.snapshot = pin;
    entry.metadata = std::move(metadata);
    // Amortized prune of entries whose snapshot has expired. Entries are
    // bounded (one per live buffer per snapshot), so a full sweep every
    // kRouteMetadataPruneInterval inserts stays cheap.
    if (++route_metadata_inserts_ >= kRouteMetadataPruneInterval) {
        route_metadata_inserts_ = 0;
        for (auto it = route_metadata_cache_.begin();
             it != route_metadata_cache_.end();) {
            if (it->second.snapshot.expired()) {
                it = route_metadata_cache_.erase(it);
            } else {
                ++it;
            }
        }
    }
}

std::string UbWorkers::localLocationOf(const PendingSlice& pending) const {
    // The registration already probed the buffer; reuse that unless it
    // spanned several locations, so the common path makes no NUMA syscall.
    auto location = buffers_->localLocation(
        reinterpret_cast<uint64_t>(pending.slice->spec().local_address));
    if (!location.empty()) return location;
    auto locations = Platform::getLoader().getLocation(
        pending.slice->spec().local_address, 1, true);
    if (!locations.empty()) return locations.front().location;
    return kWildcardLocation;
}

std::vector<UbWorkers::LocalDeviceCandidate> UbWorkers::orderedLocalDevices(
    const PendingSlice& pending, const std::string& location) const {
    std::vector<LocalDeviceCandidate> ordered;
    std::unordered_set<Topology::NicID> seen;
    std::unordered_map<Topology::NicID, size_t> device_rank;

    auto append = [&](Topology::NicID id) {
        auto found = context_by_topology_id_.find(id);
        if (found == context_by_topology_id_.end() || !found->second ||
            !found->second->active()) {
            return;
        }
        const bool allowed = pending.device_mask == ~0ULL ||
                             (id >= 0 && id < 64 &&
                              (pending.device_mask & (uint64_t{1} << id)) != 0);
        if (allowed && seen.insert(id).second) {
            const auto rank = device_rank.find(id);
            ordered.push_back({id, rank == device_rank.end()
                                       ? Topology::DevicePriorityRanks
                                       : rank->second});
        }
    };
    if (local_topology_) {
        if (const auto* memory = local_topology_->getMemEntry(location)) {
            for (size_t rank = 0; rank < Topology::DevicePriorityRanks;
                 ++rank) {
                for (auto id : memory->device_list[rank]) {
                    auto [it, inserted] = device_rank.emplace(id, rank);
                    if (!inserted) it->second = std::min(it->second, rank);
                    append(id);
                }
            }
        }
    }
    for (const auto& context : contexts_) {
        if (context) {
            device_rank.try_emplace(context->topologyId(),
                                    Topology::DevicePriorityRanks);
            append(context->topologyId());
        }
    }
    // Snapshot inflight bytes before sorting. The live counters change on
    // other posting/polling threads; reading them inside the comparator makes
    // the sorting non-deterministic, which violates the strict weak ordering
    // requirements of std::stable_sort and can drive it out of bounds.
    std::unordered_map<Topology::NicID, uint64_t> inflight_snapshot;
    for (const auto& candidate : ordered) {
        auto found = context_by_topology_id_.find(candidate.id);
        if (found != context_by_topology_id_.end() && found->second) {
            inflight_snapshot[candidate.id] = found->second->inflightBytes();
        }
    }
    std::stable_sort(
        ordered.begin(), ordered.end(), [&](const auto& lhs, const auto& rhs) {
            if (lhs.topology_rank != rhs.topology_rank)
                return lhs.topology_rank < rhs.topology_rank;
            auto lhs_inflight = inflight_snapshot.find(lhs.id);
            auto rhs_inflight = inflight_snapshot.find(rhs.id);
            const uint64_t lhs_inflight_bytes =
                lhs_inflight == inflight_snapshot.end() ? 0
                                                        : lhs_inflight->second;
            const uint64_t rhs_inflight_bytes =
                rhs_inflight == inflight_snapshot.end() ? 0
                                                        : rhs_inflight->second;
            return lhs_inflight_bytes < rhs_inflight_bytes;
        });
    return ordered;
}

std::vector<Topology::NicID> UbWorkers::orderedRemoteDevices(
    const SegmentDesc& segment, const BufferDesc& buffer,
    const UbBufferMetadata& metadata) {
    std::vector<Topology::NicID> ordered;
    std::unordered_set<Topology::NicID> advertised;
    for (const auto& item : metadata.segments) {
        advertised.insert(item.topology_id);
    }
    std::unordered_set<Topology::NicID> seen;
    const auto& topology = segment.getMemory().topology;
    auto append = [&](Topology::NicID id) {
        const auto* nic = topology.getNicEntry(id);
        if (nic && nic->type == Topology::NIC_UB && advertised.count(id) &&
            seen.insert(id).second) {
            ordered.push_back(id);
        }
    };
    if (const auto* memory = topology.getMemEntry(buffer.location)) {
        for (size_t rank = 0; rank < Topology::DevicePriorityRanks; ++rank) {
            for (auto id : memory->device_list[rank]) append(id);
        }
    }
    for (const auto& item : metadata.segments) append(item.topology_id);
    return ordered;
}

Status UbWorkers::chooseAndResolveEndpoint(
    const PendingSlice& pending, Route& route,
    std::shared_ptr<UbEndpoint>& endpoint, UbPostPath& path,
    QuotaReservation& reservation, DeferPlan* plan,
    UbPathVersion* path_version) {
    mooncake::transfer_diag::Scope perf_scope_SD_TENT_SELECT(
        PerfKey::SD_TENT_SELECT);
    struct Candidate {
        std::shared_ptr<UbEndpoint> endpoint;
        UbPostPath path;
        UbPathSelectionScore score;
        // C04: set only when this candidate was published to the path
        // registry (pooled RM). The version is what tryCharge() and the
        // finalize release key on.
        UbPathVersion version{};
        bool has_version{false};
    };

    // One local x remote combination, scored from rail-level state before any
    // endpoint is resolved. Endpoint-level load is deliberately absent: it is
    // only available after resolution and is applied to the finalists below.
    struct RailCandidate {
        Topology::NicID local_id;
        int remote_id;
        size_t topology_rank;
        size_t retry_order;
        UbPostPath probe_path;
        RailStats rail_stats;
        QuotaAvailability capacity;
    };

    // The local buffer's location is resolved once per slice (yuanhao-1113);
    // a single-location buffer therefore costs no NUMA probe here.
    auto local_devices = orderedLocalDevices(pending, route.local_location);
    auto remote_devices = route.remote_devices;
    // INV-1/INV-2: in declared mode the candidate set is exactly the resolved
    // bindings x declared adjacency, not the full local x remote discovery
    // product. Unpublished/withdrawn/gated remote ports stay in the view so
    // the gate can classify them as transient.
    if (route.adjacency.enforced) {
        if (route.adjacency.peer_eid_unmatched || remote_devices.empty()) {
            if (plan != nullptr) {
                plan->reason = DeferReason::kPathUnavailable;
                plan->expire_ns = deadlineAfter(steadyNowNs(), kTimedDeferNs);
            }
            return Status::TooManyRequests(
                "Declared peer has no reachable probe port yet" LOC_MARK);
        }
        std::unordered_set<Topology::NicID> declared_locals(
            route.adjacency.local_nics.begin(),
            route.adjacency.local_nics.end());
        local_devices.erase(
            std::remove_if(local_devices.begin(), local_devices.end(),
                           [&](const LocalDeviceCandidate& candidate) {
                               return declared_locals.count(candidate.id) == 0;
                           }),
            local_devices.end());
        remote_devices = route.adjacency.remote_nics;
        if (remote_devices.empty()) {
            if (plan != nullptr) {
                plan->reason = DeferReason::kPathUnavailable;
                plan->expire_ns = deadlineAfter(steadyNowNs(), kTimedDeferNs);
            }
            return Status::TooManyRequests(
                "Declared peer has no mapped remote port" LOC_MARK);
        }
    }
    if (remote_devices.empty()) {
        return Status::DeviceNotFound("No usable UB posting path" LOC_MARK);
    }
    const auto snapshot = pending.slice->snapshot();
    if (local_devices.empty()) {
        const uint64_t now_ns = steadyNowNs();
        const uint64_t cooldown_ns =
            static_cast<uint64_t>(params_.endpoint_cooldown_ms) * 1'000'000ULL;
        const uint64_t recovery_grace_ns =
            static_cast<uint64_t>(params_.slice_timeout_ms) * 1'000'000ULL;
        uint64_t recovery_deadline_ns = 0;
        for (const auto& context : contexts_) {
            if (!context || context->state() != UbContext::State::kFailed) {
                continue;
            }
            const uint64_t failed_ns = context->failureStartedNs();
            if (failed_ns == 0) continue;
            recovery_deadline_ns =
                std::max(recovery_deadline_ns,
                         deadlineAfter(deadlineAfter(failed_ns, cooldown_ns),
                                       recovery_grace_ns));
        }
        if (pending.task && pending.task->request().deadline_ns != 0 &&
            recovery_deadline_ns != 0) {
            recovery_deadline_ns = std::min(
                recovery_deadline_ns, pending.task->request().deadline_ns);
        }
        if (recovery_deadline_ns != 0 && now_ns < recovery_deadline_ns) {
            if (plan != nullptr) {
                // Only time resolves a recovery cooldown: no release site can
                // bump a bucket for it, so this defer carries a deadline. The
                // posting loop re-evaluates it on its bounded tick instead of
                // sleeping on the W2 50us backoff.
                plan->reason = DeferReason::kQuota;
                plan->expire_ns = deadlineAfter(now_ns, kTimedDeferNs);
            }
            return Status::TooManyRequests(
                "All local UB devices are in recovery cooldown" LOC_MARK);
        }
        return Status::DeviceNotFound(
            "All local UB devices remained unavailable" LOC_MARK);
    }
    struct DeclaredPair {
        LocalDeviceCandidate local;
        Topology::NicID remote_id;
    };
    std::vector<DeclaredPair> declared_pairs;
    if (route.adjacency.enforced) {
        for (const auto& local : local_devices) {
            const auto local_it =
                std::find(route.adjacency.local_nics.begin(),
                          route.adjacency.local_nics.end(), local.id);
            if (local_it == route.adjacency.local_nics.end()) continue;
            const size_t local_slot = static_cast<size_t>(
                std::distance(route.adjacency.local_nics.begin(), local_it));
            for (size_t remote_slot = 0;
                 remote_slot < route.adjacency.remote_nics.size();
                 ++remote_slot) {
                const size_t index =
                    local_slot * route.adjacency.remote_nics.size() +
                    remote_slot;
                if (index >= route.adjacency.allowed.size() ||
                    route.adjacency.allowed[index] == 0) {
                    continue;
                }
                declared_pairs.push_back(DeclaredPair{
                    local, route.adjacency.remote_nics[remote_slot]});
            }
        }
        if (declared_pairs.empty()) {
            return Status::InvalidArgument(
                "declared adjacency has no usable local/remote pair" LOC_MARK);
        }
    }
    const size_t combinations =
        route.adjacency.enforced ? declared_pairs.size()
                                 : local_devices.size() * remote_devices.size();
    const size_t start =
        combinations == 0 ? 0 : snapshot.retry_count % combinations;
    Status first_error = Status::DeviceNotFound(
        "No ready UB endpoint for any posting path" LOC_MARK);

    auto railScore = [](const RailCandidate& candidate) {
        return UbPathSelectionScore{
            candidate.capacity.can_acquire,
            candidate.topology_rank,
            candidate.capacity.normalized_inflight,
            candidate.capacity.normalized_outstanding_wrs,
            0,
            0,
            candidate.rail_stats.ewma_bandwidth_bytes_per_second >= 0.0,
            candidate.rail_stats.ewma_bandwidth_bytes_per_second,
            candidate.retry_order,
            candidate.local_id,
            candidate.remote_id};
    };

    // Phase 1: rank every combination from rail-level state only. Resolving an
    // uncached endpoint costs a bootstrap RPC to the peer, so this pass must
    // not resolve anything.
    std::vector<RailCandidate> rails;
    rails.reserve(combinations);
    bool health_screened_out = false;
    // Declared adjacency is a static configuration fence and runs before any
    // health/load judgement (design §5.1 step 2). The first denial is kept for
    // a precise error when no candidate survives.
    bool adjacency_screened_out = false;
    size_t adjacency_denied = 0;
    size_t adjacency_hard_denied = 0;
    size_t adjacency_transient_denied = 0;
    size_t invalid_edge_denied = 0;
    // Legacy local x remote pairs refused because the two EIDs are in
    // different reachability scopes. Declared adjacency applies the same
    // policy through adjacency_policy.require_same_eid_scope.
    size_t scope_denied = 0;
    AdjacencyDecision first_adjacency_denial = AdjacencyDecision::kAllowed;
    Topology::NicID first_denied_local = -1;
    Topology::NicID first_denied_remote = -1;
    if (route.adjacency.enforced) {
        declared_candidates_total_.fetch_add(combinations,
                                             std::memory_order_relaxed);
    }
    for (size_t flat = 0; flat < combinations; ++flat) {
        LocalDeviceCandidate local;
        Topology::NicID remote_id = -1;
        if (route.adjacency.enforced) {
            local = declared_pairs[flat].local;
            remote_id = declared_pairs[flat].remote_id;
            const ProbePathKey candidate_key{
                local.id, static_cast<SegmentID>(route.probe_peer_id),
                remote_id};
            if (param_error_edges_.invalid(candidate_key)) {
                ++invalid_edge_denied;
                continue;
            }
        } else {
            local = local_devices[flat / remote_devices.size()];
            remote_id = remote_devices[flat % remote_devices.size()];
            if (params_.require_same_eid_scope) {
                const auto local_context =
                    context_by_topology_id_.find(local.id);
                const auto remote_eid = route.remote_eids.find(remote_id);
                // A missing local context or a peer that did not publish its
                // EID is not evidence of a cross-scope pair: let the normal
                // resolution produce the precise error instead.
                if (local_context != context_by_topology_id_.end() &&
                    remote_eid != route.remote_eids.end() &&
                    !sameEidScope(local_context->second->deviceInfo().eid,
                                  remote_eid->second)) {
                    ++scope_denied;
                    eid_scope_denied_.fetch_add(1, std::memory_order_relaxed);
                    VLOG(1) << "UB endpoint select: cross EID scope pair "
                            << "local_nic=" << local.id << " local_eid="
                            << local_context->second->deviceInfo().eid
                            << " remote_nic=" << remote_id
                            << " remote_eid=" << remote_eid->second;
                    continue;
                }
            }
        }
        if (route.adjacency.enforced) {
            bool local_declared = false;
            const auto decision =
                route.adjacency.check(local.id, remote_id, &local_declared);
            if (probe_topology_ != nullptr) {
                probe_topology_->recordAdjacency(
                    decision, decision == AdjacencyDecision::kAllowed &&
                                  !route.adjacency.publication_seen);
            }
            if (decision != AdjacencyDecision::kAllowed) {
                const bool hard =
                    decision == AdjacencyDecision::kUndeclaredPeer ||
                    decision == AdjacencyDecision::kUndeclaredLocal ||
                    decision == AdjacencyDecision::kUndeclaredRemote;
                if (!adjacency_screened_out || hard) {
                    first_adjacency_denial = decision;
                    first_denied_local = local.id;
                    first_denied_remote = remote_id;
                }
                ++adjacency_denied;
                if (hard) {
                    ++adjacency_hard_denied;
                } else {
                    ++adjacency_transient_denied;
                }
                adjacency_screened_out = true;
                continue;
            }
        }
        const UbPostPath probe_path{local.id, pending.target_id, remote_id,
                                    kRailProbeEndpointGeneration};
        // W3 health gate (design §7.1 rule 1 / D-10). Health is a pure
        // subtraction: only an explicitly unusable (ISOLATED/RECOVERING/
        // DISABLED) path is dropped. A PLM-less deployment passes everything,
        // and so does a path the probe graph does not model (W3-IN-6), so an
        // incomplete adjacency configuration can never starve business traffic.
        //
        // Rail pause is GONE here (design §7.2): the pause state was a local
        // substitute for isolation, and keeping both would double-penalize a
        // path that PLM already excludes.
        if (probe_manager_ != nullptr) {
            const bool usable =
                route.probe_peer_id != LOCAL_SEGMENT_ID
                    ? probe_manager_->businessPathUsable(ProbePathKey{
                          local.id, static_cast<SegmentID>(route.probe_peer_id),
                          remote_id})
                    : probe_manager_->businessPathUsable(probe_path);
            if (!usable) {
                health_screened_out = true;
                continue;
            }
        }
        // A non-inserting lookup: an unknown rail scores as "no health history
        // yet" without being added to the map, so probing every local x remote
        // combination cannot grow the rail map or seed a generation for a rail
        // that is never posted to.
        auto rail_stats = rail_monitor_->statsIfPresent(probe_path);
        rails.push_back(RailCandidate{
            local.id, remote_id, local.topology_rank,
            (flat + combinations - start) % combinations, probe_path,
            std::move(rail_stats),
            quota_->availability(probe_path, pending.slice->spec().length)});
    }
    const size_t counted_denied =
        adjacency_denied + invalid_edge_denied + scope_denied;
    const size_t health_denied =
        combinations > counted_denied + rails.size()
            ? combinations - counted_denied - rails.size()
            : 0;
    if (route.adjacency.enforced) {
        declared_candidates_denied_.fetch_add(counted_denied,
                                              std::memory_order_relaxed);
    }
    if (rails.empty() && !route.adjacency.enforced && combinations != 0 &&
        scope_denied == combinations) {
        // Every local x remote pair crosses scopes: retrying can only produce
        // LOCAL_ACCESS_ERROR and generation churn. Name the knob so the
        // operator can fix the filter instead of reading a native error.
        LOG_EVERY_N(WARNING, params_.observability.leaseSampleEvery())
            << "UB endpoint select denied: task="
            << reinterpret_cast<uint64_t>(pending.task.get())
            << " slice=" << pending.slice->snapshot().id
            << " policy=legacy candidates=" << combinations
            << " denied{scope=" << scope_denied << "}";
        return Status::InvalidArgument(
            "Every UB local/remote device pair crosses the EID reachability "
            "scope; restrict transports/ub/device_filter to one scope or set "
            "transports/ub/require_same_eid_scope=false to allow cross-scope "
            "pairs" LOC_MARK);
    }
    if (rails.empty() && invalid_edge_denied == combinations) {
        LOG_EVERY_N(WARNING, params_.observability.leaseSampleEvery())
            << "UB endpoint select denied: task="
            << reinterpret_cast<uint64_t>(pending.task.get())
            << " slice=" << pending.slice->snapshot().id
            << " policy=" << (route.adjacency.enforced ? "declared" : "legacy")
            << " candidates=" << combinations << " healthy=" << rails.size()
            << " health_denied=" << health_denied
            << " denied{adjacency=" << adjacency_denied
            << ",invalid_edge=" << invalid_edge_denied
            << ",scope=" << scope_denied << ",quota=0}";
        return Status::InvalidArgument(
            "Every declared edge was invalidated after repeated "
            "parameter/memory errors" LOC_MARK);
    }
    if (rails.empty() && adjacency_screened_out &&
        adjacency_denied == combinations) {
        if (adjacency_hard_denied > 0) {
            LOG_EVERY_N(WARNING, params_.observability.leaseSampleEvery())
                << "UB endpoint select denied: task="
                << reinterpret_cast<uint64_t>(pending.task.get())
                << " slice=" << pending.slice->snapshot().id
                << " candidates=" << combinations
                << " denied{adjacency=" << adjacency_denied
                << ",invalid_edge=" << invalid_edge_denied << ",quota=0}"
                << " first=" << adjacencyDecisionName(first_adjacency_denial)
                << " local=" << first_denied_local
                << " remote=" << first_denied_remote;
            return Status::InvalidArgument(
                "UB adjacency rejects every posting candidate: peer=" +
                (route.pin ? route.pin->name : std::string("<unknown>")) +
                " local_nic=" + std::to_string(first_denied_local) +
                " remote_nic=" + std::to_string(first_denied_remote) +
                " reason=" + adjacencyDecisionName(first_adjacency_denial) +
                LOC_MARK);
        }
        if (adjacency_transient_denied > 0) {
            // A peer EID that is not in the current metadata, a port inside
            // its withdraw grace, or a peer gate that is temporarily closed
            // are all recoverable: defer instead of failing the slice.
            if (plan != nullptr) {
                plan->reason = DeferReason::kPathUnavailable;
                plan->expire_ns = deadlineAfter(steadyNowNs(), kTimedDeferNs);
            }
            return Status::TooManyRequests(
                "Every UB posting path is transiently unavailable (adjacency) "
                "reason=" +
                std::string(adjacencyDecisionName(first_adjacency_denial)) +
                LOC_MARK);
        }
    }
    std::stable_sort(rails.begin(), rails.end(),
                     [&](const RailCandidate& lhs, const RailCandidate& rhs) {
                         return betterUbPathScore(railScore(lhs),
                                                  railScore(rhs));
                     });

    // Phase 2: resolve lazily in the order produced by
    // ubResolutionAttemptOrder(), which takes the best rail of each local
    // device first and the remaining rails only after that. So the candidates
    // span devices instead of piling onto whichever device ranks best, and a
    // rail that cannot be resolved simply yields to the next attempt -
    // including the remaining rails on its own device from pass two. The
    // bootstrap fan-out is therefore bounded by the number of local devices -
    // one endpoint per device on a cold peer - rather than by the local x
    // remote combination count.
    const size_t resolve_limit =
        std::max(kMinResolvedCandidates, local_devices.size());
    std::vector<Topology::NicID> rail_local_ids;
    rail_local_ids.reserve(rails.size());
    for (const auto& rail : rails) rail_local_ids.push_back(rail.local_id);
    std::vector<Candidate> candidates;
    candidates.reserve(std::min(rails.size(), resolve_limit));
    bool pool_screened_out = false;
    // C03: a cached-only lookup missed at least one rail and the handshake is
    // now queued on the control executor. When no candidate is ready the slice
    // parks instead of paying the RPC on this posting thread.
    bool cold_resolve_pending = false;
    size_t cold_resolve_queued = 0;
    const bool async_resolve =
        cold_resolver_ != nullptr &&
        static_cast<bool>(cached_endpoint_resolver_);
    for (size_t attempt : ubResolutionAttemptOrder(rail_local_ids)) {
        if (candidates.size() >= resolve_limit) break;
        const auto& rail = rails[attempt];
        auto context = context_by_topology_id_.at(rail.local_id);
        EndpointResolveRequest request{context, pending.target_id, route.pin,
                                       rail.remote_id,
                                       route.metadata->generation};
        std::shared_ptr<UbEndpoint> candidate_endpoint;
        Status status;
        if (async_resolve) {
            // Cache-only: never performs the bootstrap RPC on this thread.
            status = cached_endpoint_resolver_(request, candidate_endpoint);
            if (status.IsTooManyRequests()) {
                // Cold key. Queue one coalesced handshake and keep scanning:
                // another rail may already be cached and usable right now.
                if (cold_resolve_queued < resolve_limit &&
                    cold_resolver_->request(request)) {
                    ++cold_resolve_queued;
                }
                cold_resolve_pending = true;
                continue;
            }
        } else {
            status = endpoint_resolver_(request, candidate_endpoint);
        }
        if (!status.ok() || !candidate_endpoint ||
            !candidate_endpoint->ready()) {
            if (first_error.IsDeviceNotFound() && !status.ok())
                first_error = status;
            continue;
        }
        UbPostPath candidate_path{rail.local_id, pending.target_id,
                                  rail.remote_id,
                                  candidate_endpoint->generation()};
        // W3 pooled pre-filter (design §7.1 rule 2). It only avoids collecting
        // a candidate that tryLease would reject anyway; it never admits work
        // on its own, because a positive answer still races other attempts.
        if (!poolCandidateUsable(candidate_endpoint)) {
            pool_screened_out = true;
            continue;
        }
        // Re-read rail state under the real generation: the rail may only have
        // been created by the resolution above.
        const auto rail_stats = rail_monitor_->stats(candidate_path);
        const auto capacity =
            quota_->availability(candidate_path, pending.slice->spec().length);
        // W3 D-11: score from the per-path ledger, not from the endpoint
        // counters. The endpoint counter resets with the generation, which
        // used to make a fresh endpoint look like an idle path.
        const auto load = path_load_.load(candidate_path);
        candidates.push_back(Candidate{
            std::move(candidate_endpoint), candidate_path,
            UbPathSelectionScore{
                capacity.can_acquire, rail.topology_rank,
                capacity.normalized_inflight,
                capacity.normalized_outstanding_wrs, load.wrs, load.bytes,
                rail_stats.ewma_bandwidth_bytes_per_second >= 0.0,
                rail_stats.ewma_bandwidth_bytes_per_second, rail.retry_order,
                rail.local_id, rail.remote_id}});
    }
    // C04 path layer (pooled RM only). Publish one version per resolved path,
    // then read the registry snapshot back: it is the authoritative source of
    // path in-flight pressure and aggregated imported-target pressure, and a
    // path that is paused / faulted / superseded is no longer selectable.
    // RC, unpooled RM and pool-less transports keep path_registry_ ==
    // nullptr and skip this block entirely.
    bool path_registry_screened_out = false;
    if (path_registry_ != nullptr && !candidates.empty()) {
        for (auto& candidate : candidates) {
            if (!candidate.endpoint->rmMode()) continue;
            if (!pooledPoolFor(candidate.endpoint)) continue;
            UbImportedTargetKey target_key;
            std::string target_descriptor;
            if (!candidate.endpoint->pooledImportedTarget(
                    0, target_key, target_descriptor)) {
                continue;
            }
            const uint64_t peer_topology_epoch =
                candidate.endpoint->peerTopologyEpoch();
            // A peer that did not publish a topology epoch cannot be keyed
            // without guessing; such a candidate stays on the legacy ledger.
            if (peer_topology_epoch == 0) continue;
            UbPathVersion version;
            version.key.pool = poolKeyFor(candidate.endpoint);
            version.key.peer_incarnation = target_key.peer.node_incarnation;
            version.key.remote_port_id = target_key.peer.port_id;
            version.key.remote_profile = target_key.peer.profile;
            version.topology_epoch = peer_topology_epoch;
            version.target_epoch = target_key.peer.target_epoch;
            const UbPathEligibility eligibility =
                probe_manager_ != nullptr
                    ? UbPathEligibility::kHealthy
                    : UbPathEligibility::kEligibleUnverified;
            UbPathPublishDisposition disposition =
                UbPathPublishDisposition::kPublished;
            // The endpoint is already resolved and imported here (the C03 seam
            // performs the handshake off this thread before the retry that got
            // us here), so the version is published ready. A cold path version
            // would need an inventory-driven publisher, which this transport
            // does not have.
            const Status publish_status = path_registry_->publish(
                version, candidate.score.topology_rank, eligibility,
                target_key, target_descriptor, /*target_ready=*/true,
                disposition);
            if (!publish_status.ok()) {
                VLOG(1) << "UB path registry publish skipped: "
                        << publish_status.ToString();
                continue;
            }
            if (disposition != UbPathPublishDisposition::kPublished) continue;
            candidate.version = version;
            candidate.has_version = true;
        }
        std::vector<Candidate> selectable;
        selectable.reserve(candidates.size());
        for (auto& candidate : candidates) {
            if (!candidate.has_version) {
                selectable.push_back(std::move(candidate));
                continue;
            }
            UbPathSnapshot snapshot;
            if (!path_registry_->snapshotFor(candidate.version, snapshot) ||
                !snapshot.target_ready) {
                path_registry_screened_out = true;
                continue;
            }
            candidate.score.path_inflight_wrs = snapshot.path_inflight_wrs;
            candidate.score.path_inflight_bytes = snapshot.path_inflight_bytes;
            candidate.score.target_inflight_wrs = snapshot.target_inflight_wrs;
            candidate.score.target_inflight_bytes =
                snapshot.target_inflight_bytes;
            selectable.push_back(std::move(candidate));
        }
        candidates.swap(selectable);
    }
    if (candidates.empty()) {
        if (cold_resolve_pending) {
            // The handshake is running on the control executor. Park with a
            // bounded re-evaluation deadline (the completion hint reflows
            // earlier); no retry is consumed and the posting thread never
            // performs the bootstrap RPC.
            if (plan != nullptr) {
                plan->reason = DeferReason::kPathUnavailable;
                plan->expire_ns = deadlineAfter(steadyNowNs(), kTimedDeferNs);
            }
            return Status::TooManyRequests(
                "UB endpoint handshake is in progress (async bootstrap) "
                "LOC_MARK");
        }
        if (path_registry_screened_out) {
            // Every published path was paused, faulted, superseded or cold.
            // That is a transient path-layer verdict, not a device failure.
            if (plan != nullptr) {
                plan->reason = DeferReason::kPathUnavailable;
                plan->expire_ns = deadlineAfter(steadyNowNs(), kTimedDeferNs);
            }
            return Status::TooManyRequests(
                "Every published UB path is not selectable" LOC_MARK);
        }
        if (health_screened_out) {
            // Every candidate was excluded by health. That is capacity
            // pressure, not a failure: failing the slice here would turn a
            // probe-driven isolation into a business outage, which is exactly
            // what RK8 warns about. The write path defers instead.
            //
            // No PLM-side wake exists for this bucket yet (W1's single wake
            // callback belongs to the probe scheduler), so the defer carries a
            // 1 ms deadline: recovery is re-evaluated on the posting loop's
            // bounded tick instead of waiting forever.
            if (plan != nullptr) {
                plan->reason = DeferReason::kPathUnavailable;
                plan->expire_ns = deadlineAfter(steadyNowNs(), kTimedDeferNs);
            }
            return Status::TooManyRequests(
                "Every ready UB posting path is unhealthy" LOC_MARK);
        }
        if (pool_screened_out) {
            // Every resolved path had no leaseable pool capacity. This is
            // capacity pressure on the pool, so it parks in its own bucket and
            // is woken by returnOnce() rather than by a quota release.
            if (plan != nullptr) {
                plan->reason = DeferReason::kPoolIdle;
                plan->expire_ns = deadlineAfter(steadyNowNs(), kTimedDeferNs);
            }
            return Status::TooManyRequests(
                "Every ready UB posting path has no leaseable send "
                "member" LOC_MARK);
        }
        if (first_error.IsTooManyRequests()) {
            // Endpoint-cache/handshake pressure is different from live path
            // quota pressure below. Consume the slice's bounded retry budget
            // so a persistently quarantined native endpoint can eventually
            // fail this transport and let TENT select a fallback instead of
            // remaining in deferPending forever.
            return Status::InternalError(
                "UB endpoint resolution remained unavailable: " +
                first_error.ToString());
        }
        return first_error;
    }

    std::stable_sort(candidates.begin(), candidates.end(),
                     [](const Candidate& lhs, const Candidate& rhs) {
                         return betterUbPathScore(lhs.score, rhs.score);
                     });
    std::vector<UbPostPath> ordered_paths;
    ordered_paths.reserve(candidates.size());
    for (const auto& candidate : candidates) {
        ordered_paths.push_back(candidate.path);
    }

    auto acquired =
        quota_->tryAcquireFirst(ordered_paths, pending.slice->spec().length);
    if (!acquired) {
        if (plan != nullptr) plan->reason = DeferReason::kQuota;
        return Status::TooManyRequests(
            "Every ready UB posting path is at quota" LOC_MARK);
    }
    const auto selected = std::find_if(
        candidates.begin(), candidates.end(), [&](const Candidate& candidate) {
            return candidate.path == acquired->path;
        });
    if (selected == candidates.end()) {
        (void)quota_->release(*acquired);
        return Status::InternalError(
            "UB quota selected an unknown posting path" LOC_MARK);
    }
    endpoint = selected->endpoint;
    path = selected->path;
    reservation = *acquired;
    if (path_version != nullptr && selected->has_version) {
        *path_version = selected->version;
    }
    {
        const auto slice = pending.slice->snapshot();
        const uint64_t task_id = reinterpret_cast<uint64_t>(pending.task.get());
        const bool declared = route.adjacency.enforced;
        auto healthy_text = [&]() {
            std::string out;
            const size_t limit = std::min<size_t>(rails.size(), 8);
            for (size_t i = 0; i < limit; ++i) {
                if (i != 0) out += ",";
                out += std::to_string(rails[i].local_id);
                out += ":";
                out += std::to_string(rails[i].remote_id);
            }
            if (rails.size() > limit) out += ",...";
            return out;
        };
        if (params_.observability.verbose_events) {
            LOG(INFO) << "UB endpoint select: task=" << task_id
                      << " slice=" << slice.id << " attempt=" << slice.attempt
                      << " policy=" << (declared ? "declared" : "legacy")
                      << " candidates=" << combinations << " start=" << start
                      << " chosen=" << selected->score.local_topology_id << ":"
                      << selected->score.remote_device_id
                      << " rank=" << selected->score.topology_rank
                      << " probe_path=" << (route.probe_peer_id != 0 ? 1 : 0)
                      << " denied{adjacency=" << adjacency_denied
                      << ",invalid_edge=" << invalid_edge_denied
                      << ",scope=" << scope_denied << ",quota=0}"
                      << " healthy=" << rails.size()
                      << " resolved=" << candidates.size()
                      << " health_denied=" << health_denied
                      << " healthy_paths=[" << healthy_text() << "]";
        } else if (VLOG_IS_ON(1)) {
            VLOG(1) << "UB endpoint select: task=" << task_id
                    << " slice=" << slice.id << " attempt=" << slice.attempt
                    << " policy=" << (declared ? "declared" : "legacy")
                    << " candidates=" << combinations << " start=" << start
                    << " chosen=" << selected->score.local_topology_id << ":"
                    << selected->score.remote_device_id
                    << " rank=" << selected->score.topology_rank
                    << " probe_path=" << (route.probe_peer_id != 0 ? 1 : 0)
                    << " denied{adjacency=" << adjacency_denied
                    << ",invalid_edge=" << invalid_edge_denied
                    << ",scope=" << scope_denied << ",quota=0}"
                    << " healthy=" << rails.size()
                    << " resolved=" << candidates.size()
                    << " health_denied=" << health_denied << " healthy_paths=["
                    << healthy_text() << "]";
        } else {
            LOG_EVERY_N(INFO, params_.observability.leaseSampleEvery())
                << "UB endpoint select: task=" << task_id
                << " slice=" << slice.id << " attempt=" << slice.attempt
                << " policy=" << (declared ? "declared" : "legacy")
                << " candidates=" << combinations << " healthy=" << rails.size()
                << " resolved=" << candidates.size()
                << " health_denied=" << health_denied << " start=" << start
                << " chosen=" << selected->score.local_topology_id << ":"
                << selected->score.remote_device_id
                << " rank=" << selected->score.topology_rank
                << " probe_path=" << (route.probe_peer_id != 0 ? 1 : 0)
                << " denied{adjacency=" << adjacency_denied
                << ",invalid_edge=" << invalid_edge_denied << ",quota=0}";
        }
    }
    return Status::OK();
}

UbWorkers::DeferEpochs UbWorkers::readDeferEpochs() const {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    return DeferEpochs{defer_.epoch(DeferReason::kTaskPermit),
                       defer_.epoch(DeferReason::kQuota),
                       defer_.epoch(DeferReason::kPoolIdle),
                       defer_.epoch(DeferReason::kPathUnavailable)};
}

std::shared_ptr<SendJettyPool> UbWorkers::pooledPoolFor(
    const std::shared_ptr<UbEndpoint>& endpoint) const {
    if (!endpoint) return nullptr;
    const auto& context = endpoint->context();
    return context ? context->pooledSendPool() : nullptr;
}

bool UbWorkers::poolCandidateUsable(
    const std::shared_ptr<UbEndpoint>& endpoint) const {
    const auto pool = pooledPoolFor(endpoint);
    // Not pooled: the legacy path has no pool resource to pre-filter.
    if (!pool) return true;
    if (pool->stopping()) return false;
    const PoolKey key = poolKeyFor(endpoint);
    if (pool->idleCount(key) > 0) return true;
    if (pool->creatingCount(key) > 0) return true;
    // Below the static serving target a member will be created on demand, so
    // the pool is not "full" yet. Without this clause a cold pool (serving 0)
    // would reject every candidate and business traffic could never start,
    // which is why the literal `servingCount() > 0` pre-screen of design §7.1
    // is relaxed here; tryLease remains the authority.
    return pool->servingCount(key) <
           params_.jetty_pool.business_desired_serving;
}

PoolKey UbWorkers::poolKeyFor(const std::shared_ptr<UbEndpoint>& endpoint) {
    if (!endpoint) return PoolKey{};
    uint64_t context_incarnation = 0;
    if (const auto& context = endpoint->context()) {
        context_incarnation = context->incarnation();
    }
    const auto& options = endpoint->jettyOptions();
    // JettyOptions carries "is this RM?" in two spellings and a caller is
    // allowed to set only one of them, so the key must be derived from the same
    // predicate the adapter uses for the native decision (urma_adapter.h
    // isReliableMessage/nativeTransportMode). Reading transport_mode directly
    // made a trans_mode-only caller lease from an RC bucket while createJetty
    // built an RM Jetty, so pre-fill and business traffic could never meet.
    // S2-1: the single shared constructor keeps the install-time pre-fill key
    // and the business/Poller lease key identical by construction.
    return makePoolKey(context_incarnation,
                       nativeTransportMode(isReliableMessage(options)),
                       options.priority);
}

UbWorkers::ClaimDecision UbWorkers::claimPost(
    const std::shared_ptr<SendJettyPool>& pool, const PoolKey& pool_key,
    const AttemptKey& attempt, const LeaseWithCredit& leased,
    const UbPostPath& path, const ProbePathKey& probe_key,
    uint64_t fault_epoch_snapshot) {
    // The PLM fault epoch compared here is part of the claim *decision*, not an
    // observation: a path isolated after the pre-lease snapshot must reject
    // this attempt (the caller rolls back and re-plans).
    // `post_on_isolated_path_` only observes the inherent window between this
    // claim and the native post call; it is not the isolation check itself.
    //
    // W3g R-1. Two independent inputs decide whether the WR may be posted:
    //   1. the pool's synchronized verdict (stopping / member / generation /
    //      error epoch), authoritative for the leased resource;
    //   2. the PLM fault-epoch scalar compared against the pre-lease sample,
    //      which stays a separate read because the pool must not call the PLM
    //      while holding its lock (W3g D-4).
    // Both are lock-free from this thread's perspective and allocation-free;
    // this runs between the last rollback point and the native post.
    ClaimDecision decision;
    if (probe_manager_ != nullptr) {
        const uint64_t current =
            probe_key.valid() ? probe_manager_->businessFaultEpoch(probe_key)
                              : probe_manager_->businessFaultEpoch(path);
        if (current != fault_epoch_snapshot) {
            decision.path_epoch_changed = true;
        }
    }
    if (!params_.claim.enabled) {
        // D-9 rollback lever: the pre-W3g recheck only. Counted so a config
        // accidentally left off is visible in the periodic summary.
        claim_disabled_.fetch_add(1, std::memory_order_relaxed);
        if (pool && pool->stopping()) {
            decision.closed = ClaimClosed::kPoolStopping;
        }
        return decision;
    }
    if (!pool) return decision;
    ClaimRequest request;
    request.attempt = attempt;
    request.lane_generation = leased.lease.lane().lane_generation;
    request.error_epoch_snapshot = leased.error_epoch;
    request.member = leased.lease.member().get();
    decision.closed = pool->tryClaimPost(pool_key, attempt, request).closed;
    return decision;
}

WorkRequest UbWorkers::makeWorkRequest(const PendingSlice& pending,
                                       const Route& route, uint64_t token,
                                       const LocalSegmentRef& local,
                                       const ImportedSegmentRef& remote) const {
    WorkRequest work;
    work.operation =
        pending.opcode == Request::READ ? Operation::READ : Operation::WRITE;
    work.local_address =
        reinterpret_cast<uint64_t>(pending.slice->spec().local_address);
    work.remote_address = pending.slice->spec().remote_address;
    work.length = pending.slice->spec().length;
    work.token = token;
    work.local_segment = local.segment;
    work.remote_segment = remote.segment;
    const auto remote_chip =
        chipForRange(route.metadata->chip_regions,
                     work.remote_address - route.metadata->base, work.length);
    const auto binding = selectChipBinding(params_.electrical_network,
                                           local.chip_id, remote_chip);
    work.chip_affinity = params_.numa_affinity && local.context &&
                         isBondingDevice(local.context->deviceInfo()) &&
                         binding.valid();
    if (work.chip_affinity) {
        work.src_chip_id = binding.src;
        work.dst_chip_id = binding.dst;
    }
    return work;
}

void UbWorkers::logChipBinding(const PendingSlice& pending, const Route& route,
                               size_t worker_index, const UbPostPath& path,
                               const WorkRequest& work, const JettyPtr& jetty,
                               size_t posted_count,
                               const Status& status) const {
    if (!pending.task->diagnosticsSampled() || !sliceChipDiagnosticsEnabled())
        return;
    mooncake::logging::ScopedTraceId context(pending.task->logTraceId());
    MC_LOG(INFO)
        << "urma_slice_chip_bindings engine=tent task=" << pending.task.get()
        << " task_created_ns=" << pending.task->snapshot().created_ns
        << " direction="
        << (work.operation == Operation::READ ? "read" : "write")
        << " worker=" << worker_index
        << " local_device=" << path.local_topology_id
        << " remote_nic=" << path.remote_device_id
        << " jetty_id=" << (jetty ? jetty->id() : 0) << " token=" << work.token
        << " slice=" << pending.slice->id()
        << " offset=" << pending.slice->spec().request_offset
        << " bytes=" << work.length
        << " local_location=" << route.local_location
        << " remote_location=" << route.remote_buffer->location
        << " affinity_requested=" << params_.numa_affinity
        << " has_drv_ext=" << work.chip_affinity << " src_chip_id="
        << (work.chip_affinity ? std::to_string(work.src_chip_id) : "unbound")
        << " dst_chip_id="
        << (work.chip_affinity ? std::to_string(work.dst_chip_id) : "unbound")
        << " posted=" << posted_count << " status=" << status.ToString();
}

ProbePathKey UbWorkers::probeKeyFor(const Route& route,
                                    const UbPostPath& path) const {
    ProbePathKey key;
    if (route.probe_peer_id == LOCAL_SEGMENT_ID) return key;
    key.local_nic = path.local_topology_id;
    key.segment_id = static_cast<SegmentID>(route.probe_peer_id);
    key.remote_nic = path.remote_device_id;
    return key;
}

std::shared_ptr<UbWorkers::BusinessRecord> UbWorkers::makeRecord(
    const PendingSlice& pending, const std::shared_ptr<UbEndpoint>& endpoint,
    const UbPostPath& path, const ProbePathKey& probe_key,
    const QuotaReservation& reservation, const LocalSegmentRef& local,
    const ImportedSegmentRef& remote, const UbAttemptToken& attempt) {
    const uint64_t completion_token = nextCompletionToken();
    auto record = std::make_shared<BusinessRecord>();
    record->core.token = completion_token;
    record->core.kind = RecordKind::kBusiness;
    record->core.attempt_id = attempt.slice_id;
    record->core.attempt_serial = attempt.attempt;
    record->core.path = makeBusinessRecordPath(path);
    record->core.jetty_generation = path.endpoint_generation;
    // T-12 / C07: freeze the opcode into the record before publication so the
    // retry policy (Unknown WRITE never replayed transparently) and the
    // result sidecar read the fact that was posted, not a later guess.
    record->core.opcode = pending.opcode == Request::READ
                              ? RequestOpCode::kRead
                              : (pending.opcode == Request::WRITE
                                     ? RequestOpCode::kWrite
                                     : RequestOpCode::kUnknown);
    record->core.owner = record.get();
    record->core.write_opcode = pending.opcode == Request::WRITE;
    record->pending = pending;
    record->attempt = attempt;
    record->path = path;
    record->probe_key = probe_key;
    record->endpoint = endpoint;
    record->local_segment = local.segment;
    record->remote_segment = remote.segment;
    record->quota = reservation;
    record->context_incarnation = endpoint && endpoint->context()
                                      ? endpoint->context()->incarnation()
                                      : 0;
    record->posted_ns = steadyNowNs();
    const uint64_t slice_deadline = deadlineAfter(
        record->posted_ns,
        static_cast<uint64_t>(params_.slice_timeout_ms) * 1'000'000ULL);
    // F6c stage 4: an in-flight attempt must honour the earlier of the two
    // deadlines. When the request deadline wins, the timeout fence (F6a) is
    // what enforces it, so no extra timer is needed.
    const uint64_t request_deadline = requestDeadlineNs(pending);
    if (request_deadline != 0 && request_deadline < slice_deadline) {
        record->deadline_ns = request_deadline;
        record->deadline_from_request = true;
    } else {
        record->deadline_ns = slice_deadline;
    }
    return record;
}

void UbWorkers::processPending(const PendingSlice& pending,
                               size_t worker_index) {
    if (!pending.slice) return;
    if (pending.slice->cancellationRequested()) {
        pending.slice->requestCancellation();
        return;
    }
    // F6c stage 1: the request was already past its deadline while it sat in a
    // ready queue. Terminate it here, before any route/lease/quota is touched,
    // and without charging backpressure.
    if (requestExpired(pending, steadyNowNs())) {
        expirePending(pending, expired_in_queue_);
        return;
    }
    // Sample every availability epoch before evaluating anything: a bump that
    // happens after this read is guaranteed to be visible to park(), which
    // then requeues immediately instead of dropping the wake-up (design §7.4).
    const DeferEpochs epochs = readDeferEpochs();

    // Diagnostics only (yuanhao-1113): stamp the dequeue so the task trace can
    // report queue_us separately from device_us.
    const bool traced = pending.task && pending.task->traceEnabled();
    if (traced) pending.slice->noteDequeued(steadyNowNs());
    Route route;
    auto status = buildRoute(pending, route);
    if (!status.ok()) {
        const auto resolution = pending.slice->resolveBeforePost(
            FAILED, 0, retryableStatus(status));
        if (resolution == UbAttemptResolution::kRetryScheduled) {
            enqueueRetry(pending);
        }
        return;
    }
    route.local_location = localLocationOf(pending);
    if (traced && pending.slice->spec().request_offset == 0) {
        pending.task->noteTraceLocations(
            route.local_location == kWildcardLocation ? std::string()
                                                      : route.local_location,
            route.remote_buffer->location);
    }
    const uint64_t route_ready_ns = traced ? steadyNowNs() : 0;
    if (traced) pending.slice->noteRouteMetadata(route_ready_ns);

    std::shared_ptr<UbEndpoint> endpoint;
    UbPostPath path;
    QuotaReservation reservation;
    DeferPlan plan;
    UbPathVersion path_version;
    status = chooseAndResolveEndpoint(pending, route, endpoint, path,
                                      reservation, &plan, &path_version);
    if (!status.ok()) {
        if (status.IsTooManyRequests()) {
            deferPending(pending, plan.reason,
                         plan.reason == DeferReason::kPoolIdle
                             ? epochs.pool_idle
                             : epochs.quota,
                         plan.expire_ns);
            return;
        }
        const auto resolution = pending.slice->resolveBeforePost(
            FAILED, 0, retryableStatus(status));
        if (resolution == UbAttemptResolution::kRetryScheduled) {
            enqueueRetry(pending);
        }
        return;
    }
    const uint64_t path_selected_ns = traced ? steadyNowNs() : 0;

    LocalSegmentRef local;
    status = buffers_->findLocal(
        reinterpret_cast<uint64_t>(pending.slice->spec().local_address),
        pending.slice->spec().length, path.local_topology_id, local);
    if (!status.ok()) {
        (void)quota_->release(reservation);
        (void)pending.slice->resolveBeforePost(FAILED, 0, false);
        return;
    }
    ImportedSegmentRef remote;
    status = buffers_->importRemote(pending.target_id, path.local_topology_id,
                                    path.remote_device_id, *route.remote_buffer,
                                    *route.metadata, pending.opcode,
                                    pending.slice->spec().remote_address,
                                    pending.slice->spec().length, remote);
    if (!status.ok()) {
        (void)quota_->release(reservation);
        const bool retryable = status.IsNeedsRefreshCache();
        if (retryable && pending.target_id != LOCAL_SEGMENT_ID) {
            (void)segment_manager_->invalidateRemote(pending.target_id);
        }
        const auto resolution =
            pending.slice->resolveBeforePost(FAILED, 0, retryable);
        if (resolution == UbAttemptResolution::kRetryScheduled) {
            enqueueRetry(pending);
        }
        return;
    }
    const uint64_t segments_ready_ns = traced ? steadyNowNs() : 0;

    // F6c stage 3: route resolution and segment import can consume the whole
    // remaining budget. Do not burn a lease/quota/K slot on a request that is
    // already late.
    if (requestExpired(pending, steadyNowNs())) {
        (void)quota_->release(reservation);
        expirePending(pending, expired_pre_post_);
        return;
    }

    if (!endpoint->tryAcquireOutstanding(pending.slice->spec().length)) {
        (void)quota_->release(reservation);
        // Outstanding pressure is released together with the quota in onOwners,
        // so it parks in the quota bucket rather than inventing a wake-up.
        deferPending(pending, DeferReason::kQuota, epochs.quota);
        return;
    }

    auto attempt = pending.slice->beginAttempt(path);
    if (!attempt) {
        endpoint->releaseOutstanding(pending.slice->spec().length);
        (void)quota_->release(reservation);
        return;
    }

    // ---- D-2 mode gate ----------------------------------------------------
    // `pooledSendPool() != nullptr` selects the W3 pool-aware admission below;
    // otherwise the W2 path runs byte for byte, touching no lease, credit or K
    // slot (RK10).
    // Diagnostics only (yuanhao-1113): the prepare phases are stamped right
    // before the commit, so prep_commit_us is the pool-claim plus post time.
    if (traced) {
        pending.slice->notePrepareCheckpoints(route_ready_ns, path_selected_ns,
                                              segments_ready_ns);
    }
    const ProbePathKey probe_key = probeKeyFor(route, path);
    if (pooledPoolFor(endpoint)) {
        processPendingPooled(pending, worker_index, route, endpoint, path,
                             probe_key, reservation, local, remote, *attempt,
                             path_version);
        return;
    }
    postLegacy(pending, worker_index, route, probe_key, endpoint, path,
               reservation, local, remote, *attempt);
}

void UbWorkers::postLegacy(const PendingSlice& pending, size_t worker_index,
                           const Route& route, const ProbePathKey& probe_key,
                           const std::shared_ptr<UbEndpoint>& endpoint,
                           const UbPostPath& path,
                           const QuotaReservation& reservation,
                           const LocalSegmentRef& local,
                           const ImportedSegmentRef& remote,
                           const UbAttemptToken& attempt) {
    auto record = makeRecord(pending, endpoint, path, probe_key, reservation,
                             local, remote, attempt);
    const size_t length = pending.slice->spec().length;

    if (!pending.slice->tryCommitPost(attempt, record->posted_ns)) {
        endpoint->releaseOutstanding(length);
        (void)quota_->release(reservation);
        return;
    }
    // §5.1 status bit, not a gate: it records that this side took the attempt's
    // single post right, so a future local double post stays detectable.
    record->core.post_claimed.store(true, std::memory_order_release);

    WorkRequest work =
        makeWorkRequest(pending, route, record->core.token, local, remote);
    // Unpooled RM: one slice attempt is one native WR that must reference the
    // imported target positional with this Jetty; the target is never
    // substituted by a bound remote Jetty.
    const bool rm_endpoint = endpoint->rmMode();
    if (rm_endpoint) {
        work.target = endpoint->rmTarget(
            worker_index % std::max<size_t>(1, endpoint->jettyCount()));
    }
    {
        // The post-stack reference spans the blocking native call, and it is
        // taken *before* the record becomes visible to the timeout scan: a
        // published record with zero references would let a scan fence a post
        // that has not even started (D-7). The guard releases the reference on
        // every exit path; when it is the last one the gate advances with both
        // facts available.
        gate::HandlerRef post_handler(record->core, *this, gate_ctx_);
        {
            std::lock_guard<std::mutex> lock(records_mutex_);
            records_.emplace(record->core.token, record);
            if (record->pool && record->pooled_lane.lane_generation != 0) {
                // D5: a zero incarnation would create a key shared by every
                // Context. It is unreachable for a pooled record (the endpoint
                // always owns a Context), so count it rather than alias it.
                if (record->context_incarnation == 0) {
                    pooled_lane_ref_unmapped_.fetch_add(
                        1, std::memory_order_relaxed);
                } else {
                    ++pooled_lane_refs_[LaneRefKey{
                        record->context_incarnation,
                        record->pooled_lane.lane_generation}];
                }
            }
        }
        gate_ctx_.stats.record_published.fetch_add(1,
                                                   std::memory_order_relaxed);
        path_load_.onPublish(path, length);
        auto jetty = endpoint->jetty(worker_index);
        size_t posted_count = 0;
        PostAcceptance acceptance = PostAcceptance::kNotAccepted;
        Status status;
        if (!jetty) {
            status = Status::InternalError("UB endpoint has no Jetty" LOC_MARK);
        } else if (rm_endpoint && !work.target) {
            status = Status::InternalError(
                "RM endpoint has no imported target for this Jetty" LOC_MARK);
        } else {
            // Anchor the pollers' idle-spin window (yuanhao-1113).
            last_post_ns_.store(record->posted_ns, std::memory_order_relaxed);
            status = adapter_->post(jetty, {work}, posted_count, acceptance);
            if (record->pending.task && record->pending.task->traceEnabled()) {
                record->pending.slice->notePostReturned(steadyNowNs());
            }
        }
        logChipBinding(pending, route, worker_index, path, work, jetty,
                       posted_count, status);
        if (posted_count > 1) {
            // One WR can only produce one record, so more than one accepted WR
            // is a contradictory adapter result. It is counted, and it must
            // never be used as a reason to roll back (D-12).
            LOG_EVERY_N(WARNING, 100)
                << "UB adapter reported an impossible posted_count "
                << posted_count << " for one WR; token " << record->core.token
                << " drains until a fence proves responsibility";
        }
        if (acceptance == PostAcceptance::kUnknown) {
            // Nothing is released on a guess: the record drains until the
            // timeout fence proves the old DMA stopped (upstream §1.2.4).
            LOG_EVERY_N(WARNING, 100)
                << "UB post acceptance is unknown; retaining WR owners until a "
                   "CQE or fence settles token "
                << record->core.token;
        }
        if (acceptance == PostAcceptance::kAccepted) {
            rail_monitor_->registerPath(path);
            if (!status.ok()) {
                LOG_EVERY_N(WARNING, 1000)
                    << "UB post returned an error after accepting the WR: "
                    << status.ToString();
            }
        }
        gate::onPostReturn(
            record->core,
            PostReturn{acceptance,
                       acceptance == PostAcceptance::kAccepted ? length : 0,
                       retryableStatus(status)},
            gate_ctx_);
        // A rejected post needs no extra work here: the reject disposition
        // performs the legacy rollback exactly once when the guard above
        // releases the last reference.
    }
}

void UbWorkers::processPendingPooled(
    const PendingSlice& pending, size_t worker_index, const Route& route,
    const std::shared_ptr<UbEndpoint>& endpoint, const UbPostPath& path,
    const ProbePathKey& probe_key, const QuotaReservation& reservation,
    const LocalSegmentRef& local, const ImportedSegmentRef& remote,
    const UbAttemptToken& attempt, const UbPathVersion& path_version) {
    const size_t length = pending.slice->spec().length;
    auto pool = pooledPoolFor(endpoint);
    if (!pool) {
        // The gate above only calls this with a pool; defensive rollback.
        endpoint->releaseOutstanding(length);
        (void)quota_->release(reservation);
        return;
    }
    const DeferEpochs epochs = readDeferEpochs();

    // ④ K (D-6): the task-level concurrency ticket. K exhausted is capacity
    // pressure, never a failure: no retry is consumed, no path fault is
    // recorded and no slice is marked failed (W3-IN-3).
    if (!pending.task->tryAcquireAttemptSlot()) {
        task_K_wait_.fetch_add(1, std::memory_order_relaxed);
        endpoint->releaseOutstanding(length);
        (void)quota_->release(reservation);
        (void)pending.slice->deferAttempt(attempt);
        deferPending(pending, DeferReason::kTaskPermit, epochs.task_permit);
        return;
    }

    // ⑤ The claim anchor is sampled *before* the lease. Comparing it after the
    // lease covers the longest window in the attempt (selection -> lease), see
    // design §8.1 note 2.
    const uint64_t fault_epoch_snapshot =
        probe_manager_ == nullptr
            ? 0
            : (probe_key.valid() ? probe_manager_->businessFaultEpoch(probe_key)
                                 : probe_manager_->businessFaultEpoch(path));

    // ⑥ Lease (+ JFC credit). tryLease is non-blocking and already performs the
    // LIFO scan, the credit reservation and the budget gate, so this side never
    // keeps a second credit ledger.
    const PoolKey pool_key = poolKeyFor(endpoint);
    const AttemptKey attempt_key{reinterpret_cast<uint64_t>(pending.task.get()),
                                 attempt.slice_id, attempt.attempt};
    LeaseWithCredit leased;
    pool_lease_attempts_.fetch_add(1, std::memory_order_relaxed);
    const Status lease_status = pool->tryLease(pool_key, attempt_key, leased);
    if (!lease_status.ok()) {
        // Quota, endpoint counter and the K slot are already held: undo them in
        // reverse order before deciding what the attempt becomes.
        endpoint->releaseOutstanding(length);
        (void)quota_->release(reservation);
        pending.task->releaseAttemptSlot();
        if (lease_status.IsTooManyRequests()) {
            // D-5: the pooling side returns the same status for "stopping" and
            // "no capacity", so the verdict is re-read here. A stopped pool
            // must cancel instead of parking, otherwise the slice would wait
            // for a wake-up that can never come (RK2).
            if (pool->stopping()) {
                pool_stop_rejections_.fetch_add(1, std::memory_order_relaxed);
                pending.slice->requestCancellation();
                return;
            }
            pool_lease_misses_.fetch_add(1, std::memory_order_relaxed);
            (void)pending.slice->deferAttempt(attempt);
            // A return/retire normally bumps this bucket, but a pool whose
            // member creation keeps failing has no release site at all, so the
            // wait is bounded as well.
            deferPending(pending, DeferReason::kPoolIdle, epochs.pool_idle,
                         deadlineAfter(steadyNowNs(), kTimedDeferNs));
            return;
        }
        // A hard lease error is a real failure: it consumes retry budget like
        // every other native error.
        pool_hard_errors_.fetch_add(1, std::memory_order_relaxed);
        const auto resolution = pending.slice->resolveAttempt(
            attempt, FAILED, 0, retryableStatus(lease_status));
        if (resolution == UbAttemptResolution::kRetryScheduled) {
            enqueueRetry(pending);
        }
        return;
    }

    // ⑦ W3g claim (R-1). The pool synchronizes the verdict with retirement and
    // stop; the PLM fault epoch remains a separate scalar input.
    const ClaimDecision claim =
        claimPost(pool, pool_key, attempt_key, leased, path, probe_key,
                  fault_epoch_snapshot);
    if (!claim.claimed()) {
        switch (claim.closed) {
            case ClaimClosed::kPoolStopping:
                claim_rejected_stopping_.fetch_add(1,
                                                   std::memory_order_relaxed);
                break;
            case ClaimClosed::kMemberRetired:
                claim_rejected_member_.fetch_add(1, std::memory_order_relaxed);
                break;
            case ClaimClosed::kGenerationMoved:
                claim_rejected_generation_.fetch_add(1,
                                                     std::memory_order_relaxed);
                break;
            case ClaimClosed::kErrorEpochMoved:
                claim_rejected_error_epoch_.fetch_add(
                    1, std::memory_order_relaxed);
                break;
            case ClaimClosed::kNone:
                break;
        }
        if (claim.path_epoch_changed) {
            claim_after_isolation_.fetch_add(1, std::memory_order_relaxed);
        }
        // Reverse order again: credit (bound to the member's JFC) after the
        // member, then quota, outstanding counter and the K slot. No WR was
        // posted, so the member is clean and goes straight back to the LIFO
        // head (design §8.4).
        if (auto credits = pool->creditLedger()) {
            credits->release(leased.jfc_index, leased.jfc_credit_token);
        }
        (void)pool->returnOnce(std::move(leased.lease), /*gate_passed=*/true);
        pooled_return_.fetch_add(1, std::memory_order_relaxed);
        endpoint->releaseOutstanding(length);
        (void)quota_->release(reservation);
        pending.task->releaseAttemptSlot();
        (void)pending.slice->deferAttempt(attempt);
        // Bounded re-evaluation, see the health-screen comment above: the PLM
        // cannot bump this bucket without a second wake seam (R-1 territory).
        deferPending(pending, DeferReason::kPathUnavailable, epochs.path,
                     deadlineAfter(steadyNowNs(), kTimedDeferNs));
        return;
    }

    // ⑧ Record + commit. The record owns the lease and the credit token from
    // here on, so every exit below (including a late CQE, a timeout fence and
    // shutdown) releases them through onOwners() exactly once.
    auto record = makeRecord(pending, endpoint, path, probe_key, reservation,
                             local, remote, attempt);
    record->pool = pool;
    record->pooled_lane = leased.lease.lane();
    // S1-1: save the immutable identity before the record is published, so
    // the timeout scan never has to read the lease itself.
    record->pooled_identity = leased.identity;
    record->lease = std::move(leased.lease);
    record->credit_jfc_index = leased.jfc_index;
    record->credit_token = leased.jfc_credit_token;
    record->fault_epoch_snapshot = fault_epoch_snapshot;
    record->attempt_slot_held = true;
    // Business evidence becomes generation-mapped, which is what removes
    // probe_evidence_unmapped (design §10.4).
    record->core.fault_epoch = fault_epoch_snapshot;

    // C04: take the path-layer load charge before the commit linearization
    // point, so a path that paused or faulted between selection and here never
    // produces a posted WR. The charge is move-only and its destructor
    // releases the counters, so every rollback below is automatically balanced.
    if (path_registry_ != nullptr && path_version.key.pool.valid()) {
        UbPathLoadCharge charge;
        UbPathChargeDisposition charge_disposition =
            UbPathChargeDisposition::kNotEligible;
        const Status charge_status = path_registry_->tryCharge(
            path_version, length, 1, charge, charge_disposition);
        if (!charge_status.ok() ||
            charge_disposition != UbPathChargeDisposition::kCharged) {
            SliceJettyLease lease = std::move(record->lease);
            if (auto credits = pool->creditLedger()) {
                credits->release(record->credit_jfc_index,
                                 record->credit_token);
            }
            (void)pool->returnOnce(std::move(lease), /*gate_passed=*/true);
            pooled_return_.fetch_add(1, std::memory_order_relaxed);
            endpoint->releaseOutstanding(length);
            (void)quota_->release(reservation);
            pending.task->releaseAttemptSlot();
            if (!charge_status.ok()) {
                const auto resolution = pending.slice->resolveAttempt(
                    attempt, FAILED, 0, retryableStatus(charge_status));
                if (resolution == UbAttemptResolution::kRetryScheduled) {
                    enqueueRetry(pending);
                }
                return;
            }
            // kDeferred (cold target) / kNotEligible (paused, faulted,
            // superseded): the attempt never crossed the boundary, so the
            // slice is re-planned rather than failed.
            (void)pending.slice->deferAttempt(attempt);
            deferPending(pending, DeferReason::kPathUnavailable, epochs.path,
                         deadlineAfter(steadyNowNs(), kTimedDeferNs));
            return;
        }
        record->path_charge = std::move(charge);
    }

    if (!pending.slice->tryCommitPost(attempt, record->posted_ns)) {
        // Cancellation won the linearization point: no WR crossed, so every
        // owner is released and the slice is already terminal. No defer here.
        SliceJettyLease lease = std::move(record->lease);
        if (auto credits = pool->creditLedger()) {
            credits->release(record->credit_jfc_index, record->credit_token);
        }
        (void)pool->returnOnce(std::move(lease), /*gate_passed=*/true);
        pooled_return_.fetch_add(1, std::memory_order_relaxed);
        endpoint->releaseOutstanding(length);
        (void)quota_->release(reservation);
        pending.task->releaseAttemptSlot();
        return;
    }
    record->core.post_claimed.store(true, std::memory_order_release);

    // ⑨ publish + ⑩ post. The record is visible before the native call because
    // a completion may legally arrive first.
    WorkRequest work =
        makeWorkRequest(pending, route, record->core.token, local, remote);
    {
        gate::HandlerRef post_handler(record->core, *this, gate_ctx_);
        {
            std::lock_guard<std::mutex> lock(records_mutex_);
            records_.emplace(record->core.token, record);
            if (record->pool && record->pooled_lane.lane_generation != 0) {
                // D5: a zero incarnation would create a key shared by every
                // Context. It is unreachable for a pooled record (the endpoint
                // always owns a Context), so count it rather than alias it.
                if (record->context_incarnation == 0) {
                    pooled_lane_ref_unmapped_.fetch_add(
                        1, std::memory_order_relaxed);
                } else {
                    ++pooled_lane_refs_[LaneRefKey{
                        record->context_incarnation,
                        record->pooled_lane.lane_generation}];
                }
            }
        }
        gate_ctx_.stats.record_published.fetch_add(1,
                                                   std::memory_order_relaxed);
        // The registry charge already accounts for this WR; only the legacy
        // ledger paths (RC / unpooled RM / pool-less) double-entry here.
        if (!record->path_charge.valid()) path_load_.onPublish(path, length);

        const auto member = record->lease.member();
        JettyPtr jetty = member ? member->jetty : nullptr;
        size_t posted_count = 0;
        PostAcceptance acceptance = PostAcceptance::kNotAccepted;
        Status status;
        // Anchor the pollers' idle-spin window (yuanhao-1113).
        last_post_ns_.store(record->posted_ns, std::memory_order_relaxed);
        if (!jetty) {
            status = Status::InternalError(
                "UB pooled send Jetty is unavailable" LOC_MARK);
        } else if (endpoint->rmMode()) {
            // RM: the WR carries the peer target explicitly; the leased member
            // is never bound to a remote Jetty. The target slot follows the
            // posting lane, not the member's JFC rotation index - the rotation
            // index is a pool-internal detail unrelated to the peer's Jetty
            // topology (review M6).
            const size_t target_slot =
                worker_index % std::max<size_t>(1, endpoint->jettyCount());
            work.target = endpoint->rmTarget(target_slot);
            if (!work.target) {
                // Never post an RM WR without a valid target: the adapter would
                // otherwise build a WR with no remote Jetty.
                status = Status::InternalError(
                    "UB RM endpoint has no imported target for this "
                    "slot" LOC_MARK);
            }
        }
        if (status.ok() && jetty) {
            // C02 / T-10: one pooled attempt is exactly one single-WR post.
            // postOne never splits it into multiple posts and never
            // substitutes a second target; legacy keeps the vector post.
            const PostResult posted = adapter_->postOne(jetty, work);
            status = posted.status;
            posted_count = posted.posted_count;
            acceptance = posted.acceptance;
        }
        if (record->pending.task && record->pending.task->traceEnabled()) {
            record->pending.slice->notePostReturned(steadyNowNs());
        }
        logChipBinding(pending, route, worker_index, path, work, jetty,
                       posted_count, status);
        if (posted_count > 1) {
            LOG_EVERY_N(WARNING, 100)
                << "UB adapter reported an impossible posted_count "
                << posted_count << " for one WR; token " << record->core.token
                << " drains until a fence proves responsibility";
        }
        if (acceptance == PostAcceptance::kAccepted) {
            rail_monitor_->registerPath(path);
            if (!status.ok()) {
                LOG_EVERY_N(WARNING, 1000)
                    << "UB post returned an error after accepting the WR: "
                    << status.ToString();
            }
        }
        // Observation only: how often the claim window actually leaked a post
        // onto a path that had just been isolated (design §8.2, RK1 urgency).
        if (probe_manager_ != nullptr) {
            const uint64_t current =
                probe_key.valid()
                    ? probe_manager_->businessFaultEpoch(probe_key)
                    : probe_manager_->businessFaultEpoch(path);
            if (current != fault_epoch_snapshot) {
                post_on_isolated_path_.fetch_add(1, std::memory_order_relaxed);
            }
        }
        gate::onPostReturn(
            record->core,
            PostReturn{acceptance,
                       acceptance == PostAcceptance::kAccepted ? length : 0,
                       retryableStatus(status)},
            gate_ctx_);
    }
}

void UbWorkers::setControlExecutor(std::shared_ptr<ControlExecutor> executor) {
    control_executor_ = std::move(executor);
    control_executor_owned_ = false;
}

void UbWorkers::notePoolAvailable() {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        bumpLocked(DeferReason::kPoolIdle);
    }
    queue_cv_.notify_all();
}

void UbWorkers::noteColdPathReady() {
    // Runs on the cold-resolve control executor thread. A new ready endpoint is
    // added path capacity, so it can unblock every admission bucket - not just
    // the path bucket: a slice parked on quota (because the only *cached* rail
    // was saturated) must re-select and see the freshly resolved rail.
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        bumpLocked(DeferReason::kPathUnavailable);
        bumpLocked(DeferReason::kQuota);
        bumpLocked(DeferReason::kPoolIdle);
    }
    queue_cv_.notify_all();
}

void UbWorkers::startControlExecutor() {
    if (control_executor_) return;
    // Dedicated executor: draining a Jetty is a long-tail operation, so sharing
    // the queue with the drain chain would let a burst of drains starve the
    // deadline fences (and vice versa).
    auto executor =
        std::make_shared<ThreadedControlExecutor>("ub-control-latency", 4096);
    if (!executor->start()) {
        LOG(WARNING) << "UB cannot start the deadline-fence control executor; "
                        "fences will run on the poller";
        return;
    }
    control_executor_ = std::move(executor);
    control_executor_owned_ = true;
}

void UbWorkers::stopControlExecutor() {
    if (!control_executor_ || !control_executor_owned_) return;
    if (auto threaded = std::dynamic_pointer_cast<ThreadedControlExecutor>(
            control_executor_)) {
        threaded->stop();
    }
    control_executor_.reset();
    control_executor_owned_ = false;
}

void UbWorkers::noteControlJobFinished() {
    {
        std::lock_guard<std::mutex> lock(control_jobs_mutex_);
        if (control_jobs_pending_ != 0) --control_jobs_pending_;
    }
    control_jobs_cv_.notify_all();
}

void UbWorkers::drainPendingControlJobs() {
    std::unique_lock<std::mutex> lock(control_jobs_mutex_);
    // Not an unbounded silent wait: a provider quiesce that overruns its own
    // timeout must be visible in the log. The wait itself is deliberately not
    // abandoned on timeout: proceeding would let a queued fence run natively
    // while stop() is already tearing the same endpoints down, which the drain
    // contract (and INV-1's ordering) forbids. So: warn periodically, keep the
    // safety ordering.
    while (control_jobs_pending_ != 0) {
        const uint64_t pending = control_jobs_pending_;
        if (!control_jobs_cv_.wait_for(lock, std::chrono::seconds(5), [this] {
                return control_jobs_pending_ == 0;
            })) {
            LOG(WARNING) << "UB shutdown is waiting for " << pending
                         << " control job(s) (timeout fence / device retire); "
                            "a provider call is overrunning its timeout";
        }
    }
}

uint64_t UbWorkers::requestDeadlineNs(const PendingSlice& pending) const {
    if (!params_.honor_request_deadline || !pending.task) return 0;
    // Contract (tent/common/types.h): absolute steady_clock timestamp, 0 means
    // "no deadline"; both the engine and this file use steadyNowNs().
    return pending.task->request().deadline_ns;
}

bool UbWorkers::requestExpired(const PendingSlice& pending,
                               uint64_t now_ns) const {
    const uint64_t deadline = requestDeadlineNs(pending);
    return deadline != 0 && now_ns >= deadline;
}

void UbWorkers::expirePending(const PendingSlice& pending,
                              std::atomic<uint64_t>& counter) {
    if (!pending.slice) return;
    // Resolve as TIMEOUT without a cancellation request: requestCancellation()
    // would terminalize the slice as CANCELED, losing why it was dropped.
    if (pending.slice->tryResolveBeforePost(TIMEOUT)) {
        counter.fetch_add(1, std::memory_order_relaxed);
    }
}

void UbWorkers::enqueueTimeoutFence(
    const std::shared_ptr<BusinessRecord>& record) {
    if (!record) return;
    TimeoutFenceJob job{record->core.token, record, record->attempt.attempt};
    if (!control_executor_) {
        // Degraded path (no control thread). The only caller is scanTimeouts(),
        // which already holds endpoint_drain_mutex_ for its claim+enqueue
        // section, so this MUST use the locked variant: taking the mutex here
        // would re-enter a non-recursive std::mutex on the poller thread and
        // deadlock the first deadline timeout (exactly the legacy inline shape,
        // which had one lock for both steps).
        runTimeoutFenceLocked(job);
        return;
    }
    {
        std::lock_guard<std::mutex> lock(control_jobs_mutex_);
        ++control_jobs_pending_;
    }
    const Status submitted = control_executor_->submit([this, job] {
        runTimeoutFence(job);
        noteControlJobFinished();
    });
    if (!submitted.ok()) {
        noteControlJobFinished();
        timeout_fence_rejected_.fetch_add(1, std::memory_order_relaxed);
        // The record stays registered, but the provisional timeout mark must
        // be revoked or the next scan would skip it forever (the scan filters
        // timed_out): a scheduling failure is not fence evidence.
        bool still_registered = false;
        {
            std::lock_guard<std::mutex> lock(records_mutex_);
            auto it = records_.find(record->core.token);
            still_registered = it != records_.end() && it->second == record;
        }
        if (still_registered) gate::onFenceFailed(record->core);
        LOG_EVERY_N(WARNING, 100)
            << "UB timeout fence was not scheduled (" << submitted.ToString()
            << "); the record keeps its responsibility for the next scan";
        return;
    }
    timeout_fence_submitted_.fetch_add(1, std::memory_order_relaxed);
}

void UbWorkers::enqueueDeviceRetire(const UbContextPtr& context) {
    if (!context || !local_device_failure_handler_) return;
    // Only a genuinely failed context whose barrier has not run yet needs the
    // native cleanup. Without this guard the success-path call would enqueue
    // one job per successful poll (during the recovery cooldown as well).
    if (context->state() != UbContext::State::kFailed ||
        context->failureCleanupComplete()) {
        return;
    }
    const Topology::NicID local_nic = context->topologyId();
    {
        std::lock_guard<std::mutex> lock(device_retire_mutex_);
        // The poller observes a failed context on every poll; queueing one job
        // per observation would flood the executor.
        if (!device_retire_queued_.insert(local_nic).second) return;
    }
    auto finish = [this, local_nic] {
        {
            std::lock_guard<std::mutex> lock(device_retire_mutex_);
            device_retire_queued_.erase(local_nic);
        }
        noteControlJobFinished();
    };
    if (!control_executor_) {
        progressLocalDeviceFailure(context);
        finish();
        return;
    }
    {
        std::lock_guard<std::mutex> lock(control_jobs_mutex_);
        ++control_jobs_pending_;
    }
    const Status submitted = control_executor_->submit([this, context, finish] {
        progressLocalDeviceFailure(context);
        finish();
    });
    if (!submitted.ok()) {
        device_retire_rejected_.fetch_add(1, std::memory_order_relaxed);
        // Let a later poll try again instead of leaving the context failed
        // forever behind a dedupe entry.
        {
            std::lock_guard<std::mutex> lock(device_retire_mutex_);
            device_retire_queued_.erase(local_nic);
        }
        noteControlJobFinished();
        LOG_EVERY_N(WARNING, 100)
            << "UB device retirement was not scheduled ("
            << submitted.ToString() << "); the next poll retries it";
    }
}

void UbWorkers::handleLocalDeviceFailure(const UbContextPtr& context) {
    if (!context) return;
    const bool newly_failed = context->markUnavailable();
    if (!newly_failed) return;

    // The probe subsystem must stop probing this port as soon as its context
    // fails, regardless of whether a business cleanup handler is installed.
    if (probe_manager_ != nullptr) {
        probe_manager_->onContextUnavailable(context->topologyId());
    }

    if (!local_device_failure_handler_) {
        LOG(WARNING) << "UB device " << context->deviceInfo().topology_name
                     << " has no endpoint cleanup handler; automatic "
                        "reactivation is disabled";
        return;
    }
    // F6a2: only the native endpoint barrier moves off the poller. The state
    // transition and the PLM notification above stay synchronous so no new
    // post can target the failed device.
    enqueueDeviceRetire(context);
}

void UbWorkers::progressLocalDeviceFailure(const UbContextPtr& context) {
    if (!context || context->state() != UbContext::State::kFailed ||
        !local_device_failure_handler_) {
        return;
    }
    std::lock_guard<std::mutex> lock(local_device_failure_mutex_);
    if (context->state() != UbContext::State::kFailed) return;

    auto status = local_device_failure_handler_(context->topologyId());
    if (status.ok()) {
        // EndpointStore reports success only after every old endpoint has
        // reached Destroyed. This is the native-resource barrier required
        // before JFC health can reactivate the context.
        context->completeFailureCleanup();
        return;
    }
    LOG_EVERY_N(WARNING, 100)
        << "UB endpoint retirement after local device failure is pending: "
        << status.ToString();
}

WrFacts UbWorkers::makeWrFacts(const Completion& completion,
                                const BusinessRecord* record) {
    WrFacts facts;
    facts.completion_ns = steadyNowNs();
    facts.native_status = completion.native_status;
    facts.completed_bytes = completion.completed_bytes;
    switch (completion.category) {
        case CompletionCategory::SUCCESS:
            facts.outcome = CompletionOutcome::kSuccess;
            break;
        case CompletionCategory::TIMEOUT:
            facts.outcome = CompletionOutcome::kTimeout;
            break;
        case CompletionCategory::LOCAL_DEVICE_ERROR:
            facts.outcome = CompletionOutcome::kLocalDeviceError;
            break;
        case CompletionCategory::REMOTE_PATH_ERROR:
            facts.outcome = CompletionOutcome::kRemotePathError;
            break;
        case CompletionCategory::ENDPOINT_ERROR:
            facts.outcome = CompletionOutcome::kEndpointError;
            break;
        case CompletionCategory::MEMORY_ERROR:
            facts.outcome = CompletionOutcome::kMemoryError;
            break;
        case CompletionCategory::LOCAL_ACCESS_ERROR:
            facts.outcome = CompletionOutcome::kLocalAccessError;
            break;
        case CompletionCategory::UNKNOWN_ERROR:
            facts.outcome = CompletionOutcome::kUnknownError;
            break;
    }
    // T-11 / G-04 + T-13: strict completion-length check, delegated to the
    // versioned provider contract (C02 normalizeCompletionLength). A SUCCESS
    // completion whose reported byte count contradicts the submitted slice
    // length is a provider-contract violation: the attempt fails closed and
    // the member is retired (never recycled). Zero is judged only when the
    // contract declares kStrictMatch; with kZeroIsUnreported (B-03, no
    // versioned 0-length convention yet; E-03 owns the real semantic) it
    // stays an observation.
    if (facts.outcome == CompletionOutcome::kSuccess && record != nullptr &&
        record->pending.slice != nullptr && adapter_ != nullptr) {
        const auto requested = record->pending.slice->spec().length;
        size_t normalized = 0;
        const Status length_status = adapter_->normalizeCompletionLength(
            completion, requested, normalized);
        if (!length_status.ok()) {
            facts.outcome = CompletionOutcome::kLengthMismatch;
        } else if (normalized != 0) {
            // The contract proved a count: the facts carry the normalized
            // value so the gate's completed_bytes matches the verdict.
            facts.completed_bytes = static_cast<uint32_t>(normalized);
        }
    }
    return facts;
}

void UbWorkers::onSettle(CompletionRecord& record, LogicalOutcome outcome) {
    // The verdict is already published in the record. Delivery deliberately
    // waits for onOwners(): a retry must never be queued before the old owners
    // were released (D-8 / IN-7).
    // T-12 / D02: the settle line also carries the three-layer sidecar -
    // logical verdict, execution outcome and resource safety are independent
    // (a fence changes safety only, INV13), so the log shows all three.
    LOG_EVERY_N(INFO, 1000)
        << "UB completion settled: token=" << record.token
        << " kind=" << recordKindName(record.kind)
        << " path=" << recordPathText(record.path)
        << " generation=" << record.jetty_generation << " acceptance="
        << postAcceptanceName(record.acceptance.load(std::memory_order_relaxed))
        << " terminal=" << completionOutcomeName(record.terminal.outcome)
        << " outcome=" << logicalOutcomeName(outcome)
        << " execution=" << executionOutcomeKindName(record.executionOutcome())
        << " resources=" << resourceSafetyKindName(record.resourceSafety())
        << " opcode="
        << (record.opcode == RequestOpCode::kRead
                ? "read"
                : (record.opcode == RequestOpCode::kWrite ? "write" : "?"))
        << " retryable=" << (record.logical_retryable ? 1 : 0);
}

void UbWorkers::onFault(CompletionRecord& record, FaultKind kind) {
    // Called at most once per record; whichever exit claims fault_reported
    // first owns the health side effects (design §6.3).
    auto* business = static_cast<BusinessRecord*>(record.owner);
    if (business == nullptr) return;
    const uint64_t now = steadyNowNs();
    const auto report_error = [&](BusinessErrorKind kind) {
        const ProbePathKey evidence_key =
            business->probe_key.valid()
                ? business->probe_key
                : ProbePathKey{business->path.local_topology_id,
                               business->path.remote_segment_id,
                               business->path.remote_device_id};
        // Evidence of any other class breaks the local-access-error streak, so
        // only truly consecutive local access errors reach the threshold.
        if (record.terminal.outcome != CompletionOutcome::kLocalAccessError) {
            local_access_error_edges_.noteSuccess(evidence_key);
        }
        if (business->probe_key.valid()) {
            if (kind == BusinessErrorKind::kParamError) {
                if (param_error_edges_.noteError(business->probe_key)) {
                    LOG(WARNING)
                        << "UB declared edge invalidated after repeated "
                           "parameter/memory errors: peer="
                        << business->probe_key.segment_id
                        << " local_nic=" << business->probe_key.local_nic
                        << " remote_nic=" << business->probe_key.remote_nic;
                }
            } else {
                param_error_edges_.noteSuccess(business->probe_key);
            }
        }
        if (probe_manager_ == nullptr) return;
        if (business->probe_key.valid()) {
            probe_manager_->onBusinessPathError(business->probe_key, kind, now);
        } else {
            probe_manager_->onBusinessPathError(business->path, kind, now);
        }
        if (kind == BusinessErrorKind::kPathFault) {
            const ProbePathKey key = business->probe_key.valid()
                                         ? business->probe_key
                                         : ProbePathKey{
                                               business->path.local_topology_id,
                                               business->path.remote_segment_id,
                                               business->path.remote_device_id};
            if (!key.valid()) return;
            std::function<void(const ProbePathKey&)> hint;
            {
                std::lock_guard<std::mutex> lock(probe_hint_mutex_);
                hint = probe_refresh_hint_;
            }
            if (hint) hint(key);
        }
    };
    if (kind == FaultKind::kTimeout) {
        // Deadline evidence without a placeable completion. A late completion
        // resolves the same one-shot, so the rail sees exactly one timeout.
        business_deadline_timeouts_.fetch_add(1, std::memory_order_relaxed);
        if (business->deadline_from_request) {
            expired_inflight_.fetch_add(1, std::memory_order_relaxed);
        }
        rail_monitor_->recordTimeout(business->path, now);
        // A deadline timeout is the strongest path-fault evidence there is:
        // nothing completed and there is no native error code to attribute.
        // Feed the same isolation/probe chain as an adapter-level TIMEOUT,
        // otherwise "suspended with no CQE" - the one case that most needs
        // probe recovery - would never start a probe campaign.
        //
        // Deliberately NOT `endpoint_retirer_`: unlike the adapter-level
        // TIMEOUT, the timeout fence already fenced this specific Jetty, so
        // retiring the whole endpoint would amplify one budget overrun to a
        // device-wide retirement. Keep that difference instead of "aligning"
        // the two paths.
        report_error(BusinessErrorKind::kPathFault);
        const uint64_t age_us = now > business->posted_ns
                                    ? (now - business->posted_ns) / 1000ULL
                                    : 0ULL;
        LOG_EVERY_N(WARNING, 100)
            << "UB business deadline timeout: token=" << record.token
            << " task="
            << reinterpret_cast<uint64_t>(business->pending.task.get())
            << " slice=" << business->attempt.slice_id
            << " attempt=" << business->attempt.attempt
            << " local_nic=" << record.path.local_nic
            << " remote_device=" << record.path.remote_nic
            << " remote_segment=" << record.path.segment_id
            << " jetty_gen=" << record.jetty_generation
            << " lane_gen=" << business->pooled_lane.lane_generation
            << " posted_age_us=" << age_us
            << " deadline_us=" << params_.slice_timeout_ms * 1000ULL;
        return;
    }
    const char* category = "unknown";
    switch (record.terminal.outcome) {
        case CompletionOutcome::kRemotePathError:
            category = "path_fault";
            break;
        case CompletionOutcome::kTimeout:
            category = "timeout";
            break;
        case CompletionOutcome::kMemoryError:
            category = "param_error";
            break;
        case CompletionOutcome::kLengthMismatch:
            // Provider contract violation, not a path fault: the member is
            // retired by the finalize disposition, the path stays eligible.
            category = "length_mismatch";
            break;
        case CompletionOutcome::kLocalAccessError:
            category = "local_access_error";
            break;
        case CompletionOutcome::kLocalDeviceError:
            category = "context_failure";
            break;
        case CompletionOutcome::kEndpointError:
            category = "lane_error";
            break;
        case CompletionOutcome::kUnknownError:
            category = "unknown";
            break;
        case CompletionOutcome::kSuccess:
            category = "success";
            break;
    }
    LOG_EVERY_N(WARNING, 20)
        << "UB business error: token=" << record.token
        << " task=" << reinterpret_cast<uint64_t>(business->pending.task.get())
        << " slice=" << business->attempt.slice_id
        << " attempt=" << business->attempt.attempt
        << " kind=" << recordKindName(record.kind)
        << " local_nic=" << record.path.local_nic
        << " remote_device=" << record.path.remote_nic
        << " remote_segment=" << record.path.segment_id << " acceptance="
        << postAcceptanceName(record.acceptance.load(std::memory_order_relaxed))
        << " terminal=" << completionOutcomeName(record.terminal.outcome)
        << " category=" << category << " jetty_gen=" << record.jetty_generation
        << " lane_gen=" << business->pooled_lane.lane_generation << " pool_gen="
        << (business->endpoint && business->endpoint->context()
                ? business->endpoint->context()->incarnation()
                : 0);
    switch (record.terminal.outcome) {
        case CompletionOutcome::kLocalDeviceError:
            if (business->endpoint && business->endpoint->context()) {
                handleLocalDeviceFailure(business->endpoint->context());
            }
            if (probe_manager_ != nullptr) {
                // kContextFailure disables every path on the port; the PLM fans
                // it out to onContextUnavailable().
                report_error(BusinessErrorKind::kContextFailure);
            }
            rail_monitor_->recordError(business->path, now);
            if (endpoint_retirer_) endpoint_retirer_(business->endpoint);
            return;
        case CompletionOutcome::kRemotePathError:
            if (probe_manager_ != nullptr) {
                report_error(BusinessErrorKind::kPathFault);
            }
            rail_monitor_->recordError(business->path, now);
            if (endpoint_retirer_) endpoint_retirer_(business->endpoint);
            return;
        case CompletionOutcome::kEndpointError:
            if (probe_manager_ != nullptr) {
                report_error(BusinessErrorKind::kLaneError);
            }
            rail_monitor_->recordError(business->path, now);
            if (endpoint_retirer_) endpoint_retirer_(business->endpoint);
            return;
        case CompletionOutcome::kLocalAccessError: {
            // A link-down can surface as a local access error, but so can a
            // local token/permission problem, and URMA does not distinguish
            // the two. Only ProbeParams::failure_threshold consecutive errors
            // on the same path become path-fault evidence; a genuine
            // token/permission error therefore never isolates a path on its
            // first occurrence, while a real link-down reaches the threshold
            // within a few completions.
            const ProbePathKey key =
                business->probe_key.valid()
                    ? business->probe_key
                    : ProbePathKey{business->path.local_topology_id,
                                   business->path.remote_segment_id,
                                   business->path.remote_device_id};
            if (probe_manager_ != nullptr &&
                local_access_error_edges_.noteError(key)) {
                report_error(BusinessErrorKind::kPathFault);
            }
            rail_monitor_->recordError(business->path, now);
            if (endpoint_retirer_) endpoint_retirer_(business->endpoint);
            return;
        }
        case CompletionOutcome::kMemoryError:
            if (probe_manager_ != nullptr) {
                report_error(BusinessErrorKind::kParamError);
            }
            rail_monitor_->recordError(business->path, now);
            return;
        case CompletionOutcome::kLengthMismatch:
            // T-11 / G-04: a length mismatch is a provider contract
            // violation on this lane, not evidence against the path or the
            // peer (INV17: single member evidence never scales up). The
            // rail is billed and the member itself is retired through the
            // finalize disposition; no probe campaign is triggered.
            rail_monitor_->recordError(business->path, now);
            return;
        case CompletionOutcome::kUnknownError:
            if (probe_manager_ != nullptr) {
                report_error(BusinessErrorKind::kUnknown);
            }
            rail_monitor_->recordError(business->path, now);
            return;
        case CompletionOutcome::kTimeout:
            // Adapter-level TIMEOUT category (not the deadline scan).
            if (probe_manager_ != nullptr) {
                report_error(BusinessErrorKind::kPathFault);
            }
            rail_monitor_->recordTimeout(business->path, now);
            if (endpoint_retirer_) endpoint_retirer_(business->endpoint);
            return;
        case CompletionOutcome::kSuccess:
            return;
    }
}

void UbWorkers::onOwners(CompletionRecord& record,
                         OwnerDisposition disposition) {
    auto* business = static_cast<BusinessRecord*>(record.owner);
    if (business == nullptr) return;
    const bool traced = ubTaskTraceClocksEnabled() && business->pending.task &&
                        business->pending.task->traceEnabled();
    switch (disposition) {
        case OwnerDisposition::kReturn:
            // §6.8 order: release the lease/outstanding accounting first, then
            // the quota, then the segment references, and only then deliver the
            // logical result. Anything else could admit a new attempt while the
            // old one still holds capacity.
            releaseOwnerResources(*business, disposition);
            recordSuccessEvidence(*business);
            break;
        case OwnerDisposition::kFinalize:
            releaseOwnerResources(*business, disposition);
            break;
        case OwnerDisposition::kReject:
            // The legacy not-accepted rollback: free the accounting, bill the
            // rail, retire the endpoint, then deliver FAILED/retryable.
            releaseOwnerResources(*business, disposition);
            rail_monitor_->recordError(business->path, steadyNowNs());
            if (endpoint_retirer_) endpoint_retirer_(business->endpoint);
            break;
    }
    // This closes the post-release health phase. Fault evidence may already
    // have been reported by the gate before the owner callback.
    if (traced) business->pending.slice->noteRailRecorded(steadyNowNs());
    // §6.8 steps 3-4: drop the target/segment/buffer references after the quota
    // accounting and before the slice may be resubmitted.
    business->local_segment.reset();
    business->remote_segment.reset();
    business->endpoint.reset();
    // Registry erase belongs to the completion claimant, never to the post side
    // (D-3 / IN-4). Duplicate completions that arrive after this point are
    // accounted as unknown tokens.
    eraseRecord(record.token, business);
    deliverSettlement(*business);
}

void UbWorkers::onBlocked(CompletionRecord& record, BlockReason reason) {
    // Observational only: the gate already maintains gate_blocked_by_*.
    if (params_.observability.verbose_events || VLOG_IS_ON(1)) {
        if (params_.observability.verbose_events) {
            LOG(INFO)
                << "UB completion gate blocked: token=" << record.token
                << " kind=" << recordKindName(record.kind)
                << " path=" << recordPathText(record.path)
                << " generation=" << record.jetty_generation << " acceptance="
                << postAcceptanceName(
                       record.acceptance.load(std::memory_order_relaxed))
                << " blocked_by=" << blockReasonName(reason)
                << " post_returned="
                << (record.post_returned.load(std::memory_order_acquire) ? 1
                                                                         : 0)
                << " early_cqe="
                << ((record.wr_terminal.load(std::memory_order_acquire) &&
                     !record.post_returned.load(std::memory_order_acquire))
                        ? 1
                        : 0)
                << " handler_refs="
                << record.handler_refs.load(std::memory_order_relaxed)
                << " fault="
                << (record.fault_reported.load(std::memory_order_relaxed) ? 1
                                                                          : 0);
        } else {
            VLOG(1) << "UB completion gate blocked: token=" << record.token
                    << " kind=" << recordKindName(record.kind)
                    << " path=" << recordPathText(record.path)
                    << " generation=" << record.jetty_generation
                    << " acceptance="
                    << postAcceptanceName(
                           record.acceptance.load(std::memory_order_relaxed))
                    << " blocked_by=" << blockReasonName(reason)
                    << " post_returned="
                    << (record.post_returned.load(std::memory_order_acquire)
                            ? 1
                            : 0)
                    << " early_cqe="
                    << ((record.wr_terminal.load(std::memory_order_acquire) &&
                         !record.post_returned.load(std::memory_order_acquire))
                            ? 1
                            : 0)
                    << " handler_refs="
                    << record.handler_refs.load(std::memory_order_relaxed)
                    << " fault="
                    << (record.fault_reported.load(std::memory_order_relaxed)
                            ? 1
                            : 0);
        }
    }
}

void UbWorkers::onDuplicate(CompletionRecord& record) {
    LOG_EVERY_N(WARNING, 1000)
        << "UB duplicate completion ignored: token=" << record.token
        << " path=" << recordPathText(record.path)
        << " generation=" << record.jetty_generation;
}

void UbWorkers::scanTimeouts() {
    // F6a + S1-2: pooled and legacy records are claimed separately. The
    // pooled branch never fences on the scan thread and never touches the
    // shared endpoint drain mutex: deadline + post returned + no active
    // handler -> the gate marks the timeout once -> beginAsyncRetire()
    // (pool lock only, no provider call, no hardware wait) -> the poller
    // continues immediately. The legacy branch keeps the original claim +
    // enqueue section under endpoint_drain_mutex_ so stop()'s barrier still
    // proves no fence job can appear after it; the pooled registrations get
    // their own short lock (pooled_retire_mutex_) that stop() takes as the
    // same barrier.
    if (!timeout_scans_enabled_.load(std::memory_order_acquire)) return;
    const uint64_t now = steadyNowNs();
    std::vector<std::shared_ptr<BusinessRecord>> expired;
    {
        std::lock_guard<std::mutex> lock(records_mutex_);
        for (const auto& [_, record] : records_) {
            if (record->deadline_ns <= now &&
                !record->core.timed_out.load(std::memory_order_acquire)) {
                expired.push_back(record);
            }
        }
    }
    std::vector<std::shared_ptr<BusinessRecord>> legacy;
    for (const auto& record : expired) {
        // D-7: a record whose native post has not returned is not fenced yet.
        // Marking it now would let the scan race a post call that is still
        // using the record's segments; the next scan picks it up.
        if (record->core.handler_refs.load(std::memory_order_acquire) != 0) {
            gate_ctx_.stats.timeout_deferred_by_post_return.fetch_add(
                1, std::memory_order_relaxed);
            continue;
        }
        if (record->pool) {
            // S1-2 pooled branch: only the claim + registration section is
            // covered by the short registration lock; it never covers a
            // provider call (there is none) and never waits on hardware.
            {
                std::lock_guard<std::mutex> retire_lock(pooled_retire_mutex_);
                if (!timeout_scans_enabled_.load(std::memory_order_acquire)) {
                    return;
                }
                // One-shot mark. The fault side effects stay unclaimed until
                // there is evidence: a revoked timeout must not swallow the
                // real fault (IN-11).
                if (!gate::onTimeout(record->core)) continue;
                registerPooledTimeoutRetire(record);
            }
            continue;
        }
        // Only unpooled records use the legacy timeout fence. A pooled member
        // without a working controller is isolated, never synchronously fenced.
        legacy.push_back(record);
    }
    if (legacy.empty()) return;
    std::lock_guard<std::mutex> drain_lock(endpoint_drain_mutex_);
    for (const auto& record : legacy) {
        // Re-check under the drain mutex: stop() disables scans and takes
        // this mutex as its barrier, so no claim can happen behind it.
        if (!timeout_scans_enabled_.load(std::memory_order_acquire)) break;
        if (!gate::onTimeout(record->core)) continue;
        enqueueTimeoutFence(record);
    }
}

void UbWorkers::registerPooledTimeoutRetire(
    const std::shared_ptr<BusinessRecord>& record) {
    // S1-2: start phase one of the two-phase retirement. The identity was
    // snapshotted while the lease was valid; the lease itself is never read
    // here (the completion path may hand it over concurrently).
    if (!record || !record->pool) return;
    const Status begun = record->pool->beginAsyncRetire(
        record->pooled_identity, "slice timeout");
    if (begun.ok()) {
        pooled_async_retire_submitted_.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    pooled_async_retire_rejected_.fetch_add(1, std::memory_order_relaxed);
    // Registration failure is not fence evidence. Keep the provisional
    // timeout and all request/MR/credit ownership until a real completion or
    // shutdown proves safety. The pool quarantines a rejected retirement;
    // never reintroduce quiesce (or an inline fence) on the runtime Poll path.
    LOG_EVERY_N(WARNING, 100)
        << "UB pooled timeout isolated after async retire rejection; "
           "responsibility retained until completion/shutdown: "
        << begun.ToString();
}

void UbWorkers::onPooledFenceProven(const LaneRefKey& lane,
                                    uint64_t retirement_epoch) {
    // S1-3: the drain controller proved the hardware retirement fence
    // (marker + empty software SQ + successful finishDrain). Settle the
    // matching record through the same gate path a proven timeout fence
    // used; the fence evidence then settles TIMEOUT and finalizes once
    // (§6.7). Only a record the timeout scan already marked is settled: the
    // proof alone is fence evidence, never timeout evidence (R4/IN-11), so
    // a record that is still unmarked (its drain was started by the fault
    // path) keeps waiting for its natural error completion. Idempotent: a
    // record that already settled through a natural CQE is not registered
    // any more and this call is a no-op.
    std::shared_ptr<BusinessRecord> record;
    {
        std::lock_guard<std::mutex> lock(records_mutex_);
        for (const auto& [_, candidate] : records_) {
            if (candidate->pool &&
                candidate->context_incarnation == lane.context_incarnation &&
                candidate->pooled_lane.lane_generation ==
                    lane.lane_generation) {
                record = candidate;
                break;
            }
        }
    }
    if (!record) return;
    // The retirement epoch published by the controller must be exactly the
    // one the record's identity snapshot saw plus the single retirement
    // bump; evidence of another retirement generation must not settle this
    // record.
    if (record->pooled_identity.valid() &&
        retirement_epoch != record->pooled_identity.lease_epoch + 1) {
        return;
    }
    // Gate stores the proof until the last concurrent handler leaves.
    if (!record->core.timed_out.load(std::memory_order_acquire)) {
        // R4: the timeout scan never claimed this record, so the proof belongs
        // to a retirement the fault path started (retireFaulted after a real
        // error completion). The record settles through its natural error
        // completion; claiming the provisional TIMEOUT here would decide the
        // record as timed out and swallow the real fault's side effects
        // (IN-11). The proof is fence evidence, never timeout evidence by
        // itself.
        return;
    }
    // Production always arrives here already marked: the timeout scan
    // claimed the provisional TIMEOUT before beginAsyncRetire() registered
    // the drain (the scan is the only timed_out writer on this path).
    // The erase and the "is this record still mine?" check happen in one
    // critical section: if a drained completion already claimed and disposed
    // of the record, this proof must not release the owners again (IN-4).
    // onOwners erases only after handler and resource settlement.
    gate::onFenceProven(record->core, *this, gate_ctx_);
}

void UbWorkers::runTimeoutFence(const TimeoutFenceJob& job) {
    std::lock_guard<std::mutex> drain_lock(endpoint_drain_mutex_);
    runTimeoutFenceLocked(job);
}

void UbWorkers::runTimeoutFenceLocked(const TimeoutFenceJob& job) {
    // Precondition: endpoint_drain_mutex_ is held by the caller (either the
    // control executor's runTimeoutFence wrapper or scanTimeouts' inline
    // degraded path).
    const std::shared_ptr<BusinessRecord>& record = job.record;
    if (!record) return;
    std::vector<Completion> drained;
    Status status;
    JettyPtr pooled_jetty;
    if (record->pool && record->lease.valid()) {
        // D-14 / W3-IN-10: in pooled mode the fence target is the leased
        // member's Jetty. `endpoint->jetty(worker_index)` belongs to another,
        // unused Jetty set and fencing it would prove nothing.
        const auto member = record->lease.member();
        pooled_jetty = member ? member->jetty : nullptr;
    }
    if (pooled_jetty) {
        status = adapter_->quiesceJetty(pooled_jetty, params_.slice_timeout_ms,
                                        drained);
    } else if (record->pool) {
        status = Status::InvalidArgument(
            "Timed-out pooled UB WR has no leased Jetty" LOC_MARK);
    } else {
        status =
            record->endpoint
                ? record->endpoint->quiesce(params_.slice_timeout_ms, drained)
                : Status::InvalidArgument(
                      "Timed-out UB WR has no endpoint" LOC_MARK);
    }
    // Even a partial/failed fence may have returned valid WR completions; they
    // must never be lost and must be settled by the same dispatcher.
    for (const auto& completion : drained) {
        dispatchCompletion(completion, record->core.path.local_nic);
    }
    if (!status.ok()) {
        // The pooled path keeps the endpoint alive: the member is the only
        // resource that can be at fault, and the record stays registered so a
        // later scan retries the fence.
        if (!record->pool) rememberEndpointDrain(record->endpoint);
        LOG_EVERY_N(ERROR, 100)
            << "Cannot establish UB timeout drain fence: " << status.ToString();
        // Leave the token and all resource references alive. A natural
        // completion can still resolve it safely; otherwise a later scan
        // retries the native fence.
        bool still_registered = false;
        {
            std::lock_guard<std::mutex> lock(records_mutex_);
            auto it = records_.find(record->core.token);
            still_registered = it != records_.end() && it->second == record;
        }
        if (still_registered) gate::onFenceFailed(record->core);
        return;
    }
    if (!record->pool) {
        forgetEndpointDrain(record->endpoint);
        if (endpoint_retirer_) endpoint_retirer_(record->endpoint);
    }
    // The erase and the "is this record still mine?" check happen in one
    // critical section: if a drained completion already claimed and disposed of
    // the record, this fence must not release the owners again (IN-4).
    eraseRecord(record->core.token, record.get());
    // quiesce() is the proof that retry cannot overlap old DMA. The fence
    // evidence then settles TIMEOUT and finalizes once (§6.7).
    gate::onFenceProven(record->core, *this, gate_ctx_);
}

bool UbWorkers::settleDrainedWr(const Completion& completion,
                                uint64_t jfc_index) {
    (void)jfc_index;
    if (completion.token == 0) return false;
    // A software-flush WR is a WR the provider accepted but never completed. It
    // settles through the same gate as a real CQE, exactly once. Looking the
    // record up here and settling it directly keeps two properties that routing
    // through dispatchCompletion() could not:
    //   - a token that was already claimed and disposed is reported as "not
    //     settled" instead of being counted as an unknown token (it is a
    //     duplicate of a settled WR, not a topology fault);
    //   - the one-shot gate claim (cr_claimed / finalize_claimed) is still the
    //     exactly-once authority, so a concurrent disposal cannot double
    //     release even if it happens after the lookup.
    auto record = findRecord(completion.token);
    if (!record) return false;
    if (probe_manager_ != nullptr && isProbeToken(completion.token)) {
        // Namespace first, exactly like dispatchCompletion().
        (void)probe_manager_->onProbeCompletion(completion);
        return true;
    }
    gate::HandlerRef handler(record->core, *this, gate_ctx_);
    // Same T-11/G-04 strict length check as the poller path: a drained WR
    // whose reported byte count contradicts the request fails closed too.
    gate::onRealCr(record->core, makeWrFacts(completion, record.get()), *this,
                   gate_ctx_);
    return true;
}

bool UbWorkers::pooledLaneConverged(const LaneRefKey& lane) const {
    if (lane.lane_generation == 0) return true;
    std::lock_guard<std::mutex> lock(records_mutex_);
    auto refs = pooled_lane_refs_.find(lane);
    return refs == pooled_lane_refs_.end() || refs->second == 0;
}

std::shared_ptr<UbWorkers::BusinessRecord> UbWorkers::findRecord(
    uint64_t token, uint64_t* locked_ns) const {
    // The registry lock is only held to take a shared_ptr; every consumer works
    // on the reference outside the lock (design §5.6 rule 2).
    std::lock_guard<std::mutex> lock(records_mutex_);
    if (locked_ns) *locked_ns = steadyNowNs();
    auto it = records_.find(token);
    return it == records_.end() ? nullptr : it->second;
}

void UbWorkers::releaseOwnerResources(BusinessRecord& record,
                                      OwnerDisposition disposition) {
    mooncake::transfer_diag::Scope perf_scope_SD_TENT_RELEASE(
        PerfKey::SD_TENT_RELEASE);
    // Exactly one call per record: the gate's claim bit already guaranteed it
    // (W3-IN-1). Order is fixed: endpoint accounting, quota, pool member,
    // credit, K slot (design §10.1).
    const size_t length =
        record.pending.slice ? record.pending.slice->spec().length : 0;
    const bool traced = ubTaskTraceClocksEnabled() && record.pending.task &&
                        record.pending.task->traceEnabled();
    if (record.endpoint) {
        record.endpoint->releaseOutstanding(length);
        if (traced) record.pending.slice->noteEndpointReleased(steadyNowNs());
    }
    if (record.quota.valid()) {
        (void)quota_->release(record.quota);
        if (traced) record.pending.slice->noteQuotaReleased(steadyNowNs());
    }
    bool pool_woken = false;
    if (record.pool && record.lease.valid()) {
        if (disposition == OwnerDisposition::kFinalize) {
            // A first real error, a proven timeout or a shutdown bottom-out:
            // the member is retired permanently and never re-enters the LIFO
            // stack (INV07). The pool is the arbiter, so a pool that is already
            // stopping also ends here.
            const RecordDropReason drop =
                record.core.orphan_reason.load(std::memory_order_acquire);
            const std::string reason =
                drop != RecordDropReason::kNone
                    ? recordDropReasonName(drop)
                    : completionOutcomeName(record.core.terminal.outcome);
            // A real error completion must pass the hardware retirement fence
            // (modify ERROR -> flush-done -> software flush) before the member
            // may be reset and deleted (design §7.2 rule 5). A proven timeout
            // fence and the shutdown bottom-out already fenced the member, so
            // they must not pay for a second, blocking provider call.
            const bool hardware_fault =
                drop == RecordDropReason::kCompletionError ||
                (drop == RecordDropReason::kNone &&
                 record.core.terminal.outcome != CompletionOutcome::kSuccess &&
                 record.core.terminal.outcome != CompletionOutcome::kTimeout);
            (void)record.pool->retireFaulted(std::move(record.lease), reason,
                                             hardware_fault);
            pooled_retire_.fetch_add(1, std::memory_order_relaxed);
        } else {
            // kReturn and kReject both hand the member back: a rejected post
            // never crossed the native boundary, so the member is clean
            // (W3-IN-2). The pool turns a return into a retirement by itself
            // when it is stopping.
            (void)record.pool->returnOnce(std::move(record.lease),
                                          /*gate_passed=*/true);
            pooled_return_.fetch_add(1, std::memory_order_relaxed);
        }
        // Credit is released after the member: the token is bound to the
        // member's JFC, so releasing it first would let the ledger admit a new
        // WR for a JFC whose previous member is still not back (design §10.1).
        if (auto credits = record.pool->creditLedger()) {
            credits->release(record.credit_jfc_index, record.credit_token);
        }
        pool_woken = true;
    }
    // W3-IN-5: the task-level K slot ends exactly here, i.e. with the end of
    // native responsibility for this attempt - never before onOwners.
    if (record.attempt_slot_held) {
        record.attempt_slot_held = false;
        if (record.pending.task) record.pending.task->releaseAttemptSlot();
    }
    // W3-IN-7: the ledger is decremented at the same point as the quota
    // release, with the same path the publish used, so the pair always
    // balances. C04 replaces the ledger with the registry charge for pooled
    // RM; releasing the charge here is the same linearization point.
    if (record.path_charge.valid()) {
        record.path_charge = UbPathLoadCharge{};
    } else if (record.path.valid()) {
        path_load_.onFinalize(record.path, length);
    }
    // Wake exactly the buckets this release unblocked (design §7.4). The quota
    // release and the K release happen for every record; a pool return wakes
    // the pool bucket only on the pooled path.
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        bumpLocked(DeferReason::kTaskPermit);
        bumpLocked(DeferReason::kQuota);
        if (pool_woken) bumpLocked(DeferReason::kPoolIdle);
    }
    queue_cv_.notify_all();
    if (traced) record.pending.slice->noteResourcesReleased(steadyNowNs());
}

void UbWorkers::eraseRecord(uint64_t token, const BusinessRecord* record) {
    bool erased = false;
    {
        std::lock_guard<std::mutex> lock(records_mutex_);
        auto it = records_.find(token);
        if (it != records_.end() && it->second.get() == record) {
            records_.erase(it);
            const uint64_t generation = record->pooled_lane.lane_generation;
            if (generation != 0 && record->context_incarnation != 0) {
                auto refs = pooled_lane_refs_.find(
                    LaneRefKey{record->context_incarnation, generation});
                if (refs != pooled_lane_refs_.end()) {
                    if (refs->second <= 1) {
                        pooled_lane_refs_.erase(refs);
                    } else {
                        --refs->second;
                    }
                }
            }
            erased = true;
        }
    }
    if (erased) inflight_cv_.notify_all();
}

void UbWorkers::deliverSettlement(BusinessRecord& record) {
    // The verdict was decided under the settle claim; this is delivery only
    // (D-8 / IN-7), so a retry can never be queued before the memory is safe.
    TransferStatusEnum outcome = FAILED;
    size_t bytes = 0;
    bool retryable = false;
    switch (record.core.logical_outcome) {
        case LogicalOutcome::kCompleted:
            outcome = COMPLETED;
            bytes = record.pending.slice->spec().length;
            break;
        case LogicalOutcome::kTimeout:
            outcome = TIMEOUT;
            retryable = record.core.logical_retryable;
            break;
        case LogicalOutcome::kFailed:
        case LogicalOutcome::kCanceled:
            // A provably unposted WR keeps the legacy wire result: upstream §8
            // freezes "post definitely not accepted" as FAILED/NotExecuted, so
            // W2 does not turn it into CANCELED even though the gate classifies
            // the logical result as not executed.
            outcome = FAILED;
            retryable = record.core.logical_retryable;
            break;
        case LogicalOutcome::kPending:
            return;
    }
    const auto resolution = record.pending.slice->resolveAttempt(
        record.attempt, outcome, bytes, retryable);
    if (resolution == UbAttemptResolution::kRetryScheduled) {
        enqueueRetry(record.pending);
    }
}

void UbWorkers::recordSuccessEvidence(BusinessRecord& record) {
    // Success evidence feeds the probe health state machine and the rail EWMA.
    // It is recorded once, under the normal-return claim, in the same order the
    // baseline used (owners released first, then resolve).
    const uint64_t now = steadyNowNs();
    const uint64_t latency =
        now >= record.posted_ns ? now - record.posted_ns : 0;
    if (record.probe_key.valid()) {
        param_error_edges_.noteSuccess(record.probe_key);
    }
    local_access_error_edges_.noteSuccess(
        record.probe_key.valid()
            ? record.probe_key
            : ProbePathKey{record.path.local_topology_id,
                           record.path.remote_segment_id,
                           record.path.remote_device_id});
    if (probe_manager_ != nullptr) {
        if (record.probe_key.valid()) {
            probe_manager_->onBusinessPathSuccess(record.probe_key, now);
        } else {
            probe_manager_->onBusinessPathSuccess(record.path, now);
        }
    }
    rail_monitor_->recordSuccess(
        record.path, record.pending.slice->spec().length, latency, now);
}

void UbWorkers::rememberEndpointDrain(
    const std::shared_ptr<UbEndpoint>& endpoint) {
    if (!endpoint) return;
    std::lock_guard<std::mutex> lock(records_mutex_);
    draining_endpoints_[endpoint->generation()] = endpoint;
}

void UbWorkers::forgetEndpointDrain(
    const std::shared_ptr<UbEndpoint>& endpoint) {
    if (!endpoint) return;
    std::lock_guard<std::mutex> lock(records_mutex_);
    auto it = draining_endpoints_.find(endpoint->generation());
    if (it != draining_endpoints_.end() && it->second == endpoint) {
        draining_endpoints_.erase(it);
    }
}

void UbWorkers::failUnposted(const PendingSlice& pending,
                             TransferStatusEnum outcome) {
    if (pending.slice) (void)pending.slice->tryResolveBeforePost(outcome);
}

uint64_t UbWorkers::nextCompletionToken() {
    uint64_t token = next_token_.fetch_add(1, std::memory_order_relaxed);
    if (token == 0) token = next_token_.fetch_add(1, std::memory_order_relaxed);
    return token;
}

}  // namespace mooncake::tent::ub
