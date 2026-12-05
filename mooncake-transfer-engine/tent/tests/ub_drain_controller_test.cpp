// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Asynchronous pooled-Jetty drain chain tests
// (design docs/analyze/tent-ub-async-drain-design.md §11.1).
//
// Everything here is deterministic: the fake adapter answers every drain
// primitive from injected state, the control executor runs tasks only when the
// test says so, and the clock is a counter.

#include <gtest/gtest.h>

#include <chrono>
#include <atomic>
#include <cstdint>
#include <deque>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "tent/transport/ub/admission.h"
#include "tent/transport/ub/send_jetty_pool.h"
#include "tent/transport/ub/control_executor.h"
#include "tent/transport/ub/jetty_drain_controller.h"
#include "tent/transport/ub/jfc.h"
#include "tent/transport/ub/native_budget.h"
#include "tent/transport/ub/tombstone.h"
#include "ub_fake_urma.h"

namespace mooncake {
namespace tent {
namespace ub {
namespace {

// The control executor never runs a task behind the test's back: immediate
// tasks are drained by pump(), the re-armed tick is fired explicitly.
class ManualControlExecutor final : public ControlExecutor {
   public:
    Status submit(Task task) override {
        if (reject_submits_) {
            return Status::TooManyRequests("injected control queue full");
        }
        immediate_.push_back(std::move(task));
        return Status::OK();
    }
    Status scheduleAfter(uint64_t, Task task) override {
        delayed_.push_back(std::move(task));
        return Status::OK();
    }
    bool running() const override { return true; }
    void setRejectSubmits(bool reject) { reject_submits_ = reject; }

    size_t pumpImmediate() {
        size_t ran = 0;
        while (!immediate_.empty()) {
            auto task = std::move(immediate_.front());
            immediate_.pop_front();
            if (task) task();
            ++ran;
        }
        return ran;
    }
    size_t fireTimers() {
        std::deque<Task> timers = std::move(delayed_);
        delayed_.clear();
        size_t ran = 0;
        for (auto& task : timers) {
            if (task) task();
            ++ran;
        }
        return ran;
    }
    size_t pendingImmediate() const { return immediate_.size(); }
    size_t pendingTimers() const { return delayed_.size(); }

   private:
    std::deque<Task> immediate_;
    std::deque<Task> delayed_;
    bool reject_submits_{false};
};

// One pooled member with its drain chain attached to a manual executor.
class DrainHarness {
   public:
    explicit DrainHarness(bool async_drain = true, bool with_controller = true,
                          size_t extra = 1, bool background_delete = false) {
        adapter_ = std::make_shared<fake::FakeUrmaAdapter>(fake::fakeDevice());
        (void)adapter_->initialize();
        adapter_->setAutoBindCreatedJetties(true);
        (void)adapter_->openContext(fake::fakeDevice(), context_);
        JfcPtr handle;
        (void)adapter_->createJfc(context_, JfcOptions{}, handle);
        jfc_handle_ = handle;
        jfcs_.push_back(std::make_shared<UbJfc>(0, adapter_, handle));
        credits_ = std::make_shared<JfcCreditLedger>();
        (void)credits_->install(0, 16);
        budget_ = std::make_shared<NativeBudget>();
        (void)budget_->configure(kDeviceKey, /*verified=*/64,
                                 /*configured=*/8,
                                 /*replacement_reserve=*/2);
        tombstones_ = std::make_shared<TombstoneTable>(32);

        SendJettyPoolOptions pool_options;
        pool_options.desired_serving = 1;
        pool_options.refill_extra_size = extra;
        pool_options.background_delete = background_delete;
        pool_options.stop_timeout_ms = 20;
        pool_options.max_creating = 1;
        pool_options.retire_timeout_ms = 1000;
        pool_options.cooldown_ms = 1;
        pool_options.refill_interval_ms = 1;
        pool_options.quarantine_budget = 64;
        pool_options.tombstones = tombstones_;
        pool_options.async_drain = async_drain;
        pool_options.drain_flush_batch = 8;
        pool_options.drain_quarantine_threshold = 3;
        pool_ = std::make_shared<SendJettyPool>(adapter_, context_, jfcs_,
                                                    budget_, kDeviceKey,
                                                    credits_, pool_options);
        (void)pool_->prefill(key(), 1);
        if (with_controller) attachController();
    }

    ~DrainHarness() {
        pool_->beginStop();
        (void)pool_->drainIdle();
        (void)pool_->drainQuarantined();
    }

    [[nodiscard]] SendJettyPool& pool() { return *pool_; }
    [[nodiscard]] fake::FakeUrmaAdapter& adapter() { return *adapter_; }
    [[nodiscard]] std::shared_ptr<fake::FakeUrmaAdapter> adapterPtr() {
        return adapter_;
    }
    [[nodiscard]] NativeBudget& budget() { return *budget_; }
    [[nodiscard]] TombstoneTable& tombstones() { return *tombstones_; }
    [[nodiscard]] JfcCreditLedger& credits() { return *credits_; }
    [[nodiscard]] JettyDrainController& controller() { return *controller_; }
    [[nodiscard]] const JfcPtr& jfcHandle() const { return jfc_handle_; }
    [[nodiscard]] DrainStats drainStats() const { return controller_->stats(); }
    [[nodiscard]] const std::vector<uint64_t>& settledTokens() const {
        return settled_tokens_;
    }
    [[nodiscard]] size_t quarantineCallbacks() const {
        return quarantine_callbacks_;
    }

    void setConverged(bool converged) { converged_ = converged; }
    void setSettleReturns(bool returns) { settle_returns_ = returns; }
    void advance(uint64_t delta_ns) { now_ns_ += delta_ns; }
    [[nodiscard]] uint64_t now() const { return now_ns_; }

    // Runs every queued control task. A full chain resolves in one pump when
    // the provider answers synchronously (fake adapter).
    void pump() { (void)executor_.pumpImmediate(); }
    // Manual tick at the current fake time, then any task it queues.
    void tick() {
        if (controller_ != nullptr) controller_->tick(now_ns_);
        pump();
    }
    // Fires the re-armed drain timers (the timeout/retry path).
    void fireTimers() {
        (void)executor_.fireTimers();
        pump();
    }
    [[nodiscard]] size_t pendingTimers() const {
        return executor_.pendingTimers();
    }

    static PoolKey key() {
        PoolKey pool_key;
        pool_key.context_incarnation = 1;
        pool_key.trans_mode = kUrmaTransportModeRc;
        pool_key.priority = 15;
        return pool_key;
    }

    // Takes a lease, records the native id, then retires the member through the
    // same call the workers make on a real error completion.
    Status retireFaulted(bool fence_hardware = true) {
        LeaseWithCredit grant;
        const AttemptKey attempt{1, next_slice_++, 1};
        Status leased = pool_->tryLease(key(), attempt, grant);
        if (leased.IsTooManyRequests() && !pool_->stopping()) {
            const Status refill = pool_->prefill(key(), 1);
            if (!refill.ok()) return refill;
            leased = pool_->tryLease(key(), attempt, grant);
        }
        if (!leased.ok()) return leased;
        if (grant.lease.valid()) {
            last_jetty_id_ = grant.lease.lane().jetty_id;
            last_lane_ = grant.lease.lane();
        }
        const Status retired = pool_->retireFaulted(
            std::move(grant.lease), "cqe error", fence_hardware);
        credits_->release(grant.jfc_index, grant.jfc_credit_token);
        return retired;
    }

    [[nodiscard]] uint32_t lastJettyId() const { return last_jetty_id_; }
    void setRejectDrainScheduling(bool reject) {
        executor_.setRejectSubmits(reject);
    }
    [[nodiscard]] ManualControlExecutor& executor() { return executor_; }
    [[nodiscard]] const PoolLaneKey& lastLane() const { return last_lane_; }

    static Completion marker(uint32_t jetty_id, bool flush_done = true) {
        return fake::FakeUrmaAdapter::makeEntityMarker(jetty_id, flush_done);
    }

    static constexpr const char* kDeviceKey = "fake0:/fake/fake0:eid0";

   private:
    void attachController() {
        DrainOptions options;
        options.retire_timeout_ms = 1000;
        options.flush_batch = 8;
        options.tick_interval_ms = 1;
        options.quarantine_threshold = 3;
        options.now_fn = [this] { return now_ns_; };
        std::weak_ptr<SendJettyPool> weak_pool = pool_;
        DrainCallbacks callbacks;
        callbacks.resolveJetty = [weak_pool](const PoolLaneKey& lane) {
            auto pool = weak_pool.lock();
            return pool ? pool->drainJettyFor(lane) : JettyPtr{};
        };
        callbacks.markDeleteReady = [weak_pool](const PoolLaneKey& lane,
                                                uint64_t error_epoch) {
            auto pool = weak_pool.lock();
            if (pool) {
                (void)pool->markDrainDeleteReady(lane, error_epoch);
            }
        };
        callbacks.quarantine = [this, weak_pool](const PoolLaneKey& lane,
                                                 const std::string& reason) {
            ++quarantine_callbacks_;
            auto pool = weak_pool.lock();
            if (pool) (void)pool->quarantineDrain(lane, reason);
        };
        callbacks.settleDrainedWr = [this](const Completion& completion,
                                           uint64_t) {
            settled_tokens_.push_back(completion.token);
            return settle_returns_;
        };
        callbacks.responsibilityConverged = [this](const LaneRefKey&) {
            return converged_;
        };
        controller_ = std::make_shared<JettyDrainController>(
            adapter_, tombstones_.get(), &executor_, std::move(callbacks),
            options);
        pool_->attachDrainController(controller_);
    }

    std::shared_ptr<fake::FakeUrmaAdapter> adapter_;
    ContextPtr context_;
    JfcPtr jfc_handle_;
    std::vector<std::shared_ptr<UbJfc>> jfcs_;
    std::shared_ptr<JfcCreditLedger> credits_;
    std::shared_ptr<NativeBudget> budget_;
    std::shared_ptr<TombstoneTable> tombstones_;
    std::shared_ptr<SendJettyPool> pool_;
    std::shared_ptr<JettyDrainController> controller_;
    ManualControlExecutor executor_;
    uint64_t now_ns_{1'000'000'000ULL};
    uint64_t next_slice_{1};
    uint32_t last_jetty_id_{0};
    PoolLaneKey last_lane_{};
    bool converged_{true};
    bool settle_returns_{true};
    std::vector<uint64_t> settled_tokens_;
    size_t quarantine_callbacks_{0};
};

// ---------------------------------------------------------------------------
// Normal chain
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest, NormalChainReachesDeleteReady) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    ASSERT_NE(jetty_id, 0U);

    // Registration is non-blocking: no provider call happened yet and the
    // member is visible as draining, never as serving.
    EXPECT_EQ(harness.adapter().modifyErrorCalls(), 0U);
    EXPECT_EQ(harness.pool().stats().draining_members, 1U);
    EXPECT_EQ(harness.pool().stats().idle_members, 0U);
    EXPECT_EQ(harness.pool().stats().in_use_members, 0U);
    EXPECT_EQ(harness.drainStats().drain_begin, 1U);
    EXPECT_EQ(harness.drainStats().drain_pending, 1U);

    // Control step 1: modify ERROR. A new epoch is recorded and no marker is
    // accepted before it returns.
    harness.pump();
    EXPECT_EQ(harness.adapter().modifyErrorCalls(), 1U);
    EXPECT_EQ(harness.adapter().lastModifyEpoch(), 1U);
    EXPECT_EQ(harness.drainStats().modify_error_ok, 1U);
    EXPECT_EQ(harness.adapter().flushJettyCalls(), 0U);

    // Poller step: the flush-done marker for this (jfc, native id).
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    EXPECT_EQ(harness.drainStats().marker_flush_done, 1U);

    // Control steps 4-5: software flush, convergence, finish, DELETE_READY.
    harness.pump();
    EXPECT_GE(harness.adapter().flushJettyCalls(), 1U);
    EXPECT_EQ(harness.adapter().finishDrainCalls(), 1U);
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
    EXPECT_EQ(harness.drainStats().drain_pending, 0U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
    EXPECT_EQ(harness.pool().stats().delete_consumed, 1U);
    EXPECT_EQ(harness.pool().stats().draining_members, 0U);

    // Budget is released only after the provider proved destruction, and the
    // tombstone is erased with it.
    const auto snapshot = harness.budget().snapshot(DrainHarness::kDeviceKey);
    EXPECT_EQ(snapshot.total_jetties, 0U);
    EXPECT_EQ(harness.tombstones().size(), 0U);
}

TEST(UbJettyDrainControllerTest, MarkerDuringModifyIsAccepted) {
    DrainHarness harness;
    // The provider enters ERROR (and produces the marker) before
    // modifyJettyError() returns. Delivering the marker from inside the call
    // reproduces the exact window: modify_started is set, modify_done is not.
    harness.adapter().setModifyGate([&harness](uint32_t jetty_id, uint64_t) {
        EXPECT_TRUE(harness.controller().onEntityEvent(
            DrainHarness::marker(jetty_id), 0));
    });
    ASSERT_TRUE(harness.retireFaulted().ok());
    harness.pump();

    EXPECT_EQ(harness.drainStats().marker_before_error, 0U);
    EXPECT_EQ(harness.drainStats().marker_flush_done, 1U);
    EXPECT_EQ(harness.drainStats().drain_quarantined, 0U);
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
    harness.adapter().clearModifyGate();
}

TEST(UbJettyDrainControllerTest, MarkerBeforeModifyQuarantines) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();

    // The marker arrives before the control executor ran modify ERROR: the
    // provider (or a previous epoch) produced it early, so it can never be
    // accepted as proof for this epoch.
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    EXPECT_EQ(harness.drainStats().marker_before_error, 1U);

    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_quarantined, 1U);
    EXPECT_EQ(harness.adapter().modifyErrorCalls(), 0U);
    EXPECT_EQ(harness.adapter().flushJettyCalls(), 0U);
    EXPECT_EQ(harness.pool().stats().quarantined_members, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    const auto snapshot = harness.budget().snapshot(DrainHarness::kDeviceKey);
    EXPECT_EQ(snapshot.total_jetties, 1U);
}

TEST(UbJettyDrainControllerTest, DuplicateMarkerOnlyCounts) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();

    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    EXPECT_EQ(harness.drainStats().marker_flush_done, 2U);
    EXPECT_EQ(harness.drainStats().marker_dup, 1U);
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
}

TEST(UbJettyDrainControllerTest, SuspendDoneIsRecordedOnly) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();

    EXPECT_TRUE(harness.controller().onEntityEvent(
        DrainHarness::marker(jetty_id, /*flush_done=*/false), 0));
    EXPECT_EQ(harness.drainStats().marker_suspend_done, 1U);
    EXPECT_EQ(harness.drainStats().marker_flush_done, 0U);
    harness.pump();
    EXPECT_EQ(harness.adapter().flushJettyCalls(), 0U);

    // The real marker still advances the chain afterwards.
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
}

TEST(UbJettyDrainControllerTest, EntityEventOnDrainingJettyQuarantines) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    // A non-marker entity-level record for the draining Jetty: the legacy path
    // still sees it (false), but responsibility is unproven, so the drain must
    // not continue to DELETE_READY.
    Completion event;
    event.token = 0;
    event.local_jetty_id = jetty_id;
    event.category = CompletionCategory::UNKNOWN_ERROR;
    event.native_status = 0x55;
    EXPECT_FALSE(harness.controller().onEntityEvent(event, 0));
    EXPECT_EQ(harness.drainStats().entity_event_on_drain, 1U);
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_quarantined, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    // An entity event is the most typical local anomaly (AE storm). It must
    // never trip the §9 provider-capability brake.
    EXPECT_TRUE(harness.drainStats().async_drain_supported);
}

TEST(UbJettyDrainControllerTest, MarkerOnAnotherJfcIsNotAttributed) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    // The same native id on a different JFC is another polling slot: the marker
    // is attributed to the tombstoned entity (stale) and must never advance
    // this drain.
    EXPECT_TRUE(harness.controller().onEntityEvent(
        DrainHarness::marker(jetty_id), /*jfc_index=*/1));
    EXPECT_EQ(harness.drainStats().marker_stale, 1U);
    EXPECT_EQ(harness.drainStats().marker_flush_done, 0U);
    EXPECT_EQ(harness.adapter().flushJettyCalls(), 0U);
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
}

TEST(UbJettyDrainControllerTest, MarkerForUnownedJettyIsNotConsumed) {
    DrainHarness harness;
    // No drain was registered and no tombstone exists: the record belongs to
    // the legacy unknown-token path, so the controller must not claim it.
    EXPECT_FALSE(harness.controller().onEntityEvent(
        DrainHarness::marker(/*jetty_id=*/77), 0));
}

// ---------------------------------------------------------------------------
// Software flush and settlement
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest, DrainedWrSettlesExactlyOnce) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();

    constexpr uint64_t kToken = 0x777;
    harness.adapter().pushFlushCompletions(
        harness.pool().drainJettyFor(harness.lastLane()),
        {Completion{CompletionCategory::ENDPOINT_ERROR, 0, kToken, 0,
                    jetty_id}});
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();

    ASSERT_EQ(harness.settledTokens().size(), 1U);
    EXPECT_EQ(harness.settledTokens()[0], kToken);
    EXPECT_EQ(harness.drainStats().software_flush_wrs, 1U);
    EXPECT_EQ(harness.drainStats().drained_after_settle, 0U);
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
}

TEST(UbJettyDrainControllerTest, AlreadySettledDrainedWrIsCountedNotReleased) {
    DrainHarness harness;
    harness.setSettleReturns(false);
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    harness.adapter().pushFlushCompletions(
        harness.pool().drainJettyFor(harness.lastLane()),
        {Completion{CompletionCategory::ENDPOINT_ERROR, 0, 0x888, 0,
                    jetty_id}});
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();
    EXPECT_EQ(harness.drainStats().drained_after_settle, 1U);
    // A drained WR never changes the delete verdict by itself.
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
}

TEST(UbJettyDrainControllerTest, FlushReturningEntityMarkerQuarantines) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    harness.adapter().pushFlushCompletions(
        harness.pool().drainJettyFor(harness.lastLane()),
        {Completion{CompletionCategory::ENDPOINT_ERROR, 0, 0, 0, jetty_id}});
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();
    EXPECT_EQ(harness.adapter().flushMarkerErrors(), 1U);
    EXPECT_EQ(harness.drainStats().software_flush_unhandled, 1U);
    EXPECT_EQ(harness.drainStats().drain_quarantined, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
}

TEST(UbJettyDrainControllerTest, FlushFailureQuarantines) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    harness.adapter().failNextFlushJetty();
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();
    EXPECT_EQ(harness.adapter().flushJettyFailures(), 1U);
    EXPECT_EQ(harness.drainStats().drain_quarantined, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
}

// ---------------------------------------------------------------------------
// modify / timeout
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest, ModifyFailureQuarantines) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    harness.adapter().failNextModifyError();
    harness.pump();
    EXPECT_EQ(harness.adapter().modifyErrorFailures(), 1U);
    EXPECT_EQ(harness.drainStats().modify_error_fail, 1U);
    EXPECT_EQ(harness.drainStats().drain_quarantined, 1U);
    EXPECT_EQ(harness.adapter().modifyErrorCalls(), 0U);
    EXPECT_EQ(harness.pool().stats().quarantined_members, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    // A single modify failure is not the provider capability verdict.
    EXPECT_TRUE(harness.drainStats().async_drain_supported);
}

TEST(UbJettyDrainControllerTest, AsyncStopRetainsSameAttemptUntilLateMarker) {
    DrainHarness harness(true, true, 1, true);
    harness.pool().beginStop();
    EXPECT_TRUE(harness.pool().drainIdle().IsTooManyRequests());
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_pending, 1U);
    EXPECT_EQ(harness.adapter().quiesceCalls(), 0U);
    EXPECT_EQ(harness.budget().snapshot(DrainHarness::kDeviceKey).total_jetties,
              1U);
    const auto member = harness.pool().memberStates();
    ASSERT_EQ(member.size(), 1U);
    EXPECT_TRUE(harness.controller().onEntityEvent(DrainHarness::marker(1), 0));
    harness.pump();
    Status stopped;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    do {
        stopped = harness.pool().drainIdle();
    } while (!stopped.ok() && std::chrono::steady_clock::now() < deadline);
    ASSERT_TRUE(stopped.ok()) << stopped.ToString();
    EXPECT_EQ(harness.drainStats().drain_begin, 1U);
    EXPECT_EQ(harness.budget().snapshot(DrainHarness::kDeviceKey).total_jetties,
              0U);
}

TEST(UbJettyDrainControllerTest, MissingMarkerWaitsAndLateMarkerCompletes) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    harness.advance(5'000'000'001ULL);
    harness.tick();
    EXPECT_EQ(harness.drainStats().drain_timeout, 0U);
    EXPECT_EQ(harness.drainStats().drain_quarantined, 0U);
    EXPECT_EQ(harness.drainStats().drain_pending, 1U);
    EXPECT_EQ(harness.adapter().finishDrainCalls(), 0U);
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
    EXPECT_EQ(harness.drainStats().marker_stale, 0U);
}

TEST(UbJettyDrainControllerTest, ResponsibilityNotConvergedBlocksDelete) {
    DrainHarness harness;
    harness.setConverged(false);
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();
    // S1-3 order: marker + empty software SQ + finishDrain are the complete
    // fence evidence, so finish runs and the proof is published BEFORE the
    // convergence check. Convergence still gates DELETE_READY: without it the
    // drain keeps its owner and the native Jetty is not deleted.
    EXPECT_GE(harness.adapter().finishDrainCalls(), 1U);
    EXPECT_EQ(harness.drainStats().fence_proof_published, 1U);
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 0U);
    EXPECT_EQ(harness.drainStats().drain_pending, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);

    harness.setConverged(true);
    harness.tick();
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
}

TEST(UbJettyDrainControllerTest, RepeatedDrainRequestIsIdempotent) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    DrainRequest request;
    request.lane = harness.lastLane();
    request.error_epoch = 1;
    request.jfc_index = 0;
    request.post_gate_closed = true;
    // Same member generation: the second registration is a no-op instead of a
    // second drain over one native entity.
    EXPECT_TRUE(harness.controller().beginDrain(request).ok());
    EXPECT_EQ(harness.drainStats().drain_begin, 1U);
}

TEST(UbJettyDrainControllerTest, DrainRequestRequiresClosedPostGate) {
    DrainHarness harness;
    DrainRequest request;
    request.lane = PoolLaneKey{42, 1};
    request.error_epoch = 1;
    request.jfc_index = 0;
    request.post_gate_closed = false;
    EXPECT_TRUE(harness.controller().beginDrain(request).IsInvalidArgument());
}

// ---------------------------------------------------------------------------
// Shutdown / fail-closed
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest, BeginDrainAfterStopQuarantines) {
    DrainHarness harness;
    // Shutdown typed the controller into its synchronous branch with no entry.
    harness.controller().drainSynchronously();
    ASSERT_TRUE(harness.retireFaulted().ok());
    EXPECT_EQ(harness.adapter().modifyErrorCalls(), 0U);
    EXPECT_EQ(harness.pool().stats().quarantined_members, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
}

// M4: the controller borrows the control executor, which the transport
// destroys before the contexts (and their JFC pollers) go away. stop() must
// drop that borrowed pointer so a late poller onEntityEvent() cannot reach
// requestPump() on a freed executor. After stop() every pump request must be
// refused, and beginDrain() must fail closed.
TEST(UbJettyDrainControllerTest, StopDropsTheBorrowedExecutor) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    // Shutdown drops the borrowed executor pointer before the transport
    // destroys the executor. The tasks already queued still run, but nothing
    // new may be submitted onto it afterwards.
    harness.controller().stop();
    harness.pump();
    EXPECT_EQ(harness.executor().pendingImmediate(), 0U);
    EXPECT_EQ(harness.executor().pendingTimers(), 0U);

    // A late marker from a still-running JFC poller is attributed without any
    // control task being queued onto the executor.
    EXPECT_TRUE(harness.controller().onEntityEvent(
        DrainHarness::marker(jetty_id), 0));
    EXPECT_EQ(harness.executor().pendingImmediate(), 0U);
    EXPECT_EQ(harness.executor().pendingTimers(), 0U);

    // A new drain cannot be scheduled either: it must fail closed.
    DrainRequest request;
    request.lane = harness.lastLane();
    request.error_epoch = 1;
    request.jfc_index = 0;
    request.post_gate_closed = true;
    EXPECT_FALSE(harness.controller().beginDrain(request).ok());
    EXPECT_EQ(harness.executor().pendingImmediate(), 0U);
    // stop() is idempotent.
    harness.controller().stop();
    EXPECT_FALSE(harness.controller().running());
}

TEST(UbJettyDrainControllerTest, SynchronousFallbackDrainsOnShutdown) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    EXPECT_EQ(harness.drainStats().modify_error_ok, 1U);

    // Shutdown degrades the in-flight entry to the blocking quiesce fence; the
    // fake answers like a real provider (no WRs left behind).
    harness.controller().drainSynchronously();
    EXPECT_GE(harness.adapter().quiesceCalls(), 1U);
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
    EXPECT_EQ(harness.drainStats().drain_pending, 0U);
    (void)jetty_id;
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
}

TEST(UbJettyDrainControllerTest,
     SyncFallbackQuarantinesUnconvergedResponsibility) {
    DrainHarness harness;
    harness.setConverged(false);
    ASSERT_TRUE(harness.retireFaulted().ok());
    harness.pump();
    harness.controller().drainSynchronously();
    EXPECT_EQ(harness.drainStats().drain_quarantined, 1U);
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 0U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
}

TEST(UbJettyDrainControllerTest, AsyncDisabledUsesSynchronousFence) {
    DrainHarness harness(/*async_drain=*/false, /*with_controller=*/false);
    ASSERT_TRUE(harness.retireFaulted().ok());
    // The legacy fence is the same code path that shipped before the chain:
    // one blocking quiesce and no drain primitive.
    EXPECT_GE(harness.adapter().quiesceCalls(), 1U);
    EXPECT_EQ(harness.adapter().modifyErrorCalls(), 0U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
    EXPECT_EQ(harness.pool().stats().delete_consumed, 1U);
}

// Design §12 step 1: the asynchronous chain performs the same steps as the
// synchronous quiesce, one primitive per stage instead of one call.
TEST(UbJettyDrainControllerTest, AsyncChainStepsMatchSynchronousFence) {
    DrainHarness sync_harness(/*async_drain=*/false, /*with_controller=*/false);
    ASSERT_TRUE(sync_harness.retireFaulted().ok());
    const uint64_t sync_quiesce_calls = sync_harness.adapter().quiesceCalls();
    ASSERT_GE(sync_quiesce_calls, 1U);

    DrainHarness async_harness;
    ASSERT_TRUE(async_harness.retireFaulted().ok());
    const uint32_t jetty_id = async_harness.lastJettyId();
    async_harness.pump();
    EXPECT_TRUE(async_harness.controller().onEntityEvent(
        DrainHarness::marker(jetty_id), 0));
    async_harness.pump();

    EXPECT_EQ(async_harness.adapter().modifyErrorCalls(), 1U);
    EXPECT_EQ(async_harness.adapter().finishDrainCalls(), 1U);
    EXPECT_GE(async_harness.adapter().flushJettyCalls(), 1U);
    // The hot path no longer pays for a blocking quiesce.
    EXPECT_EQ(async_harness.adapter().quiesceCalls(), 0U);
}

TEST(UbJettyDrainControllerTest,
     EntityEventQuarantineDoesNotDisableAsyncDrain) {
    // Reserve room for three isolated generations plus a healthy replacement.
    DrainHarness harness(true, true, 3);
    // Three entity-event quarantines are local anomalies, not proof that the
    // provider cannot drain: they must not trip the §9 capability brake.
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(harness.retireFaulted().ok());
        const uint32_t jetty_id = harness.lastJettyId();
        harness.pump();
        Completion event;
        event.token = 0;
        event.local_jetty_id = jetty_id;
        event.category = CompletionCategory::UNKNOWN_ERROR;
        event.native_status = 0x55;
        EXPECT_FALSE(harness.controller().onEntityEvent(event, 0));
        harness.pump();
        EXPECT_EQ(harness.drainStats().drain_quarantined,
                  static_cast<uint64_t>(i + 1));
    }
    EXPECT_EQ(harness.drainStats().entity_event_on_drain, 3U);
    EXPECT_TRUE(harness.drainStats().async_drain_supported);
    EXPECT_TRUE(harness.controller().asyncDrainSupported());
    EXPECT_EQ(harness.drainStats().async_drain_disabled, 0U);

    // The chain still works for the next genuine fault.
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
}

// ---------------------------------------------------------------------------
// Delete outcomes (§8)
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest, RetainedDeleteKeepsOwnerAndRetries) {
    DrainHarness harness;
    harness.adapter().queueDeleteOutcome(DeleteOutcome::Kind::kRetained);
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();

    EXPECT_EQ(harness.pool().stats().delete_retained, 1U);
    EXPECT_EQ(harness.pool().stats().delete_consumed, 0U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    // Responsibility is not released: the tombstone and the budget stay.
    EXPECT_EQ(harness.tombstones().size(), 1U);
    auto snapshot = harness.budget().snapshot(DrainHarness::kDeviceKey);
    EXPECT_EQ(snapshot.total_jetties, 1U);

    // After the (real-clock) backoff the retry consumes the handle. The pool
    // schedules delete retries on the steady clock, so wait it out with a
    // bounded poll instead of pretending the fake clock drives it.
    size_t retried = 0;
    for (int attempt = 0; attempt < 200 && retried == 0; ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        retried = harness.pool().retryRetainedDeletes();
    }
    EXPECT_EQ(retried, 1U);
    EXPECT_EQ(harness.pool().stats().delete_consumed, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
    snapshot = harness.budget().snapshot(DrainHarness::kDeviceKey);
    EXPECT_EQ(snapshot.total_jetties, 0U);
    EXPECT_EQ(harness.tombstones().size(), 0U);
}

TEST(UbJettyDrainControllerTest, UnknownDeleteQuarantinesWithBudget) {
    DrainHarness harness;
    harness.adapter().queueDeleteOutcome(DeleteOutcome::Kind::kUnknown);
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();

    EXPECT_EQ(harness.pool().stats().delete_unknown, 1U);
    EXPECT_EQ(harness.pool().stats().quarantined_members, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    EXPECT_EQ(harness.tombstones().size(), 1U);
    const auto snapshot = harness.budget().snapshot(DrainHarness::kDeviceKey);
    EXPECT_EQ(snapshot.total_jetties, 1U);
}

// ---------------------------------------------------------------------------
// Provider capability fail-closed (§9)
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest, MissingMarkersNeverDisableHealthyAdmission) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    harness.pump();
    for (int i = 0; i < 4; ++i) {
        harness.advance(1'000'000'001ULL);
        harness.tick();
    }
    EXPECT_TRUE(harness.drainStats().async_drain_supported);
    EXPECT_EQ(harness.drainStats().drain_quarantined, 0U);
    EXPECT_FALSE(harness.pool().stats().drain_admission_stopped);
}

TEST(UbJettyDrainControllerTest, DrainSchedulingFailureIsCounted) {
    DrainHarness harness;
    // The control executor refuses the task: beginDrain() fails, the member is
    // quarantined, and the local backpressure is counted separately from a
    // provider failure.
    harness.setRejectDrainScheduling(true);
    ASSERT_TRUE(harness.retireFaulted().ok());
    EXPECT_EQ(harness.drainStats().drain_begin_failed, 1U);
    EXPECT_EQ(harness.drainStats().drain_begin, 1U);
    EXPECT_EQ(harness.pool().stats().quarantined_members, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    EXPECT_TRUE(harness.drainStats().async_drain_supported);
}

// ---------------------------------------------------------------------------
// S1-1: two-phase retirement through beginAsyncRetire()
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest, BeginAsyncRetireMovesMemberOutOfServing) {
    DrainHarness harness;
    LeaseWithCredit grant;
    const AttemptKey attempt{1, 500, 1};
    ASSERT_TRUE(harness.pool().tryLease(DrainHarness::key(), attempt, grant)
                    .ok());
    ASSERT_TRUE(grant.identity.valid());
    const PooledLeaseIdentity identity = grant.identity;
    EXPECT_EQ(harness.pool().stats().in_use_members, 1U);

    // Phase one: no provider call, no lease consumption, S -> R.
    ASSERT_TRUE(
        harness.pool().beginAsyncRetire(identity, "slice timeout").ok());
    // No control task ran: modify ERROR has not happened yet, but the
    // registration is already visible.
    EXPECT_EQ(harness.adapter().modifyErrorCalls(), 0U);
    EXPECT_EQ(harness.drainStats().drain_begin, 1U);
    const auto stats = harness.pool().stats();
    EXPECT_EQ(stats.in_use_members, 0U);
    EXPECT_EQ(stats.idle_members, 0U);
    EXPECT_EQ(stats.draining_members, 1U);
    EXPECT_EQ(stats.async_retire_begun, 1U);
    EXPECT_EQ(stats.async_retire_settled, 0U);

    // Idempotent: a repeated registration (a rescan) is a no-op.
    EXPECT_TRUE(harness.pool().beginAsyncRetire(identity, "rescan").ok());
    EXPECT_EQ(harness.pool().stats().draining_members, 1U);
    EXPECT_EQ(harness.pool().stats().async_retire_begun, 1U);
    EXPECT_EQ(harness.drainStats().drain_begin, 1U);

    // Phase two: the record settles the lease through returnOnce(); the
    // member is already in the drain chain, so the return must not put it
    // back into circulation and must not count a second retirement.
    ASSERT_TRUE(
        harness.pool().returnOnce(std::move(grant.lease), true).ok());
    harness.pool().creditLedger()->release(grant.jfc_index,
                                           grant.jfc_credit_token);
    const auto settled = harness.pool().stats();
    EXPECT_EQ(settled.idle_members, 0U);
    EXPECT_EQ(settled.in_use_members, 0U);
    EXPECT_EQ(settled.draining_members, 1U);
    EXPECT_EQ(settled.total_returns, 1U);
    EXPECT_EQ(settled.async_retire_settled, 1U);
    EXPECT_EQ(settled.double_returns, 0U);

    // The chain then retires the member normally: one full pump reaches
    // DELETE_READY and the member is destroyed.
    harness.pump();
    EXPECT_TRUE(harness.controller().onEntityEvent(
        DrainHarness::marker(identity.lane.jetty_id), 0));
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
}

TEST(UbJettyDrainControllerTest, BeginAsyncRetireRejectsStaleIdentity) {
    DrainHarness harness;
    LeaseWithCredit grant;
    ASSERT_TRUE(harness.pool().tryLease(DrainHarness::key(),
                                        AttemptKey{1, 501, 1}, grant)
                    .ok());
    const PooledLeaseIdentity identity = grant.identity;

    // Wrong epoch: refuse rather than retire a generation the identity
    // cannot vouch for.
    PooledLeaseIdentity stale_epoch = identity;
    stale_epoch.lease_epoch = identity.lease_epoch + 1;
    EXPECT_TRUE(
        harness.pool().beginAsyncRetire(stale_epoch, "scan").IsInvalidArgument());
    // Wrong attempt: the "old scan meets a re-leased member" race.
    PooledLeaseIdentity stale_attempt = identity;
    stale_attempt.attempt = AttemptKey{1, 502, 1};
    EXPECT_TRUE(harness.pool()
                    .beginAsyncRetire(stale_attempt, "scan")
                    .IsInvalidArgument());
    // No retirement was started and the member is still Serving.
    EXPECT_EQ(harness.pool().stats().in_use_members, 1U);
    EXPECT_EQ(harness.pool().stats().draining_members, 0U);
    EXPECT_EQ(harness.drainStats().drain_begin, 0U);

    // The lease is untouched: a normal return still settles it.
    ASSERT_TRUE(
        harness.pool().returnOnce(std::move(grant.lease), true).ok());
    EXPECT_EQ(harness.pool().stats().idle_members, 1U);
}

TEST(UbJettyDrainControllerTest,
     RetireFaultedAfterAsyncRetireSettlesOnlyOnce) {
    DrainHarness harness;
    LeaseWithCredit grant;
    ASSERT_TRUE(harness.pool().tryLease(DrainHarness::key(),
                                        AttemptKey{1, 503, 1}, grant)
                    .ok());
    const PooledLeaseIdentity identity = grant.identity;
    ASSERT_TRUE(
        harness.pool().beginAsyncRetire(identity, "slice timeout").ok());

    // Phase two through retireFaulted(): the member is already retired into
    // the chain, so this is lease-consumption only - no double-return error,
    // no second fence registration, no return to circulation.
    ASSERT_TRUE(harness.pool()
                    .retireFaulted(std::move(grant.lease), "timeout settled",
                                   /*fence_hardware=*/false)
                    .ok());
    harness.pool().creditLedger()->release(grant.jfc_index,
                                           grant.jfc_credit_token);
    const auto stats = harness.pool().stats();
    EXPECT_EQ(stats.draining_members, 1U);
    EXPECT_EQ(stats.idle_members, 0U);
    EXPECT_EQ(stats.async_retire_settled, 1U);
    EXPECT_EQ(stats.double_returns, 0U);
    EXPECT_EQ(harness.drainStats().drain_begin, 1U);
}

TEST(UbJettyDrainControllerTest,
     BeginAsyncRetireWithoutControllerQuarantinesLocally) {
    // A pool without an asynchronous drain chain (direct-pool user): phase
    // one still removes the member from Serving, but the registration keeps
    // the handle, the tombstone and the budget charged in local quarantine;
    // it never degrades to a synchronous drain.
    DrainHarness harness(/*async_drain=*/true, /*with_controller=*/false);
    LeaseWithCredit grant;
    ASSERT_TRUE(harness.pool().tryLease(DrainHarness::key(),
                                        AttemptKey{1, 504, 1}, grant)
                    .ok());
    const auto status =
        harness.pool().beginAsyncRetire(grant.identity, "slice timeout");
    ASSERT_TRUE(status.IsTooManyRequests()) << status.ToString();
    const auto stats = harness.pool().stats();
    EXPECT_EQ(stats.in_use_members, 0U);
    EXPECT_EQ(stats.quarantined_members, 1U);
    EXPECT_EQ(stats.async_retire_begun, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    EXPECT_EQ(stats.tombstone_entries, 1U);
    EXPECT_EQ(harness.budget().snapshot(DrainHarness::kDeviceKey).total_jetties,
              1U);
    EXPECT_EQ(harness.adapter().quiesceCalls(), 0U);
    EXPECT_EQ(harness.adapter().modifyErrorCalls(), 0U);
    EXPECT_EQ(harness.adapter().deleteJettyCalls(), 0U);
    // The registration failure path (S1-4) keeps the responsibility.
    EXPECT_EQ(stats.leaked_leases, 0U);

    ASSERT_TRUE(
        harness.pool().returnOnce(std::move(grant.lease), true).ok());
    EXPECT_EQ(harness.pool().stats().async_retire_settled, 1U);
    EXPECT_EQ(harness.pool().stats().idle_members, 0U);
    EXPECT_EQ(harness.pool().stats().quarantined_members, 1U);
    EXPECT_EQ(harness.pool().stats().leaked_leases, 0U);
    harness.pool().creditLedger()->release(grant.jfc_index,
                                           grant.jfc_credit_token);
}

// ---------------------------------------------------------------------------
// S1-3: the hardware fence proof is published once, before convergence
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest, FenceProofPublishedOncePerDrain) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t jetty_id = harness.lastJettyId();
    harness.pump();
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(jetty_id), 0));
    harness.pump();
    // The whole chain (including the proof publication and convergence)
    // resolved in one pump when the provider answers synchronously.
    EXPECT_EQ(harness.drainStats().fence_proof_published, 1U);
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
    // A late duplicate proof request cannot re-publish for a terminal entry.
    harness.tick();
    EXPECT_EQ(harness.drainStats().fence_proof_published, 1U);
}

// ---------------------------------------------------------------------------
// R12: one hung member must not block a healthy one
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest, HungMemberDoesNotBlockHealthyMemberDrain) {
    DrainHarness harness;
    // Member A: registered, modify done, but the flush-done marker never
    // arrives - the entry waits in flushing (the "modify hangs / marker
    // missing" provider behavior).
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t hung_id = harness.lastJettyId();
    harness.pump();
    EXPECT_EQ(harness.drainStats().modify_error_ok, 1U);
    EXPECT_EQ(harness.drainStats().drain_pending, 1U);

    // Member B faults while A is still hung: its drain must advance to
    // DELETE_READY on its own schedule, never behind A's marker.
    ASSERT_TRUE(harness.retireFaulted().ok());
    const uint32_t healthy_id = harness.lastJettyId();
    harness.pump();
    EXPECT_EQ(harness.drainStats().modify_error_ok, 2U);
    EXPECT_TRUE(harness.controller().onEntityEvent(
        DrainHarness::marker(healthy_id), 0));
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 1U);
    EXPECT_EQ(harness.drainStats().drain_pending, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    EXPECT_EQ(harness.pool().stats().delete_consumed, 1U);

    // The hung member is freed by its own (late) marker; the drain deadline
    // bounds it otherwise.
    EXPECT_TRUE(
        harness.controller().onEntityEvent(DrainHarness::marker(hung_id), 0));
    harness.pump();
    EXPECT_EQ(harness.drainStats().drain_delete_ready, 2U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
}

// R12: beginDrain() rejection paths fail closed without touching the chain.
TEST(UbJettyDrainControllerTest, BeginDrainRejectionPaths) {
    DrainHarness harness;
    // Zero native id: the request cannot even be attributed.
    DrainRequest zero;
    zero.lane = PoolLaneKey{0, 1};
    zero.error_epoch = 1;
    zero.jfc_index = 0;
    zero.post_gate_closed = true;
    EXPECT_TRUE(harness.controller().beginDrain(zero).IsInvalidArgument());

    ASSERT_TRUE(harness.retireFaulted().ok());
    // The same native id is already draining for another lane generation: the
    // provider reused an id while the previous drain is unresolved, so a
    // second lane must not fight over one marker stream.
    DrainRequest reused_id;
    reused_id.lane = PoolLaneKey{harness.lastJettyId(), /*lane_generation=*/999};
    reused_id.error_epoch = 1;
    reused_id.jfc_index = 0;
    reused_id.post_gate_closed = true;
    EXPECT_TRUE(harness.controller().beginDrain(reused_id).IsTooManyRequests());

    // After the synchronous shutdown fallback the controller refuses every
    // new registration so the caller quarantines instead of scheduling into
    // a stopped chain.
    harness.controller().drainSynchronously();
    DrainRequest stopped;
    stopped.lane = PoolLaneKey{12345, 1};
    stopped.error_epoch = 1;
    stopped.jfc_index = 0;
    stopped.post_gate_closed = true;
    EXPECT_TRUE(harness.controller().beginDrain(stopped).IsTooManyRequests());
}

// R12: a tick storm racing the synchronous shutdown drain. The pump mutex
// serializes the two; the entry ends in exactly one terminal state and the
// member is settled once.
TEST(UbJettyDrainControllerTest, TickConcurrentWithSynchronousDrainIsSafe) {
    DrainHarness harness;
    ASSERT_TRUE(harness.retireFaulted().ok());

    std::atomic<bool> stop_ticks{false};
    std::thread ticker([&harness, &stop_ticks] {
        while (!stop_ticks.load(std::memory_order_acquire)) {
            harness.controller().tick(harness.now());
            harness.pump();
        }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    harness.controller().drainSynchronously();
    stop_ticks.store(true, std::memory_order_release);
    ticker.join();

    // No marker is delivered in this test, so the synchronous fence is what
    // settles the entry; the tick storm must not duplicate or lose it.
    const auto stats = harness.drainStats();
    EXPECT_EQ(stats.drain_delete_ready, 1U);
    EXPECT_EQ(stats.drain_quarantined, 0U);
    EXPECT_EQ(stats.drain_pending, 0U);
}

// ---------------------------------------------------------------------------
// R2: registration failure keeps the member and tells the caller no fence
// proof will arrive
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest,
     BeginAsyncRetireRegistrationFailureKeepsMemberAndReportsIt) {
    DrainHarness harness;
    // The control executor refuses every task, so the drain registration
    // cannot be scheduled.
    harness.setRejectDrainScheduling(true);
    LeaseWithCredit grant;
    ASSERT_TRUE(harness.pool().tryLease(DrainHarness::key(),
                                        AttemptKey{1, 600, 1}, grant)
                    .ok());
    const PooledLeaseIdentity identity = grant.identity;

    // Phase one runs (member leaves Serving, tombstone recorded, budget held),
    // but the registration is refused: the member is quarantined and the
    // caller is told that no chain proof will arrive for its record.
    Status begun = harness.pool().beginAsyncRetire(identity, "slice timeout");
    EXPECT_TRUE(begun.IsTooManyRequests());
    const auto stats = harness.pool().stats();
    EXPECT_EQ(stats.quarantined_members, 1U);
    EXPECT_EQ(stats.draining_members, 0U);
    EXPECT_EQ(stats.async_retire_begun, 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    EXPECT_EQ(harness.tombstones().size(), 1U);

    // A rescan of the same record: the member sits quarantined with no
    // pending fence, so the repeated registration must not report success -
    // the caller falls back to the legacy fence again instead of waiting for
    // a proof that will never arrive.
    begun = harness.pool().beginAsyncRetire(identity, "rescan");
    EXPECT_TRUE(begun.IsTooManyRequests());

    // The lease still settles through phase two exactly once.
    ASSERT_TRUE(
        harness.pool().returnOnce(std::move(grant.lease), true).ok());
    harness.pool().creditLedger()->release(grant.jfc_index,
                                            grant.jfc_credit_token);
    EXPECT_EQ(harness.pool().stats().async_retire_settled, 1U);
    EXPECT_EQ(harness.pool().stats().double_returns, 0U);
}

// ---------------------------------------------------------------------------
// R1: a proven destruction whose tombstone cannot be erased keeps the member
// (and its budget) retryable instead of leaking the reservation
// ---------------------------------------------------------------------------

TEST(UbJettyDrainControllerTest,
     SharedTableExhaustionCannotStealReservedRetirementCapacity) {
    DrainHarness harness;
    size_t inserted = 0;
    for (;;) {
        JettyTombstone filler;
        filler.context_incarnation = 9;
        filler.native_id = 9000 + inserted;
        filler.generation = 100 + inserted;
        if (!harness.tombstones().insert(filler).ok()) break;
        ++inserted;
    }
    ASSERT_GT(inserted, 0U);
    ASSERT_TRUE(harness.tombstones().full());
    // The per-PoolKey capacity reservation keeps this pool's retirement slots
    // intact even though the shared table is full for everyone else: the
    // shutdown drain inserts, proves and erases its own entry, so nothing is
    // quarantined and the budget is released.
    ASSERT_TRUE(harness.pool().drainIdle().ok());
    EXPECT_EQ(harness.pool().unprovenCount(), 0U);
    EXPECT_EQ(harness.pool().stats().delete_consumed, 1U);
    EXPECT_EQ(harness.pool().stats().tombstone_insert_failures, 0U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
    EXPECT_EQ(harness.budget().snapshot(DrainHarness::kDeviceKey).total_jetties,
              0U);
    EXPECT_EQ(harness.tombstones().size(), inserted);
}

// hc's retry model keeps a member alive when one shutdown pass cannot prove
// its destruction. The next explicit pass must retry it on the pinned shutdown
// task after the controller stopped, without starting a second native drain.
TEST(UbJettyDrainControllerTest,
     AsyncShutdownRetriesAQuarantinedMemberOnTheSecondPass) {
    // background_delete is part of the asynchronous shutdown gate, so it must
    // be on for the controller-backed path to be exercised.
    DrainHarness harness(/*async_drain=*/true, /*with_controller=*/true,
                         /*extra=*/1, /*background_delete=*/true);
    ASSERT_TRUE(harness.retireFaulted(/*fence_hardware=*/true).ok());
    ASSERT_TRUE(harness.pool()
                    .quarantineDrain(harness.lastLane(), "test isolation")
                    .ok());
    ASSERT_EQ(harness.pool().stats().quarantined_members, 1U);
    ASSERT_EQ(harness.adapter().liveJettyCount(), 1U);

    // First pass: only the quarantined member remains. The pass fails closed
    // and stops the controller instead of repeating provider calls it just
    // failed to prove.
    const Status first = harness.pool().drainIdle(5000);
    ASSERT_TRUE(first.IsTooManyRequests()) << first.ToString();
    EXPECT_EQ(harness.pool().unprovenCount(), 1U);
    EXPECT_EQ(harness.adapter().deleteJettyCalls(), 0U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 1U);
    EXPECT_EQ(harness.budget().snapshot(DrainHarness::kDeviceKey).total_jetties,
              1U);

    // Second pass: the controller is down, so the quarantined entry is retried
    // synchronously and the ownership graph is released.
    ASSERT_TRUE(harness.pool().drainIdle(5000).ok());
    EXPECT_EQ(harness.pool().unprovenCount(), 0U);
    EXPECT_EQ(harness.pool().stats().quarantined_members, 0U);
    EXPECT_EQ(harness.pool().stats().delete_consumed, 1U);
    EXPECT_EQ(harness.adapter().deleteJettyCalls(), 1U);
    EXPECT_EQ(harness.adapter().liveJettyCount(), 0U);
    EXPECT_EQ(harness.budget().snapshot(DrainHarness::kDeviceKey).total_jetties,
              0U);
}

}  // namespace
}  // namespace ub
}  // namespace tent
}  // namespace mooncake
