// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Software-only acceptance tests for the pooled RM core components:
//   - NativeBudget (C05): device-level full-role budget ledger
//   - JfcCreditLedger (C05/C06): admission tickets
//   - SendJettyPool (C06): per-attempt exclusive LIFO pool with JFC credit
//     matching, stop interleaving, fault retirement and leak defence
//   - AttemptGate (C07/D04): completion gate with single settlement
//   - UbParams: pooled configuration keys (C01)
//
// Every test runs against a fake URMA adapter; no provider, NIC or kernel
// resource is required.

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <condition_variable>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "tent/common/config.h"
#include "tent/common/status.h"
#include "tent/transport/ub/admission.h"
#include "tent/transport/ub/attempt_gate.h"
#include "tent/transport/ub/context.h"
#include "tent/transport/ub/jfc.h"
#include "tent/transport/ub/native_budget.h"
#include "tent/transport/ub/params.h"
#include "tent/transport/ub/jetty_refill_worker.h"
#include "tent/transport/ub/jetty_refill_coordinator.h"
#include "tent/transport/ub/jetty_retire_worker.h"
#include "tent/transport/ub/send_jetty_pool.h"
#include "tent/transport/ub/urma_adapter.h"
#include "tent/transport/ub/target_registry.h"
#include "../src/transport/ub/jetty_pool.h"

using mooncake::tent::Config;
using mooncake::tent::Status;
using mooncake::tent::Topology;
using namespace mooncake::tent::ub;

namespace {

// Fake native handles: reference-counted objects behind the adapter boundary.
class PooledFakeContext final : public Context {
   public:
    bool valid() const noexcept override { return true; }
    const DeviceInfo& deviceInfo() const noexcept override { return info_; }
    int asyncFd() const noexcept override { return -1; }

   private:
    DeviceInfo info_{};
};

class PooledFakeJfc final : public Jfc {
   public:
    bool valid() const noexcept override { return true; }
    int eventFd() const noexcept override { return -1; }
};

class PooledFakeJetty final : public Jetty {
   public:
    explicit PooledFakeJetty(uint32_t id, JfcPtr jfc = {})
        : id_(id), jfc_(std::move(jfc)) {}
    JfcPtr completionJfc() const override { return jfc_; }
    bool valid() const noexcept override { return valid_; }
    uint32_t id() const noexcept override { return id_; }
    uint32_t uasid() const noexcept override { return 0; }
    void close() { valid_ = false; }
    // Driver retirement-state model: the provider rejects READY -> RESET, so a
    // Jetty is only resettable after it entered ERROR and its flush fence was
    // proven. Tests that opt in enforce this and fail on any caller that skips
    // the transition.
    void markErrorStarted() { error_started_ = true; }
    void markFlushFenced() { flush_fenced_ = true; }
    bool errorStarted() const { return error_started_; }
    bool flushFenced() const { return flush_fenced_; }
    void markReset() { reset_ = true; }
    bool reset() const { return reset_; }

   private:
    uint32_t id_;
    JfcPtr jfc_;
    bool valid_{true};
    bool error_started_{false};
    bool flush_fenced_{false};
    bool reset_{false};
};

// Minimal fake provider for the pooled core. createJetty/deleteJetty carry
// injectable failures; every other op is a no-op success.
class PooledFakeAdapter final : public UrmaAdapter {
   public:
    bool available() const noexcept override { return true; }
    uint32_t nativeApiVersion() const noexcept override { return 1; }
    size_t nativeSegmentDescriptorSize() const noexcept override { return 16; }
    Status initialize() override { return Status::OK(); }
    Status shutdown() override { return Status::OK(); }
    Status discoverDevices(std::vector<DeviceInfo>& devices) override {
        devices.clear();
        return Status::OK();
    }
    Status openContext(const DeviceInfo&, ContextPtr& context) override {
        context = std::make_shared<PooledFakeContext>();
        return Status::OK();
    }
    Status closeContext(ContextPtr& context) override {
        context.reset();
        return Status::OK();
    }
    Status createJfc(const ContextPtr&, const JfcOptions&,
                     JfcPtr& jfc) override {
        jfc = std::make_shared<PooledFakeJfc>();
        return Status::OK();
    }
    Status deleteJfc(JfcPtr& jfc) override {
        jfc.reset();
        return Status::OK();
    }
    Status registerLocalSegment(const ContextPtr&, uint64_t, size_t,
                                const SegmentOptions&,
                                LocalSegmentPtr& segment) override {
        return Status::NotImplemented("not needed by pooled core tests");
    }
    Status unregisterLocalSegment(LocalSegmentPtr& segment) override {
        segment.reset();
        return Status::OK();
    }
    Status importRemoteSegment(const ContextPtr&, const SegmentDescriptor&,
                               const SegmentOptions&,
                               RemoteSegmentPtr& segment) override {
        return Status::NotImplemented("not needed by pooled core tests");
    }
    Status unimportRemoteSegment(RemoteSegmentPtr& segment) override {
        segment.reset();
        return Status::OK();
    }
    Status createJetty(const ContextPtr&, const JfcPtr& jfc,
                       const JettyOptions&, JettyPtr& jetty) override {
        std::function<void()> hook;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++create_calls_;
            if (!jfc) return Status::InvalidArgument("bad JFC");
            if (partial_create_failure_) {
                partial_create_failure_ = false;
                jetty =
                    std::make_shared<PooledFakeJetty>(next_jetty_id_++, jfc);
                ++created_;
                return Status::RdmaError("partial create");
            }
            if (create_failures_remaining_ > 0) {
                --create_failures_remaining_;
                jetty.reset();
                return Status::InternalError("injected createJetty failure");
            }
            if (invalid_next_create_) {
                // G-1 knob: contract violation — OK without a usable Jetty.
                invalid_next_create_ = false;
                switch (invalid_create_mode_) {
                    case InvalidJettyMode::kNotValid: {
                        // Partially allocated: a wrapper whose handle is dead.
                        auto broken = std::make_shared<PooledFakeJetty>(
                            next_jetty_id_++, jfc);
                        broken->close();
                        jetty = std::move(broken);
                        ++created_;
                        break;
                    }
                    case InvalidJettyMode::kZeroId:
                        jetty = std::make_shared<PooledFakeJetty>(0, jfc);
                        ++created_;
                        break;
                    case InvalidJettyMode::kNull:
                        jetty.reset();
                        break;
                }
                return Status::OK();
            }
            jetty = std::make_shared<PooledFakeJetty>(next_jetty_id_++, jfc);
            ++created_;
            hook = create_jetty_hook_;
        }
        // Interleave hook: copied under the lock and invoked outside it so
        // the hook may re-enter the adapter (e.g. a synchronous retirement
        // deleting this very Jetty) — mirrors FakeUrmaAdapter's semantics
        // (C12 / G-02 "创建中 stop").
        if (hook) hook();
        return Status::OK();
    }
    Status deleteJetty(JettyPtr& jetty) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!jetty) return Status::InvalidArgument("jetty is null");
        if (enforce_retire_state_machine_ && jetty->valid()) {
            auto fake = std::dynamic_pointer_cast<PooledFakeJetty>(jetty);
            if (!fake || !fake->reset()) {
                return Status::InvalidArgument("delete before RESET");
            }
        }
        if (delete_failures_remaining_ > 0) {
            --delete_failures_remaining_;
            return Status::InternalError("injected deleteJetty failure");
        }
        if (auto fake = std::dynamic_pointer_cast<PooledFakeJetty>(jetty)) {
            fake->close();
        }
        jetty.reset();
        ++deleted_;
        return Status::OK();
    }
    Status bindJetty(const JettyPtr&, const RemoteJettyInfo&) override {
        return Status::OK();
    }
    Status unbindJetty(const JettyPtr&) override { return Status::OK(); }
    Status resetJetty(const JettyPtr& jetty) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (enforce_retire_state_machine_) {
            auto fake = std::dynamic_pointer_cast<PooledFakeJetty>(jetty);
            if (fake && fake->reset()) return Status::OK();
            if (!fake || !fake->errorStarted() || !fake->flushFenced()) {
                ++illegal_reset_attempts_;
                return Status::InvalidArgument(
                    "injected provider rejection: READY -> RESET");
            }
            fake->markReset();
        }
        return Status::OK();
    }
    Status quiesceJetty(const JettyPtr& jetty, uint32_t,
                        std::vector<Completion>& completions) override {
        std::lock_guard<std::mutex> lock(mutex_);
        completions = std::move(quiesce_completions_);
        if (quiesce_failure_) {
            return Status::InternalError("injected fence failure");
        }
        if (quiesce_failures_remaining_ > 0) {
            --quiesce_failures_remaining_;
            return Status::RdmaError("injected quiesce failure");
        }
        if (auto fake = std::dynamic_pointer_cast<PooledFakeJetty>(jetty)) {
            if (fake->reset()) {
                return fake->flushFenced() ? Status::OK()
                                           : Status::InvalidArgument(
                                                 "RESET has no fence proof");
            }
            fake->markErrorStarted();
            fake->markFlushFenced();
        }
        return Status::OK();
    }
    Status post(const JettyPtr&, const std::vector<WorkRequest>& requests,
                size_t& posted_count) override {
        posted_count = requests.size();
        return Status::OK();
    }
    Status poll(const JfcPtr&, size_t,
                std::vector<Completion>& completions) override {
        completions.clear();
        return Status::OK();
    }

    void setQuiesceResult(std::vector<Completion> completions, bool failure) {
        std::lock_guard<std::mutex> lock(mutex_);
        quiesce_completions_ = std::move(completions);
        quiesce_failure_ = failure;
    }

    void failNextCreates(int count) {
        std::lock_guard<std::mutex> lock(mutex_);
        create_failures_remaining_ = count;
    }
    void failNextDeletes(int count) {
        std::lock_guard<std::mutex> lock(mutex_);
        delete_failures_remaining_ = count;
    }
    void failNextQuiesces(int count) {
        std::lock_guard<std::mutex> lock(mutex_);
        quiesce_failures_remaining_ = count;
    }
    void failNextCreateWithHandle() {
        std::lock_guard<std::mutex> lock(mutex_);
        partial_create_failure_ = true;
    }
    // Shape of the G-1 contract violation: what the next createJetty hands
    // back together with an OK status instead of a healthy Jetty.
    enum class InvalidJettyMode {
        kNotValid,  // allocated wrapper, but valid() == false
        kZeroId,    // valid() but the zero identity sentinel
        kNull,      // no Jetty at all
    };
    // G-1: makes the next createJetty return OK with an unusable Jetty.
    void setNextCreateJettyInvalid(InvalidJettyMode mode) {
        std::lock_guard<std::mutex> lock(mutex_);
        invalid_next_create_ = true;
        invalid_create_mode_ = mode;
    }
    // Installs a hook invoked inside every createJetty after the member is
    // allocated, so a test can interleave beginStop() with an in-flight
    // tryLease (G-2 "创建中 stop" on the new pool). Pass nullptr to clear it.
    void setCreateJettyHook(std::function<void()> hook) {
        std::lock_guard<std::mutex> lock(mutex_);
        create_jetty_hook_ = std::move(hook);
    }
    int created() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return created_;
    }
    int createCalls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return create_calls_;
    }
    int deleted() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return deleted_;
    }
    // Models the field provider's retirement state machine: a RESET is only
    // accepted after the Jetty entered ERROR and its flush fence was proven.
    void enforceRetireStateMachine(bool enabled) {
        std::lock_guard<std::mutex> lock(mutex_);
        enforce_retire_state_machine_ = enabled;
    }
    int illegalResetAttempts() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return illegal_reset_attempts_;
    }

   private:
    mutable std::mutex mutex_;
    std::vector<Completion> quiesce_completions_;
    bool quiesce_failure_{false};
    uint32_t next_jetty_id_ = 1;
    int create_failures_remaining_ = 0;
    int delete_failures_remaining_ = 0;
    int quiesce_failures_remaining_ = 0;
    bool partial_create_failure_ = false;
    int created_ = 0;
    int create_calls_ = 0;
    int deleted_ = 0;
    bool invalid_next_create_ = false;
    bool enforce_retire_state_machine_ = false;
    int illegal_reset_attempts_ = 0;
    InvalidJettyMode invalid_create_mode_ = InvalidJettyMode::kNotValid;
    std::function<void()> create_jetty_hook_;
};

PoolKey makePoolKey(uint64_t incarnation = 1) {
    PoolKey key;
    key.context_incarnation = incarnation;
    key.trans_mode = 1;
    key.priority = 2;
    key.bind_tp_type_mask = 0x3;
    return key;
}

AttemptKey makeAttemptKey(uint64_t task, uint64_t slice, uint64_t gen) {
    return AttemptKey{task, slice, gen};
}

// Fixture wiring one fake adapter, one budget ledger, one credit ledger and
// one pool with `desired` static Serving per pool key.
struct PoolHarness {
    std::shared_ptr<PooledFakeAdapter> adapter =
        std::make_shared<PooledFakeAdapter>();
    std::shared_ptr<NativeBudget> budget = std::make_shared<NativeBudget>();
    std::shared_ptr<JfcCreditLedger> credits =
        std::make_shared<JfcCreditLedger>();
    std::vector<std::shared_ptr<UbJfc>> jfcs;
    std::shared_ptr<SendJettyPool> pool;
    ContextPtr context = std::make_shared<PooledFakeContext>();

    Status init(size_t desired, size_t max_creating, uint64_t budget_jetties,
                uint64_t reserve, size_t jfc_count, uint64_t jfc_capacity,
                std::shared_ptr<TombstoneTable> tombstones = nullptr,
                bool background_refill = false, bool prefill = true,
                size_t extra = std::numeric_limits<size_t>::max()) {
        CHECK_STATUS(budget->configure("dev0", 0, budget_jetties, reserve));
        for (size_t index = 0; index < jfc_count; ++index) {
            CHECK_STATUS(credits->install(index, jfc_capacity));
            JfcPtr handle;
            CHECK_STATUS(adapter->createJfc(context, JfcOptions{}, handle));
            jfcs.push_back(
                std::make_shared<UbJfc>(index, adapter, std::move(handle)));
        }
        SendJettyPoolOptions options;
        options.desired_serving = desired;
        options.refill_extra_size = extra;
        options.max_creating = max_creating;
        options.tombstones = std::move(tombstones);
        options.background_refill = background_refill;
        pool = std::make_shared<SendJettyPool>(adapter, context, jfcs, budget,
                                               "dev0", credits, options);
        if (prefill) {
            const uint64_t capacity = budget_jetties > reserve
                                          ? budget_jetties - reserve
                                          : 0;
            CHECK_STATUS(pool->prefill(
                makePoolKey(), std::min<uint64_t>(desired, capacity)));
        }
        return Status::OK();
    }
};

}  // namespace

// ---------------------------------------------------------------------------
// NativeBudget (T-08 / C05)
// ---------------------------------------------------------------------------

TEST(UbNativeBudgetTest, ConfigureValidation) {
    NativeBudget budget;
    ASSERT_FALSE(budget.configure("", 0, 4, 0).ok());      // empty device key
    ASSERT_FALSE(budget.configure("dev0", 0, 0, 0).ok());  // zero budget
    // configured + reserve must not exceed the verified device limit
    ASSERT_FALSE(budget.configure("dev0", 4, 4, 1).ok());
    ASSERT_TRUE(budget.configure("dev0", 4, 4, 0).ok());
    // reconfiguring a device is rejected
    ASSERT_FALSE(budget.configure("dev0", 8, 4, 0).ok());
}

TEST(UbNativeBudgetTest, ReserveTransitionRelease) {
    NativeBudget budget;
    ASSERT_TRUE(budget.configure("dev0", 0, 2, 0).ok());

    BudgetQuantities one;
    one.jetties = 1;
    auto reservation = budget.tryReserve("dev0", BudgetRole::kBusiness, one);
    ASSERT_TRUE(reservation.has_value());
    EXPECT_EQ(reservation->state, BudgetObjectState::kCreating);

    auto snapshot = budget.snapshot("dev0");
    EXPECT_EQ(snapshot.creating_jetties, 1u);
    EXPECT_EQ(snapshot.total_jetties, 1u);

    ASSERT_TRUE(
        budget.transition(*reservation, BudgetObjectState::kActive).ok());
    snapshot = budget.snapshot("dev0");
    EXPECT_EQ(snapshot.active_jetties, 1u);
    EXPECT_EQ(snapshot.creating_jetties, 0u);

    // ACTIVE -> RETIRING -> proven release frees the budget.
    ASSERT_TRUE(
        budget.transition(*reservation, BudgetObjectState::kRetiring).ok());
    ASSERT_TRUE(budget.releaseAfterProvenDestruction(*reservation, true).ok());
    snapshot = budget.snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);
}

TEST(UbNativeBudgetTest, CeilingEnforcedAcrossRoles) {
    NativeBudget budget;
    ASSERT_TRUE(budget.configure("dev0", 0, 2, 1).ok());
    BudgetQuantities one;
    one.jetties = 1;

    // configured(2) + reserve(1) = 3 objects maximum across ALL roles.
    auto business = budget.tryReserve("dev0", BudgetRole::kBusiness, one);
    auto probe = budget.tryReserve("dev0", BudgetRole::kProbe, one);
    auto legacy = budget.tryReserve("dev0", BudgetRole::kLegacy, one);
    ASSERT_TRUE(business.has_value());
    ASSERT_TRUE(probe.has_value());
    ASSERT_TRUE(legacy.has_value());
    EXPECT_FALSE(
        budget.tryReserve("dev0", BudgetRole::kTarget, one).has_value());

    const auto snapshot = budget.snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 3u);
    EXPECT_EQ(snapshot.rejected_reservations, 1u);
}

TEST(UbNativeBudgetTest, ReplacementReserveAllowsBoundedRebuild) {
    NativeBudget budget;
    ASSERT_TRUE(budget.configure("dev0", 0, 1, 1).ok());
    BudgetQuantities one;
    one.jetties = 1;

    auto old_object = budget.tryReserve("dev0", BudgetRole::kBusiness, one);
    ASSERT_TRUE(old_object.has_value());
    ASSERT_TRUE(
        budget.transition(*old_object, BudgetObjectState::kActive).ok());
    // The old object faults and retires while still holding its budget...
    ASSERT_TRUE(
        budget.transition(*old_object, BudgetObjectState::kRetiring).ok());
    // ...the reserve allows exactly one replacement creation.
    auto replacement = budget.tryReserve("dev0", BudgetRole::kBusiness, one);
    ASSERT_TRUE(replacement.has_value());
    // A second replacement is rejected: no unlimited replacement.
    EXPECT_FALSE(
        budget.tryReserve("dev0", BudgetRole::kBusiness, one).has_value());

    ASSERT_TRUE(budget.releaseAfterProvenDestruction(*old_object, true).ok());
    auto after_release = budget.tryReserve("dev0", BudgetRole::kBusiness, one);
    EXPECT_TRUE(after_release.has_value());
}

TEST(UbNativeBudgetTest, ReleaseRequiresProofAndTerminalState) {
    NativeBudget budget;
    ASSERT_TRUE(budget.configure("dev0", 0, 2, 0).ok());
    BudgetQuantities one;
    one.jetties = 1;
    auto reservation = budget.tryReserve("dev0", BudgetRole::kBusiness, one);
    ASSERT_TRUE(reservation.has_value());

    // Unproven destruction never releases budget.
    EXPECT_FALSE(budget.releaseAfterProvenDestruction(*reservation, true)
                     .ok());  // creating: not terminal
    EXPECT_FALSE(budget.releaseAfterProvenDestruction(*reservation, false)
                     .ok());  // no proof
    ASSERT_TRUE(
        budget.transition(*reservation, BudgetObjectState::kQuarantined).ok());
    EXPECT_FALSE(
        budget.releaseAfterProvenDestruction(*reservation, false).ok());
    EXPECT_TRUE(budget.releaseAfterProvenDestruction(*reservation, true).ok());
    // Double release is rejected.
    EXPECT_FALSE(budget.releaseAfterProvenDestruction(*reservation, true).ok());
}

TEST(UbNativeBudgetTest, InvalidTransitionsRejected) {
    NativeBudget budget;
    ASSERT_TRUE(budget.configure("dev0", 0, 2, 0).ok());
    BudgetQuantities one;
    one.jetties = 1;
    auto reservation = budget.tryReserve("dev0", BudgetRole::kBusiness, one);
    ASSERT_TRUE(reservation.has_value());

    EXPECT_FALSE(
        budget.transition(*reservation, BudgetObjectState::kRetiring).ok());
    ASSERT_TRUE(
        budget.transition(*reservation, BudgetObjectState::kActive).ok());
    // Backwards transitions are rejected.
    EXPECT_FALSE(
        budget.transition(*reservation, BudgetObjectState::kCreating).ok());
    ASSERT_TRUE(
        budget.transition(*reservation, BudgetObjectState::kQuarantined).ok());
    // Quarantine is terminal except for proven release.
    EXPECT_FALSE(
        budget.transition(*reservation, BudgetObjectState::kActive).ok());
}

TEST(UbNativeBudgetTest, OverflowRejected) {
    NativeBudget budget;
    ASSERT_TRUE(budget.configure("dev0", 0, 4, 0).ok());
    BudgetQuantities huge;
    huge.jetties = UINT64_MAX;
    EXPECT_FALSE(
        budget.tryReserve("dev0", BudgetRole::kBusiness, huge).has_value());
    BudgetQuantities zero;
    EXPECT_FALSE(
        budget.tryReserve("dev0", BudgetRole::kBusiness, zero).has_value());
    EXPECT_FALSE(budget
                     .tryReserve("unknown-device", BudgetRole::kBusiness,
                                 BudgetQuantities{1, 0, 0})
                     .has_value());
}

TEST(UbNativeBudgetTest, LeakedReservationCounted) {
    NativeBudget budget;
    ASSERT_TRUE(budget.configure("dev0", 0, 2, 0).ok());
    BudgetQuantities one;
    one.jetties = 1;
    auto reservation = budget.tryReserve("dev0", BudgetRole::kBusiness, one);
    ASSERT_TRUE(reservation.has_value());
    budget.recordLeakedReservation(*reservation);
    const auto snapshot = budget.snapshot("dev0");
    EXPECT_EQ(snapshot.leaked_reservations, 1u);
    // The leak keeps the budget charged.
    EXPECT_EQ(snapshot.total_jetties, 1u);
}

TEST(UbNativeBudgetTest, ReleaseUnallocatedRollsBackCreatingOnly) {
    NativeBudget budget;
    ASSERT_TRUE(budget.configure("dev0", 4, 2, 0).ok());
    BudgetQuantities one;
    one.jetties = 1;

    // The rollback is only for reservations that never reached the
    // provider: a published (active) object must retire through the
    // proven-destruction gate instead.
    auto active = budget.tryReserve("dev0", BudgetRole::kTarget, one);
    ASSERT_TRUE(active.has_value());
    ASSERT_TRUE(budget.transition(*active, BudgetObjectState::kActive).ok());
    EXPECT_TRUE(budget.releaseUnallocated(*active).IsInvalidArgument());

    auto rolled_back = budget.tryReserve("dev0", BudgetRole::kTarget, one);
    ASSERT_TRUE(rolled_back.has_value());
    EXPECT_TRUE(budget.releaseUnallocated(*rolled_back).ok());
    EXPECT_FALSE(rolled_back->valid());

    // Only the active reservation stays charged, and the rolled-back slot
    // is reusable: the configured budget of 2 still admits one more.
    auto snapshot = budget.snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 1u);
    EXPECT_EQ(snapshot.active_jetties, 1u);
    auto retry = budget.tryReserve("dev0", BudgetRole::kTarget, one);
    EXPECT_TRUE(retry.has_value());
}

// ---------------------------------------------------------------------------
// JfcCreditLedger (T-10 admission tickets). Task-level K lives on
// UbTask and is covered by ub_admission_test.cpp (D-6/R-3).
// ---------------------------------------------------------------------------

TEST(UbAdmissionTest, JfcCreditRoundTrip) {
    JfcCreditLedger credits;
    ASSERT_TRUE(credits.install(0, 3).ok());
    ASSERT_FALSE(credits.install(0, 3).ok());  // reinstall rejected
    ASSERT_FALSE(credits.install(1, 0).ok());  // zero capacity rejected

    auto first = credits.tryReserve(0, 1);
    auto second = credits.tryReserve(0, 2);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(credits.outstanding(0), 3u);
    // Capacity exhausted: non-blocking defer.
    EXPECT_FALSE(credits.tryReserve(0, 1).has_value());
    EXPECT_EQ(credits.rejectedReservations(0), 1u);

    credits.release(0, *first);
    EXPECT_EQ(credits.outstanding(0), 2u);
    // Double release is a harmless no-op (never underflows).
    credits.release(0, *first);
    EXPECT_EQ(credits.outstanding(0), 2u);
    credits.release(0, *second);
    EXPECT_EQ(credits.outstanding(0), 0u);
}

TEST(UbAdmissionTest, JfcCreditRejectsOversizedReservation) {
    JfcCreditLedger credits;
    ASSERT_TRUE(credits.install(0, 2).ok());
    EXPECT_FALSE(credits.tryReserve(0, 3).has_value());
    EXPECT_FALSE(credits.tryReserve(9, 1).has_value());  // unknown JFC
}

// ---------------------------------------------------------------------------
// SendJettyPool (T-09 / C06)
// ---------------------------------------------------------------------------

TEST(UbSendJettyPoolTest, LeasesUseOnlyPrefilledMembers) {
    PoolHarness harness;
    ASSERT_TRUE(harness
                    .init(/*desired=*/3, /*max_creating=*/2,
                          /*budget=*/8, /*reserve=*/0, /*jfcs=*/2,
                          /*jfc_capacity=*/16)
                    .ok());
    const auto key = makePoolKey();
    const int prefilled_creates = harness.adapter->createCalls();

    std::vector<LeaseWithCredit> leases;
    for (uint64_t generation = 1; generation <= 3; ++generation) {
        LeaseWithCredit grant;
        ASSERT_TRUE(harness.pool
                        ->tryLease(key,
                                   makeAttemptKey(1, generation, generation),
                                   grant)
                        .ok());
        ASSERT_TRUE(grant.lease.valid());
        leases.push_back(std::move(grant));
    }

    // Every lease owns a unique lane (exclusive per attempt, INV03/INV04).
    std::set<std::pair<uint32_t, uint64_t>> lanes;
    for (const auto& grant : leases) {
        lanes.emplace(grant.lease.lane().jetty_id,
                      grant.lease.lane().lane_generation);
    }
    EXPECT_EQ(lanes.size(), 3u);
    EXPECT_EQ(harness.adapter->created(), 3);
    EXPECT_EQ(harness.adapter->createCalls(), prefilled_creates);
    EXPECT_EQ(harness.pool->servingCount(key), 3u);

    // All-IN_USE does not expand the pool: the next lease defers.
    LeaseWithCredit deferred;
    const Status status =
        harness.pool->tryLease(key, makeAttemptKey(1, 99, 99), deferred);
    EXPECT_TRUE(status.IsTooManyRequests());
    EXPECT_EQ(harness.adapter->created(), 3);
    EXPECT_EQ(harness.pool->stats().pool_misses, 1u);
}

TEST(UbSendJettyPoolTest, ReturnThenLeaseReusesLifoOrder) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16).ok());
    const auto key = makePoolKey();

    LeaseWithCredit first;
    LeaseWithCredit second;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), first).ok());
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 2, 1), second).ok());
    const uint32_t first_id = first.lease.lane().jetty_id;
    const uint32_t second_id = second.lease.lane().jetty_id;
    ASSERT_NE(first_id, second_id);

    // Return first then second: LIFO means the next lease takes `second`.
    ASSERT_TRUE(harness.pool->returnOnce(std::move(first.lease), true).ok());
    ASSERT_TRUE(harness.pool->returnOnce(std::move(second.lease), true).ok());

    LeaseWithCredit third;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 3, 1), third).ok());
    EXPECT_EQ(third.lease.lane().jetty_id, second_id);
    LeaseWithCredit fourth;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 4, 1), fourth).ok());
    EXPECT_EQ(fourth.lease.lane().jetty_id, first_id);
    // Reuse: no additional native creation.
    EXPECT_EQ(harness.adapter->created(), 2);
}

TEST(UbSendJettyPoolTest, JfcCreditMatchingSkipsExhaustedMember) {
    PoolHarness harness;
    // Two JFCs with one WR credit each; two members rotate across them.
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 2, 1).ok());
    const auto key = makePoolKey();

    LeaseWithCredit first;
    LeaseWithCredit second;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), first).ok());
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 2, 1), second).ok());
    ASSERT_NE(first.jfc_index, second.jfc_index);
    const size_t exhausted_jfc = first.jfc_index;
    const uint32_t other_jetty = second.lease.lane().jetty_id;

    ASSERT_TRUE(harness.pool->returnOnce(std::move(first.lease), true).ok());
    harness.credits->release(first.jfc_index, first.jfc_credit_token);
    ASSERT_TRUE(harness.pool->returnOnce(std::move(second.lease), true).ok());
    harness.credits->release(second.jfc_index, second.jfc_credit_token);

    // Exhaust the credit of the most recently returned member's JFC: the
    // lease must skip it inside the LIFO order and take the other member.
    auto blocker = harness.credits->tryReserve(exhausted_jfc, 1);
    ASSERT_TRUE(blocker.has_value());

    LeaseWithCredit matched;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 3, 1), matched).ok());
    EXPECT_EQ(matched.lease.lane().jetty_id, other_jetty);
    EXPECT_EQ(matched.jfc_index, second.jfc_index);

    // Complete the matched attempt, then exhaust the remaining JFC too:
    // with both JFC credits gone the lease defers (no bypass).
    ASSERT_TRUE(harness.pool->returnOnce(std::move(matched.lease), true).ok());
    harness.credits->release(matched.jfc_index, matched.jfc_credit_token);
    auto blocker2 = harness.credits->tryReserve(second.jfc_index, 1);
    ASSERT_TRUE(blocker2.has_value());
    LeaseWithCredit deferred;
    EXPECT_TRUE(harness.pool->tryLease(key, makeAttemptKey(1, 4, 1), deferred)
                    .IsTooManyRequests());

    harness.credits->release(exhausted_jfc, *blocker);
    harness.credits->release(second.jfc_index, *blocker2);
}

TEST(UbSendJettyPoolTest, BudgetExhaustionDefersWithoutCreation) {
    PoolHarness harness;
    // Budget allows 2 Jettys while Serving wants 4.
    ASSERT_TRUE(harness.init(4, 2, 2, 0, 1, 16).ok());
    const auto key = makePoolKey();

    std::vector<LeaseWithCredit> leases;
    for (uint64_t generation = 1; generation <= 2; ++generation) {
        LeaseWithCredit grant;
        ASSERT_TRUE(harness.pool
                        ->tryLease(key,
                                   makeAttemptKey(1, generation, generation),
                                   grant)
                        .ok());
        leases.push_back(std::move(grant));
    }
    ASSERT_TRUE(
        harness.pool->returnOnce(std::move(leases[0].lease), true).ok());
    ASSERT_TRUE(
        harness.pool->returnOnce(std::move(leases[1].lease), true).ok());

    // Hold both members in use again, then exhaust budget behind them: the
    // pool can never grow past the device budget.
    LeaseWithCredit hold_first;
    LeaseWithCredit hold_second;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(2, 1, 1), hold_first).ok());
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(2, 2, 1), hold_second).ok());
    LeaseWithCredit deferred;
    EXPECT_TRUE(harness.pool->tryLease(key, makeAttemptKey(2, 3, 1), deferred)
                    .IsTooManyRequests());
    EXPECT_EQ(harness.adapter->created(), 2);

    const auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.active_jetties, 2u);
    EXPECT_EQ(snapshot.rejected_reservations, 0U);
}

TEST(UbSendJettyPoolTest, CreateFailureDefersAndReleasesBudget) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16, nullptr, false, false).ok());
    const auto key = makePoolKey();
    harness.adapter->failNextCreates(1);

    EXPECT_FALSE(harness.pool->prefill(key, 1).ok());
    EXPECT_EQ(harness.pool->stats().create_failures, 1u);
    // The failed creation released its budget reservation.
    const auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);

    // An explicit prefill attempt can recover after the provider clears.
    ASSERT_TRUE(harness.pool->prefill(key, 1).ok());
    LeaseWithCredit grant;
    ASSERT_TRUE(harness.pool->tryLease(key, makeAttemptKey(1, 2, 1), grant).ok());
    EXPECT_TRUE(grant.lease.valid());
}

TEST(UbSendJettyPoolTest, BlockedCreationDoesNotBlockAnotherPoolsUnregister) {
    PoolHarness other;
    ASSERT_TRUE(other.init(1, 1, 8, 0, 1, 16, nullptr, true, false).ok());
    ASSERT_TRUE(other.pool->initialize(makePoolKey()).ok());
    const auto ready =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!other.pool->idleCount(makePoolKey()) &&
           std::chrono::steady_clock::now() < ready)
        std::this_thread::yield();
    ASSERT_EQ(other.pool->idleCount(makePoolKey()), 1U);
    PoolHarness first;
    ASSERT_TRUE(first.init(1, 1, 8, 0, 1, 16, nullptr, false, false).ok());
    SendJettyPoolOptions options;
    options.desired_serving = 1;
    options.background_refill = true;
    options.stop_timeout_ms = 20;
    auto pool = std::make_shared<SendJettyPool>(first.adapter, first.context,
                                                first.jfcs, first.budget,
                                                "dev0", first.credits, options);
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false, release = false;
    first.adapter->setCreateJettyHook([&] {
        std::unique_lock<std::mutex> lock(mutex);
        entered = true;
        cv.notify_all();
        cv.wait(lock, [&] { return release; });
    });
    ASSERT_TRUE(pool->initialize(makePoolKey()).ok());
    bool observed;
    {
        std::unique_lock<std::mutex> lock(mutex);
        observed =
            cv.wait_for(lock, std::chrono::seconds(2), [&] { return entered; });
    }
    EXPECT_TRUE(observed);
    pool->beginStop();
    EXPECT_TRUE(pool->drainIdle().IsTooManyRequests());
    const auto start = std::chrono::steady_clock::now();
    other.pool->beginStop();
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(100));
    EXPECT_TRUE(other.pool->drainIdle().ok());
    {
        std::lock_guard<std::mutex> lock(mutex);
        release = true;
    }
    cv.notify_all();
    Status stopped;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    do {
        stopped = pool->drainIdle();
    } while (!stopped.ok() && std::chrono::steady_clock::now() < deadline);
    EXPECT_TRUE(stopped.ok());
    EXPECT_EQ(pool->servingCount(makePoolKey()), 0U);
    EXPECT_EQ(first.budget->snapshot("dev0").total_jetties, 0U);
    first.adapter->setCreateJettyHook({});
}

TEST(UbSendJettyPoolTest, InstallationRollbackWorksBeforeControllerAttachment) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16, nullptr, false, false).ok());
    SendJettyPoolOptions options;
    options.desired_serving = options.initial_size = 1;
    options.async_drain = options.background_delete = true;
    auto pool = std::make_shared<SendJettyPool>(
        harness.adapter, harness.context, harness.jfcs, harness.budget, "dev0",
        harness.credits, options);
    ASSERT_TRUE(pool->initialize(makePoolKey()).ok());
    ASSERT_FALSE(pool->drainController());
    ASSERT_TRUE(pool->drainIdle().ok());
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0U);
}

TEST(UbSendJettyPoolTest, InitializePropagatesPrefillFailure) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 1, 8, 0, 1, 16, nullptr, false, false).ok());
    SendJettyPoolOptions options;
    options.desired_serving = options.initial_size = 2;
    options.background_refill = true;
    auto pool = std::make_shared<SendJettyPool>(
        harness.adapter, harness.context, harness.jfcs, harness.budget, "dev0",
        harness.credits, options);
    harness.adapter->failNextCreates(1);
    EXPECT_FALSE(pool->initialize(makePoolKey()).ok());
    EXPECT_EQ(pool->servingCount(makePoolKey()), 0U);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0U);
}

TEST(UbSendJettyPoolTest, ZeroExtraBlocksReplacementUntilDestruction) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16, nullptr, false, true, 0).ok());
    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(makePoolKey(), makeAttemptKey(1, 1, 1), grant)
            .ok());
    harness.adapter->failNextQuiesces(1);
    ASSERT_TRUE(
        harness.pool->retireFaulted(std::move(grant.lease), "fault").ok());
    EXPECT_FALSE(harness.pool->prefill(makePoolKey(), 1).ok());
    EXPECT_EQ(harness.adapter->created(), 1);
    ASSERT_TRUE(harness.pool->drainQuarantined().ok());
    ASSERT_TRUE(harness.pool->prefill(makePoolKey(), 1).ok());
    EXPECT_EQ(harness.adapter->created(), 2);
    harness.credits->release(grant.jfc_index, grant.jfc_credit_token);
}

TEST(UbSendJettyPoolTest, LegacyConfigValuesRemainValidOutsidePooledRm) {
    Config config;
    config.set("transports/ub/probe/failure_threshold", 4);
    config.set("transports/ub/jetty_pool/async_drain", false);
    UbParams params;
    ASSERT_TRUE(UbParams::FromConfig(config, params).ok());
    EXPECT_EQ(params.probe.failure_threshold, 4U);
    EXPECT_FALSE(params.jetty_pool.async_drain);
}

TEST(UbSendJettyPoolTest, PrefillCreatesExactlyTheRequestedTarget) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(4, 1, 8, 0, 2, 16).ok());
    EXPECT_EQ(harness.pool->idleCount(makePoolKey()), 4U);
    EXPECT_EQ(harness.pool->stats().creating_members, 0U);
    EXPECT_EQ(harness.adapter->created(), 4);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 4U);
}

TEST(UbSendJettyPoolTest, PrefillFailureRollsBackTheWholeBatch) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(3, 2, 8, 0, 1, 16, nullptr, false, false).ok());
    bool first = true;
    harness.adapter->setCreateJettyHook([&] {
        if (first) {
            first = false;
            harness.adapter->failNextCreates(1);
        }
    });
    EXPECT_FALSE(harness.pool->prefill(makePoolKey(), 3).ok());
    EXPECT_EQ(harness.pool->idleCount(makePoolKey()), 0U);
    EXPECT_EQ(harness.pool->servingCount(makePoolKey()), 0U);
    EXPECT_EQ(harness.adapter->created(), 1);
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0U);
}

TEST(UbSendJettyPoolTest, SharedCoordinatorUsesOneThreadAndRefillsEachPool) {
    PoolHarness first;
    PoolHarness second;
    ASSERT_TRUE(first.init(1, 1, 8, 0, 1, 16, nullptr, true, false).ok());
    ASSERT_TRUE(second.init(1, 1, 8, 0, 1, 16, nullptr, true, false).ok());
    ASSERT_TRUE(first.pool->initialize(makePoolKey()).ok());
    ASSERT_TRUE(second.pool->initialize(makePoolKey()).ok());
    EXPECT_EQ(JettyRefillCoordinator::instance().threadCount(), 1U);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while ((first.pool->idleCount(makePoolKey()) == 0 ||
            second.pool->idleCount(makePoolKey()) == 0) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(first.pool->idleCount(makePoolKey()), 1U);
    EXPECT_EQ(second.pool->idleCount(makePoolKey()), 1U);
    first.pool->beginStop();
    EXPECT_EQ(JettyRefillCoordinator::instance().threadCount(), 1U);
    second.pool->beginStop();
    EXPECT_EQ(JettyRefillCoordinator::instance().registrationCount(), 0U);
    ASSERT_TRUE(first.pool->drainIdle().ok());
    ASSERT_TRUE(second.pool->drainIdle().ok());
    const auto stopped =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (JettyRefillCoordinator::instance().threadCount() != 0 &&
           std::chrono::steady_clock::now() < stopped)
        std::this_thread::yield();
    EXPECT_EQ(JettyRefillCoordinator::instance().threadCount(), 0U);
}

TEST(UbSendJettyPoolTest, SharedCoordinatorRotatesAcrossPoolKeys) {
    PoolHarness first;
    PoolHarness second;
    ASSERT_TRUE(first.init(2, 1, 8, 0, 1, 16, nullptr, true, false).ok());
    ASSERT_TRUE(second.init(1, 1, 8, 0, 1, 16, nullptr, true, false).ok());

    std::mutex events_mutex;
    std::condition_variable events_cv;
    std::vector<int> events;
    bool first_entered = false;
    bool release_first = false;
    first.adapter->setCreateJettyHook([&] {
        std::unique_lock<std::mutex> lock(events_mutex);
        events.push_back(1);
        first_entered = true;
        events_cv.notify_all();
        events_cv.wait(lock, [&] { return release_first; });
    });
    second.adapter->setCreateJettyHook([&] {
        std::lock_guard<std::mutex> lock(events_mutex);
        events.push_back(2);
        events_cv.notify_all();
    });

    ASSERT_TRUE(first.pool->initialize(makePoolKey()).ok());
    bool entered = false;
    {
        std::unique_lock<std::mutex> lock(events_mutex);
        entered = events_cv.wait_for(lock, std::chrono::seconds(2),
                                     [&] { return first_entered; });
    }
    const Status second_initialized = second.pool->initialize(makePoolKey());
    {
        std::lock_guard<std::mutex> lock(events_mutex);
        release_first = true;
    }
    events_cv.notify_all();
    ASSERT_TRUE(entered);
    ASSERT_TRUE(second_initialized.ok());
    {
        std::unique_lock<std::mutex> lock(events_mutex);
        ASSERT_TRUE(events_cv.wait_for(lock, std::chrono::seconds(2), [&] {
            return events.size() >= 3;
        }));
        EXPECT_EQ(events[0], 1);
        EXPECT_EQ(events[1], 2);
        EXPECT_EQ(events[2], 1);
    }
    first.pool->beginStop();
    second.pool->beginStop();
}

TEST(UbSendJettyPoolTest, FixedBackoffIgnoresWakeUntilDeadline) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16, nullptr, true, false).ok());
    std::atomic<uint64_t> clock{1'000'000'000ULL};
    harness.adapter->failNextCreates(1);
    SendJettyPoolOptions options;
    options.desired_serving = 1;
    options.max_creating = 1;
    options.background_refill = true;
    options.initial_size = 0;
    options.refill_interval_ms = 50;
    options.now_ns = [&] { return clock.load(std::memory_order_acquire); };
    auto retry_pool = std::make_shared<SendJettyPool>(
        harness.adapter, harness.context, harness.jfcs, harness.budget, "dev0",
        harness.credits, options);
    ASSERT_TRUE(retry_pool->initialize(makePoolKey()).ok());
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (retry_pool->stats().create_failures == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(retry_pool->stats().create_failures, 1U);
    const int failed_calls = harness.adapter->createCalls();
    JettyRefillCoordinator::instance().notifyPool(retry_pool.get());
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(harness.adapter->createCalls(), failed_calls);
    clock.fetch_add(51'000'000ULL, std::memory_order_release);
    JettyRefillCoordinator::instance().notifyPool(retry_pool.get());
    const auto retry_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (harness.adapter->created() == 0 &&
           std::chrono::steady_clock::now() < retry_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(harness.adapter->created(), 1);
    retry_pool->beginStop();
}

TEST(UbSendJettyPoolTest, EmptyBusinessLeaseDoesNotCreateJetty) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16, nullptr, false, false).ok());
    const auto calls_before = harness.adapter->createCalls();

    LeaseWithCredit grant;
    EXPECT_TRUE(harness.pool
                    ->tryLease(makePoolKey(), makeAttemptKey(1, 1, 1), grant)
                    .IsTooManyRequests());
    EXPECT_FALSE(grant.lease.valid());
    EXPECT_EQ(harness.adapter->createCalls(), calls_before);
    EXPECT_EQ(harness.pool->stats().pool_misses, 1U);
}

// G-1 (T-09): createJetty returning OK with a partially allocated (invalid)
// Jetty or a valid one carrying the zero identity sentinel must fail closed.
// The member is never published, the invalid wrapper retires without a reset
// while the zero-ID one goes through the full RESET-before-delete contract,
// the budget is released only after the delete is proven, and tryLease defers
// so the next round can succeed.
TEST(UbSendJettyPoolTest, CreateOkInvalidJettyFailsClosedAndDefers) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16, nullptr, false, false).ok());
    const auto key = makePoolKey();

    // OK + invalid Jetty: wrapper-only retirement, budget proven-released.
    harness.adapter->setNextCreateJettyInvalid(
        PooledFakeAdapter::InvalidJettyMode::kNotValid);
    EXPECT_FALSE(harness.pool->prefill(key, 1).ok());
    EXPECT_EQ(harness.pool->stats().create_failures, 1u);
    EXPECT_EQ(harness.pool->stats().created_members, 0u);
    EXPECT_EQ(harness.pool->servingCount(key), 0u);
    EXPECT_EQ(harness.adapter->deleted(), 1);
    auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);
    EXPECT_EQ(snapshot.quarantined_jetties, 0u);

    // OK + valid Jetty with the zero identity sentinel: same fail-closed
    // outcome through the RESET-before-delete retirement.
    harness.adapter->setNextCreateJettyInvalid(
        PooledFakeAdapter::InvalidJettyMode::kZeroId);
    EXPECT_FALSE(harness.pool->prefill(key, 1).ok());
    EXPECT_EQ(harness.pool->stats().create_failures, 2u);
    EXPECT_EQ(harness.adapter->deleted(), 2);
    snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);
    EXPECT_EQ(snapshot.quarantined_jetties, 0u);

    // The next round succeeds: the pool recovered without a restart.
    ASSERT_TRUE(harness.pool->prefill(key, 1).ok());
    LeaseWithCredit grant;
    ASSERT_TRUE(harness.pool->tryLease(key, makeAttemptKey(1, 3, 1), grant).ok());
    EXPECT_TRUE(grant.lease.valid());
    EXPECT_NE(grant.lease.lane().jetty_id, 0u);
}

// G-1 (T-09): OK with a null Jetty allocated nothing: no native retirement
// is needed, the reservation is released and the next round succeeds.
TEST(UbSendJettyPoolTest, CreateOkNullJettyFailsClosedAndDefers) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16, nullptr, false, false).ok());
    const auto key = makePoolKey();

    harness.adapter->setNextCreateJettyInvalid(
        PooledFakeAdapter::InvalidJettyMode::kNull);
    EXPECT_FALSE(harness.pool->prefill(key, 1).ok());
    EXPECT_EQ(harness.pool->stats().create_failures, 1u);
    EXPECT_EQ(harness.adapter->created(), 0);
    EXPECT_EQ(harness.adapter->deleted(), 0);
    const auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);

    ASSERT_TRUE(harness.pool->prefill(key, 1).ok());
    LeaseWithCredit grant;
    ASSERT_TRUE(harness.pool->tryLease(key, makeAttemptKey(1, 2, 1), grant).ok());
    EXPECT_TRUE(grant.lease.valid());
}

TEST(UbSendJettyPoolTest, StopRejectsNewLeasesAndRetiresOutstanding) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16, nullptr, false, false).ok());
    const auto key = makePoolKey();
    ASSERT_TRUE(harness.pool->prefill(key, 1).ok());

    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), grant).ok());

    harness.pool->beginStop();
    EXPECT_TRUE(harness.pool->stopping());

    LeaseWithCredit rejected;
    EXPECT_TRUE(harness.pool->tryLease(key, makeAttemptKey(1, 2, 1), rejected)
                    .IsTooManyRequests());
    EXPECT_EQ(harness.pool->stats().stop_rejections, 1u);

    // An outstanding lease still settles; its member retires instead of
    // re-entering the idle stack.
    ASSERT_TRUE(harness.pool->returnOnce(std::move(grant.lease), true).ok());
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(harness.pool->servingCount(key), 0u);
    const auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);
}

// G-2 (T-09): beginStop() interleaved with an in-flight creation must roll
// the whole lease back. Nothing is published, the freshly created Jetty is
// deleted, the budget is released after the proven delete, and the pool
// permanently rejects later leases.
TEST(UbSendJettyPoolTest, StopInterleavedWithCreationRollsBackWithoutPublishing) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 2, 8, 0, 1, 16, nullptr, false, false).ok());
    const auto key = makePoolKey();

    // The stop lands inside createJetty during the explicit startup prefill.
    harness.adapter->setCreateJettyHook([&] { harness.pool->beginStop(); });
    EXPECT_FALSE(harness.pool->prefill(key, 1).ok());
    EXPECT_TRUE(harness.pool->stopping());

    // The member created inside the window was deleted, never published.
    EXPECT_EQ(harness.adapter->created(), 1);
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(harness.pool->stats().created_members, 0u);
    EXPECT_EQ(harness.pool->servingCount(key), 0u);
    // Proven destruction released the reservation: nothing stays charged.
    const auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);
    EXPECT_EQ(snapshot.quarantined_jetties, 0u);

    // With the hook cleared the pool still rejects: stopping is permanent.
    harness.adapter->setCreateJettyHook(nullptr);
    LeaseWithCredit rejected;
    EXPECT_TRUE(harness.pool
                    ->tryLease(key, makeAttemptKey(1, 2, 1), rejected)
                    .IsTooManyRequests());
    EXPECT_EQ(harness.pool->stats().stop_rejections, 1u);
    EXPECT_EQ(harness.adapter->created(), 1);
}

TEST(UbSendJettyPoolTest, FaultRetiresPermanently) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16).ok());
    const auto key = makePoolKey();

    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), grant).ok());
    const uint32_t faulted_id = grant.lease.lane().jetty_id;
    ASSERT_TRUE(
        harness.pool->retireFaulted(std::move(grant.lease), "cqe error").ok());
    EXPECT_EQ(harness.adapter->deleted(), 1);

    // The other prefilled member remains available; retirement does not
    // synchronously create a replacement on the business lease path.
    LeaseWithCredit next;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 2, 1), next).ok());
    EXPECT_NE(next.lease.lane().jetty_id, faulted_id);
    EXPECT_EQ(harness.adapter->created(), 2);
    const auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.active_jetties, 1u);
    EXPECT_EQ(snapshot.total_jetties, 1u);
}

TEST(UbSendJettyPoolTest, GateFailedReturnRetiresMember) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16).ok());
    const auto key = makePoolKey();

    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), grant).ok());
    // completion_gate_passed=false: the member retires even though no fault
    // was reported (Unknown responsibility is never reused, INV08/INV09).
    ASSERT_TRUE(harness.pool->returnOnce(std::move(grant.lease), false).ok());
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(harness.pool->servingCount(key), 1u);
}

TEST(UbSendJettyPoolTest, DoubleReturnRejected) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16).ok());
    const auto key = makePoolKey();

    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), grant).ok());
    SliceJettyLease lease = std::move(grant.lease);
    // Fabricate a second lease on the same member to force a double return.
    SliceJettyLease duplicate;
    duplicate.pool_ = harness.pool;
    duplicate.member_ = lease.member();
    duplicate.attempt_ = lease.attempt();

    ASSERT_TRUE(harness.pool->returnOnce(std::move(lease), true).ok());
    EXPECT_TRUE(harness.pool->returnOnce(std::move(duplicate), true)
                    .IsInvalidArgument());
    EXPECT_EQ(harness.pool->stats().double_returns, 1u);
}

TEST(UbSendJettyPoolTest, DroppedLeaseQuarantinesAndKeepsBudget) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16).ok());
    const auto key = makePoolKey();

    {
        LeaseWithCredit grant;
        ASSERT_TRUE(
            harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), grant).ok());
        // The lease drops without returnOnce(): responsibility is unknown.
    }

    const auto stats = harness.pool->stats();
    EXPECT_EQ(stats.leaked_leases, 1u);
    EXPECT_EQ(stats.quarantined_members, 1u);
    EXPECT_EQ(stats.in_use_members, 0u);
    // The budget stays charged while destruction is unproven (INV09).
    auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.quarantined_jetties, 1u);
    EXPECT_EQ(harness.adapter->deleted(), 0);

    // Shutdown drains the quarantine: proven deletion releases the budget.
    ASSERT_TRUE(harness.pool->drainQuarantined().ok());
    ASSERT_TRUE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.adapter->deleted(), 2);
    snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);
}

TEST(UbSendJettyPoolTest, DeleteFailureQuarantinesRetiredMember) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16).ok());
    const auto key = makePoolKey();

    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), grant).ok());
    harness.adapter->failNextDeletes(1);
    ASSERT_TRUE(
        harness.pool->retireFaulted(std::move(grant.lease), "cqe error").ok());

    // Unknown destruction keeps owner and budget (INV10).
    EXPECT_EQ(harness.pool->stats().quarantined_members, 1u);
    auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.quarantined_jetties, 1u);

    // A later drain attempt succeeds and releases the budget.
    ASSERT_TRUE(harness.pool->drainQuarantined().ok());
    ASSERT_TRUE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.adapter->deleted(), 2);
    snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);
}

TEST(UbSendJettyPoolTest, DrainIdleDeletesOnlyIdleMembers) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(3, 2, 8, 0, 1, 16).ok());
    const auto key = makePoolKey();

    std::vector<LeaseWithCredit> leases;
    for (uint64_t generation = 1; generation <= 3; ++generation) {
        LeaseWithCredit grant;
        ASSERT_TRUE(harness.pool
                        ->tryLease(key,
                                   makeAttemptKey(1, generation, generation),
                                   grant)
                        .ok());
        leases.push_back(std::move(grant));
    }
    ASSERT_TRUE(
        harness.pool->returnOnce(std::move(leases[0].lease), true).ok());
    ASSERT_TRUE(
        harness.pool->returnOnce(std::move(leases[1].lease), true).ok());
    // One member remains leased. S1-R3: a lease that outlived the shutdown
    // barrier is exactly the RC-03 violation, so drainIdle() must report it
    // rather than claim a clean teardown - while still deleting every member
    // it does own and leaving the leased one untouched.
    EXPECT_FALSE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.pool->unprovenCount(), 1U);
    EXPECT_EQ(harness.adapter->deleted(), 2);
    EXPECT_EQ(harness.pool->servingCount(key), 1u);
    ASSERT_TRUE(
        harness.pool->returnOnce(std::move(leases[2].lease), true).ok());
}

// S1-R3: the drainIdle() verdict must track the ownership that is actually
// unproven, not a one-shot flag. A live lease keeps the barrier non-OK with its
// budget charged; settling it clears both, and the next barrier is clean.
TEST(UbSendJettyPoolTest, DrainIdleVerdictTracksUnprovenOwnership) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 1, 8, 0, 1, 16).ok());
    const auto key = makePoolKey();
    LeaseWithCredit first;
    LeaseWithCredit second;
    ASSERT_TRUE(harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), first).ok());
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 2, 1), second).ok());
    // One member returns to idle: the barrier owns it and proves it.
    ASSERT_TRUE(harness.pool->returnOnce(std::move(first.lease), true).ok());
    harness.credits->release(first.jfc_index, first.jfc_credit_token);

    EXPECT_FALSE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.pool->unprovenCount(), 1U);
    EXPECT_EQ(harness.adapter->deleted(), 1);
    // The leased member keeps its handle and its budget charge.
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 1u);

    // The pool is stopping now, so settling the lease retires the member
    // synchronously; that removes the last unproven owner.
    ASSERT_TRUE(harness.pool->returnOnce(std::move(second.lease), true).ok());
    harness.credits->release(second.jfc_index, second.jfc_credit_token);
    EXPECT_EQ(harness.pool->unprovenCount(), 0u);
    EXPECT_EQ(harness.adapter->deleted(), 2);
    ASSERT_TRUE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0u);
}

// The provider rejects READY -> RESET and logs a kernel error for every
// attempt. With the fake provider modelling that rule, a normal retirement of
// idle members (which never entered ERROR on their own) must still pass
// ERROR -> flush fence -> RESET: zero illegal RESET attempts, every member
// deleted and its budget released.
TEST(UbSendJettyPoolTest, IdleRetirementFencesBeforeReset) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(2, 2, 8, 0, 1, 16).ok());
    harness.adapter->enforceRetireStateMachine(true);
    const auto key = makePoolKey();

    std::vector<LeaseWithCredit> leases;
    for (uint64_t generation = 1; generation <= 2; ++generation) {
        LeaseWithCredit grant;
        ASSERT_TRUE(harness.pool
                        ->tryLease(key,
                                   makeAttemptKey(1, generation, generation),
                                   grant)
                        .ok());
        leases.push_back(std::move(grant));
    }
    for (auto& grant : leases) {
        ASSERT_TRUE(harness.pool->returnOnce(std::move(grant.lease), true).ok());
        harness.credits->release(grant.jfc_index, grant.jfc_credit_token);
    }
    EXPECT_EQ(harness.pool->stats().idle_members, 2u);

    ASSERT_TRUE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.adapter->illegalResetAttempts(), 0);
    EXPECT_EQ(harness.adapter->deleted(), 2);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0u);
}

// The same rule applies to a provider contract violation: an OK create with an
// unusable (zero-id) Jetty. The rollback must not shortcut to RESET just
// because the member never posted a WR.
TEST(UbSendJettyPoolTest, UnpublishedCreationRetirementFencesBeforeReset) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16, nullptr, false, false).ok());
    harness.adapter->enforceRetireStateMachine(true);
    harness.adapter->setNextCreateJettyInvalid(
        PooledFakeAdapter::InvalidJettyMode::kZeroId);
    const auto key = makePoolKey();

    EXPECT_FALSE(harness.pool->prefill(key, 1).ok());
    EXPECT_EQ(harness.adapter->illegalResetAttempts(), 0);
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0u);
}

TEST(UbSendJettyPoolTest, ResetThenFailedDeleteKeepsProofForRetry) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16).ok());
    harness.adapter->enforceRetireStateMachine(true);
    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(makePoolKey(), makeAttemptKey(1, 1, 1), grant)
            .ok());
    ASSERT_TRUE(harness.pool->returnOnce(std::move(grant.lease), true).ok());
    harness.credits->release(grant.jfc_index, grant.jfc_credit_token);
    harness.adapter->failNextDeletes(1);
    EXPECT_FALSE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 1U);
    ASSERT_TRUE(harness.pool->drainQuarantined().ok());
    EXPECT_EQ(harness.pool->unprovenCount(), 0U);
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(harness.adapter->illegalResetAttempts(), 0);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0U);
}

TEST(UbLegacyJettyRetirementTest, PartialCreateKeepsHandleUntilDrain) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16).ok());
    harness.adapter->enforceRetireStateMachine(true);
    UbSendJettyPool pool(harness.adapter, harness.context, harness.jfcs, {});
    harness.adapter->failNextCreateWithHandle();
    harness.adapter->failNextQuiesces(1);
    std::vector<JettyPtr> handles;
    std::vector<size_t> indices;
    EXPECT_FALSE(pool.acquire(1, handles, indices).ok());
    EXPECT_TRUE(handles.empty());
    EXPECT_EQ(pool.idleCount(), 1U);
    EXPECT_EQ(harness.adapter->deleted(), 0);
    ASSERT_TRUE(pool.drain().ok());
    EXPECT_EQ(pool.idleCount(), 0U);
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(harness.adapter->illegalResetAttempts(), 0);
}

TEST(UbLegacyJettyRetirementTest, BatchRollbackResumesFenceAtDrain) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16).ok());
    harness.adapter->enforceRetireStateMachine(true);
    UbSendJettyPool pool(harness.adapter, harness.context, harness.jfcs, {});
    harness.adapter->setCreateJettyHook([&] {
        harness.adapter->failNextCreates(1);
        harness.adapter->failNextQuiesces(1);
    });
    std::vector<JettyPtr> handles;
    std::vector<size_t> indices;
    EXPECT_FALSE(pool.acquire(2, handles, indices).ok());
    EXPECT_EQ(pool.idleCount(), 1U);
    ASSERT_TRUE(pool.drain().ok());
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(harness.adapter->illegalResetAttempts(), 0);
}

namespace {
class ExclusiveTargetFactory final : public UbLocalPortTargetFactory {
   public:
    explicit ExclusiveTargetFactory(PoolHarness& harness) : harness_(harness) {}
    Status createTarget(const UbLocalPortTargetDesc&, JettyPtr& out) override {
        return harness_.adapter->createJetty(
            harness_.context, harness_.jfcs[0]->handle(), {}, out);
    }
    Status destroyTarget(JettyPtr& target, bool& proven) override {
        proven = false;
        if (target.use_count() != 1) {
            return Status::TooManyRequests("target is still retained");
        }
        std::vector<Completion> drained;
        CHECK_STATUS(harness_.adapter->quiesceJetty(target, 1000, drained));
        CHECK_STATUS(harness_.adapter->resetJetty(target));
        CHECK_STATUS(harness_.adapter->deleteJetty(target));
        proven = true;
        return Status::OK();
    }

   private:
    PoolHarness& harness_;
};
}  // namespace

TEST(UbLocalTargetRetirementTest, LastReferencePassesExclusiveHandle) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16, nullptr, false, false).ok());
    harness.adapter->enforceRetireStateMachine(true);
    NodeTargetQuota::resetRegistryForTest();
    std::shared_ptr<NodeTargetQuota> quota;
    ASSERT_TRUE(NodeTargetQuota::acquire(1, quota).ok());
    auto factory = std::make_shared<ExclusiveTargetFactory>(harness);
    std::shared_ptr<UbLocalPortTargetRegistry> registry;
    ASSERT_TRUE(UbLocalPortTargetRegistry::create(quota, factory, registry,
                                                  harness.budget, "dev0")
                    .ok());
    UbLocalPortTargetRef ref;
    UbTargetAcquireDisposition disposition;
    const UbLocalPortTargetDesc desc{"port0", 1, "target0", {}};
    ASSERT_TRUE(
        registry
            ->acquire(desc, UbTargetReferenceRole::kEndpoint, ref, disposition)
            .ok());
    ASSERT_TRUE(ref.valid());
    auto external = ref.jetty();
    ASSERT_TRUE(registry->retirePortTarget("port0", 1).ok());
    ref = {};
    EXPECT_FALSE(registry->drainRetained().ok());
    EXPECT_EQ(quota->snapshot().total_occupied, 1U);
    external.reset();
    ASSERT_TRUE(registry->drainRetained().ok());
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(quota->snapshot().total_occupied, 0U);
    EXPECT_EQ(quota->snapshot().leaked_tickets, 0U);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0U);
}

TEST(UbLocalTargetRetirementTest,
     PartialCreationRetainsQuotaAndBudgetForRetry) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16, nullptr, false, false).ok());
    harness.adapter->enforceRetireStateMachine(true);
    NodeTargetQuota::resetRegistryForTest();
    std::shared_ptr<NodeTargetQuota> quota;
    ASSERT_TRUE(NodeTargetQuota::acquire(1, quota).ok());
    auto factory = std::make_shared<ExclusiveTargetFactory>(harness);
    std::shared_ptr<UbLocalPortTargetRegistry> registry;
    ASSERT_TRUE(UbLocalPortTargetRegistry::create(quota, factory, registry,
                                                  harness.budget, "dev0")
                    .ok());
    harness.adapter->failNextCreateWithHandle();
    harness.adapter->failNextQuiesces(1);
    UbLocalPortTargetRef ref;
    UbTargetAcquireDisposition disposition;
    EXPECT_FALSE(registry
                     ->acquire({"port0", 1, "target0", {}},
                               UbTargetReferenceRole::kEndpoint, ref,
                               disposition)
                     .ok());
    EXPECT_FALSE(ref.valid());
    EXPECT_EQ(quota->snapshot().total_occupied, 1U);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 1U);
    ASSERT_TRUE(registry->drainRetained().ok());
    EXPECT_EQ(harness.adapter->deleted(), 1);
    EXPECT_EQ(quota->snapshot().total_occupied, 0U);
    EXPECT_EQ(quota->snapshot().leaked_tickets, 0U);
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0U);
}

// S2-1 key consistency: JettyOptions carries "is this RM?" in two spellings and
// a caller may set only one of them (the pooled runtime sets transport_mode,
// the unpooled runtime sets trans_mode). The PoolKey must therefore be derived
// from the shared predicate, or the pool that pre-fills a bucket and the
// business path that leases from it can disagree about the RM bucket while
// createJetty builds one and the same native Jetty for both.
TEST(UbSendJettyPoolTest, PoolKeyIgnoresWhichTransportModeSpellingIsSet) {
    const auto key_of = [](const JettyOptions& options) {
        return makePoolKey(7, nativeTransportMode(isReliableMessage(options)),
                           options.priority);
    };
    JettyOptions enum_only;  // pooled runtime shape
    enum_only.transport_mode = JettyTransportMode::kRm;
    JettyOptions native_only;  // unpooled runtime shape
    native_only.trans_mode = kUrmaTransportModeRm;
    JettyOptions rc_default;

    EXPECT_EQ(key_of(enum_only), key_of(native_only));
    EXPECT_EQ(key_of(enum_only).trans_mode, kUrmaTransportModeRm);
    EXPECT_EQ(key_of(rc_default).trans_mode, kUrmaTransportModeRc);
    EXPECT_EQ(key_of(enum_only).context_incarnation, 7u);
}

TEST(UbSendJettyPoolTest, InvalidArgumentsRejected) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16).ok());
    LeaseWithCredit grant;
    // Invalid attempt key (zero generation).
    EXPECT_TRUE(
        harness.pool->tryLease(makePoolKey(), AttemptKey{1, 1, 0}, grant)
            .IsInvalidArgument());
    // Returning an empty lease.
    EXPECT_TRUE(
        harness.pool->returnOnce(SliceJettyLease{}, true).IsInvalidArgument());
    EXPECT_TRUE(harness.pool->retireFaulted(SliceJettyLease{}, "x")
                    .IsInvalidArgument());
}

TEST(UbSendJettyPoolTest, DistinctPoolKeysNeverShareMembers) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16).ok());
    const auto key_a = makePoolKey(1);
    auto key_b = makePoolKey(1);
    key_b.priority = 3;  // different LocalSendProfile
    ASSERT_TRUE(harness.pool->prefill(key_b, 1).ok());

    LeaseWithCredit lease_a;
    ASSERT_TRUE(
        harness.pool->tryLease(key_a, makeAttemptKey(1, 1, 1), lease_a).ok());
    LeaseWithCredit lease_b;
    ASSERT_TRUE(
        harness.pool->tryLease(key_b, makeAttemptKey(2, 1, 1), lease_b).ok());
    EXPECT_NE(lease_a.lease.lane().jetty_id, lease_b.lease.lane().jetty_id);
    EXPECT_EQ(harness.adapter->created(), 2);

    ASSERT_TRUE(harness.pool->returnOnce(std::move(lease_a.lease), true).ok());
    // key_b must not see key_a's returned member.
    LeaseWithCredit second_b;
    EXPECT_TRUE(harness.pool->tryLease(key_b, makeAttemptKey(2, 2, 1), second_b)
                    .IsTooManyRequests());
}

// M2: a pool constructed with no JFC must never start its background refill
// thread, because refillPass() -> createAndPublish() rotates JFCs with a
// modulo on jfcs_.size() and an empty vector is a division by zero on the
// worker thread. The pool must also reject demand-driven creation.
TEST(UbSendJettyPoolTest, EmptyJfcVectorNeverDividesByZero) {
    auto adapter = std::make_shared<PooledFakeAdapter>();
    auto budget = std::make_shared<NativeBudget>();
    ASSERT_TRUE(budget->configure("dev0", 0, 8, 0).ok());
    auto credits = std::make_shared<JfcCreditLedger>();
    SendJettyPoolOptions options;
    options.desired_serving = 1;
    options.max_creating = 1;
    // Background refill is on by default in the pooled profile: this is the
    // configuration that used to crash the worker.
    options.background_refill = true;
    options.background_delete = true;
    options.refill_interval_ms = 1;
    std::vector<std::shared_ptr<UbJfc>> no_jfcs;
    auto context = std::make_shared<PooledFakeContext>();
    auto pool = std::make_shared<SendJettyPool>(adapter, context, no_jfcs,
                                                budget, "dev0", credits, options);
    // Let the worker have a chance to run a few passes.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    LeaseWithCredit grant;
    EXPECT_TRUE(pool
                    ->tryLease(makePoolKey(), makeAttemptKey(1, 1, 1), grant)
                    .IsInvalidArgument());
    EXPECT_EQ(adapter->created(), 0);
    // Returning the lease-less state is a no-op; stop must still be clean.
    pool->beginStop();
    ASSERT_TRUE(pool->drainIdle().ok());
}

// M3: a full tombstone table is the same recovery-budget exhaustion as a full
// quarantine. Before the fix the cached flag was only reported in stats while
// tryLease() kept admitting, so the next unproven owner could never release
// its budget once eraseTombstone started failing.
TEST(UbSendJettyPoolTest, KeyReservationIsIndependentAndReleasedAfterStop) {
    auto table = std::make_shared<TombstoneTable>(1);
    JettyTombstone foreign;
    foreign.context_incarnation = 9;
    foreign.native_id = 42;
    foreign.generation = 1;
    ASSERT_TRUE(table->insert(foreign).ok());
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16, table).ok());
    EXPECT_EQ(table->capacity(), 3U);
    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(makePoolKey(), makeAttemptKey(1, 1, 1), grant)
            .ok());
    ASSERT_TRUE(harness.pool->returnOnce(std::move(grant.lease), true).ok());
    harness.credits->release(grant.jfc_index, grant.jfc_credit_token);
    ASSERT_TRUE(harness.pool->drainIdle().ok());
    EXPECT_EQ(table->capacity(), 1U);
    EXPECT_EQ(table->size(), 1U);
}

TEST(UbSendJettyPoolTest, CapacityReservationLivesUntilItsLastTombstone) {
    auto table = std::make_shared<TombstoneTable>(1);
    auto reservation = table->reserveCapacity(2);
    ASSERT_TRUE(reservation);
    JettyTombstone stone;
    stone.context_incarnation = 1;
    stone.native_id = 4;
    stone.generation = 1;
    stone.capacity_reservation = reservation;
    ASSERT_TRUE(table->insert(stone).ok());
    stone.capacity_reservation.reset();
    reservation.reset();
    EXPECT_EQ(table->capacity(), 3U);
    ASSERT_TRUE(table->erase(ResourceIdentity{1, EntityKind::kJetty, 4, 1}));
    EXPECT_EQ(table->capacity(), 1U);
}

// ---------------------------------------------------------------------------
// AttemptGate (T-11 / C07 / D04)
// ---------------------------------------------------------------------------

TEST(UbAttemptGateTest, NormalSuccessReturnsToPool) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 4096);
    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    gate.onRealCompletion(token, /*success=*/true, /*length=*/4096);

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, /*pool_open=*/true, settlement));
    EXPECT_EQ(settlement.outcome, ExecutionOutcome::kSucceeded);
    EXPECT_EQ(settlement.safety, ResourceSafety::kSafe);
    EXPECT_TRUE(settlement.return_to_pool);
    EXPECT_FALSE(settlement.retire);

    // Single settlement: a second finalize never re-settles.
    EXPECT_FALSE(gate.tryFinalize(token, true, settlement));
    // Late events are counted but never re-settle.
    gate.onRealCompletion(token, true, 4096);
    EXPECT_EQ(gate.lateEventsAfterFinalize(token), 1u);
    gate.discard(token);
    EXPECT_EQ(gate.openAttempts(), 0u);
}

TEST(UbAttemptGateTest, EarlyCompletionWaitsForPostReturn) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    // The completion arrives before the post call returns.
    gate.onRealCompletion(token, true, 64);

    AttemptGate::Settlement settlement;
    EXPECT_FALSE(gate.tryFinalize(token, true, settlement));
    EXPECT_TRUE(settlement.wait);

    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    EXPECT_TRUE(settlement.return_to_pool);
}

TEST(UbAttemptGateTest, PostNotReturnedWaits) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    AttemptGate::Settlement settlement;
    EXPECT_FALSE(gate.tryFinalize(token, true, settlement));
    EXPECT_TRUE(settlement.wait);
}

TEST(UbAttemptGateTest, DuplicateCompletionIsContradiction) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    gate.onRealCompletion(token, true, 64);
    gate.onRealCompletion(token, true, 64);  // duplicate real CQE

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    EXPECT_EQ(settlement.outcome, ExecutionOutcome::kUnknown);
    EXPECT_EQ(settlement.safety, ResourceSafety::kUnsafe);
    EXPECT_TRUE(settlement.retire);
}

TEST(UbAttemptGateTest, InvalidLengthIsContradiction) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    gate.onRealCompletion(token, true, /*length=*/32);

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    EXPECT_EQ(settlement.outcome, ExecutionOutcome::kUnknown);
    EXPECT_TRUE(settlement.retire);
}

TEST(UbAttemptGateTest, FailedCompletionRetires) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    gate.onRealCompletion(token, /*success=*/false, 0);

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    EXPECT_EQ(settlement.outcome, ExecutionOutcome::kFailed);
    EXPECT_TRUE(settlement.retire);
}

TEST(UbAttemptGateTest, DefinitiveZeroAcceptRollsBack) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    gate.onPostReturn(token, Status::TooManyRequests("provider queue full"),
                      PostAcceptance::kNotAccepted);

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    EXPECT_EQ(settlement.outcome, ExecutionOutcome::kNotExecuted);
    EXPECT_EQ(settlement.safety, ResourceSafety::kSafe);
    EXPECT_TRUE(settlement.rollback_return);
    EXPECT_FALSE(settlement.retire);
}

TEST(UbAttemptGateTest, NotAcceptedWithCqeKeepsResponsibility) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    gate.onPostReturn(token, Status::InternalError("provider ambiguous"),
                      PostAcceptance::kNotAccepted);
    gate.onRealCompletion(token, true, 64);  // contradiction

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    EXPECT_EQ(settlement.outcome, ExecutionOutcome::kUnknown);
    EXPECT_EQ(settlement.safety, ResourceSafety::kUnsafe);
    EXPECT_TRUE(settlement.retire);
}

TEST(UbAttemptGateTest, UnknownAcceptanceHoldsResponsibility) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    gate.onPostReturn(token, Status::InternalError("timeout"),
                      PostAcceptance::kUnknown);

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    EXPECT_EQ(settlement.outcome, ExecutionOutcome::kUnknown);
    EXPECT_EQ(settlement.safety, ResourceSafety::kUnproven);
    EXPECT_TRUE(settlement.retire);
}

TEST(UbAttemptGateTest, HandlerReferencesBlockSettlement) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    gate.onRealCompletion(token, true, 64);
    gate.onHandlerEnter(token);

    AttemptGate::Settlement settlement;
    EXPECT_FALSE(gate.tryFinalize(token, true, settlement));
    EXPECT_TRUE(settlement.wait);

    gate.onHandlerExit(token);
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    EXPECT_TRUE(settlement.return_to_pool);
}

TEST(UbAttemptGateTest, ClosedPoolRetiresSuccessfulAttempt) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    gate.onRealCompletion(token, true, 64);

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, /*pool_open=*/false, settlement));
    EXPECT_EQ(settlement.outcome, ExecutionOutcome::kSucceeded);
    EXPECT_FALSE(settlement.return_to_pool);
    EXPECT_TRUE(settlement.retire);
}

TEST(UbAttemptGateTest, FaultRetiresRegardlessOfCompletions) {
    AttemptGate gate;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), PoolLaneKey{7, 1}, 64);
    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    gate.reportFault(token, "jetty async event");

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    EXPECT_TRUE(settlement.retire);
    EXPECT_EQ(settlement.safety, ResourceSafety::kUnsafe);
    EXPECT_EQ(settlement.outcome, ExecutionOutcome::kUnknown);
}

TEST(UbAttemptGateTest, UnknownTokenWaits) {
    AttemptGate gate;
    AttemptGate::Settlement settlement;
    EXPECT_FALSE(gate.tryFinalize(999, true, settlement));
    EXPECT_TRUE(settlement.wait);
    gate.discard(999);  // harmless
}

// ---------------------------------------------------------------------------
// End-to-end: lease -> post -> gate -> return (normal + degraded paths)
// ---------------------------------------------------------------------------

TEST(UbPooledDataPathTest, NormalAttemptReusesMember) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 0, 1, 16).ok());
    const auto key = makePoolKey();
    AttemptGate gate;

    // Attempt 1: lease, post accepted, one SUCCESS completion, return.
    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), grant).ok());
    const uint32_t jetty_id = grant.lease.lane().jetty_id;
    const auto token = gate.registerAttempt(
        makeAttemptKey(1, 1, 1), grant.lease.lane(), /*expected_length=*/128);
    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    gate.onRealCompletion(token, true, 128);

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, !harness.pool->stopping(), settlement));
    ASSERT_TRUE(settlement.return_to_pool);
    ASSERT_TRUE(harness.pool->returnOnce(std::move(grant.lease), true).ok());
    gate.discard(token);

    // Attempt 2 reuses the same member.
    LeaseWithCredit second;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 2, 1), second).ok());
    EXPECT_EQ(second.lease.lane().jetty_id, jetty_id);
    EXPECT_EQ(harness.adapter->created(), 1);
}

TEST(UbPooledDataPathTest, DegradedAttemptRetiresAndRebuilds) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 8, 1, 1, 16).ok());
    const auto key = makePoolKey();
    AttemptGate gate;

    LeaseWithCredit grant;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 1, 1), grant).ok());
    const uint32_t first_id = grant.lease.lane().jetty_id;
    const auto token =
        gate.registerAttempt(makeAttemptKey(1, 1, 1), grant.lease.lane(), 128);
    gate.onPostReturn(token, Status::OK(), PostAcceptance::kAccepted);
    gate.onRealCompletion(token, /*success=*/false, 0);

    AttemptGate::Settlement settlement;
    ASSERT_TRUE(gate.tryFinalize(token, true, settlement));
    ASSERT_TRUE(settlement.retire);
    ASSERT_TRUE(
        harness.pool->retireFaulted(std::move(grant.lease), "failed cqe").ok());
    gate.discard(token);

    // In the installed runtime the shared refill coordinator owns rebuilds;
    // this direct pool fixture asks for its replacement explicitly.
    ASSERT_TRUE(harness.pool->prefill(key, 1).ok());

    // The replacement attempt gets a fresh member; budget reserve allowed
    // the rebuild while the retired object was still accounted.
    LeaseWithCredit replacement;
    ASSERT_TRUE(
        harness.pool->tryLease(key, makeAttemptKey(1, 2, 1), replacement).ok());
    EXPECT_NE(replacement.lease.lane().jetty_id, first_id);
    EXPECT_EQ(harness.adapter->created(), 2);
}

// ---------------------------------------------------------------------------
// High-concurrency reuse + leak defence
// ---------------------------------------------------------------------------

TEST(UbSendJettyPoolConcurrencyTest, HammerLeaseReturnKeepsInvariants) {
    PoolHarness harness;
    constexpr size_t kDesired = 4;
    ASSERT_TRUE(harness
                    .init(kDesired, /*max_creating=*/4, /*budget=*/4,
                          /*reserve=*/0, /*jfcs=*/2,
                          /*jfc_capacity=*/1024)
                    .ok());
    const auto key = makePoolKey();

    constexpr int kThreads = 8;
    constexpr int kRounds = 500;
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> acquired{0};
    std::atomic<uint64_t> deferred{0};

    // Track exclusive ownership: no lane may be leased twice concurrently.
    std::mutex lane_mutex;
    std::unordered_set<uint32_t> live_lanes;
    std::atomic<bool> ownership_violation{false};

    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int thread = 0; thread < kThreads; ++thread) {
        threads.emplace_back([&, thread] {
            for (int round = 0; round < kRounds && !stop.load(); ++round) {
                LeaseWithCredit grant;
                const auto attempt =
                    makeAttemptKey(static_cast<uint64_t>(thread + 1),
                                   static_cast<uint64_t>(round + 1), 1);
                const Status status =
                    harness.pool->tryLease(key, attempt, grant);
                if (status.IsTooManyRequests()) {
                    ++deferred;
                    continue;
                }
                if (!status.ok()) {
                    ownership_violation.store(true);
                    stop.store(true);
                    return;
                }
                ++acquired;
                {
                    std::lock_guard<std::mutex> lock(lane_mutex);
                    if (!live_lanes.insert(grant.lease.lane().jetty_id)
                             .second) {
                        ownership_violation.store(true);
                        stop.store(true);
                        return;
                    }
                }
                // Release the JFC credit like a completion dispatch would.
                harness.credits->release(grant.jfc_index,
                                         grant.jfc_credit_token);
                {
                    std::lock_guard<std::mutex> lock(lane_mutex);
                    live_lanes.erase(grant.lease.lane().jetty_id);
                }
                if (!harness.pool->returnOnce(std::move(grant.lease), true)
                         .ok()) {
                    ownership_violation.store(true);
                    stop.store(true);
                    return;
                }
            }
        });
    }
    for (auto& worker : threads) worker.join();

    EXPECT_FALSE(ownership_violation.load());
    EXPECT_GT(acquired.load(), 0u);

    const auto stats = harness.pool->stats();
    EXPECT_EQ(stats.leaked_leases, 0u);
    EXPECT_EQ(stats.double_returns, 0u);
    EXPECT_EQ(stats.in_use_members, 0u);
    EXPECT_EQ(stats.quarantined_members, 0u);
    // Static Serving bound held throughout: no more than `desired` members
    // were ever created.
    EXPECT_LE(stats.created_members, kDesired);
    EXPECT_EQ(stats.created_members,
              static_cast<uint64_t>(harness.adapter->created()));
    EXPECT_EQ(stats.total_leases, acquired.load());
    EXPECT_EQ(stats.total_returns, acquired.load());

    // Every member is reusable after the storm.
    std::vector<LeaseWithCredit> final_leases;
    for (uint64_t generation = 1; generation <= kDesired; ++generation) {
        LeaseWithCredit grant;
        ASSERT_TRUE(
            harness.pool
                ->tryLease(key, makeAttemptKey(999, generation, 1), grant)
                .ok());
        final_leases.push_back(std::move(grant));
    }
    for (auto& grant : final_leases) {
        ASSERT_TRUE(
            harness.pool->returnOnce(std::move(grant.lease), true).ok());
    }
    ASSERT_TRUE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.adapter->deleted(), harness.adapter->created());
    const auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);
}

TEST(UbSendJettyPoolConcurrencyTest, HammerWithStopDrainsSafely) {
    PoolHarness harness;
    constexpr size_t kDesired = 3;
    ASSERT_TRUE(harness.init(kDesired, 3, 8, 0, 1, 1024).ok());
    const auto key = makePoolKey();

    constexpr int kThreads = 6;
    constexpr int kRounds = 300;
    std::atomic<bool> stop_requested{false};
    std::atomic<uint64_t> stop_rejected{0};

    std::vector<std::thread> threads;
    threads.reserve(kThreads + 1);
    for (int thread = 0; thread < kThreads; ++thread) {
        threads.emplace_back([&, thread] {
            for (int round = 0; round < kRounds; ++round) {
                // Trigger the stop from the top of the iteration: doing it
                // after a successful lease made the signal racy, because a
                // deferred (TooManyRequests) round skipped the trigger and the
                // stopper thread then waited forever.
                if (round == kRounds / 2 && thread == 0) {
                    stop_requested.store(true);
                }
                LeaseWithCredit grant;
                const auto attempt =
                    makeAttemptKey(static_cast<uint64_t>(thread + 1),
                                   static_cast<uint64_t>(round + 1), 1);
                const Status status =
                    harness.pool->tryLease(key, attempt, grant);
                if (status.IsTooManyRequests()) {
                    if (harness.pool->stopping()) ++stop_rejected;
                    continue;
                }
                ASSERT_TRUE(status.ok());
                harness.credits->release(grant.jfc_index,
                                         grant.jfc_credit_token);
                // After stop begins, returns retire instead of reuse.
                ASSERT_TRUE(
                    harness.pool->returnOnce(std::move(grant.lease), true)
                        .ok());
            }
        });
    }
    threads.emplace_back([&] {
        while (!stop_requested.load()) {
            std::this_thread::yield();
        }
        harness.pool->beginStop();
    });
    for (auto& worker : threads) worker.join();

    EXPECT_TRUE(harness.pool->stopping());
    const auto stats = harness.pool->stats();
    EXPECT_EQ(stats.leaked_leases, 0u);
    EXPECT_EQ(stats.in_use_members, 0u);
    // Members returned after stop were retired; members already idle wait
    // for the shutdown drain.
    EXPECT_EQ(stats.total_returns, stats.total_leases);

    ASSERT_TRUE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.pool->stats().idle_members, 0u);
    // Every created member was retired or drained, and deleted exactly once.
    EXPECT_EQ(harness.adapter->deleted(), harness.adapter->created());
    const auto snapshot = harness.budget->snapshot("dev0");
    EXPECT_EQ(snapshot.total_jetties, 0u);
}

// S1-R3: the shutdown barrier may be reached while other threads are still
// settling leases. drainIdle() runs concurrently with returnOnce()/
// retireFaulted(); the barrier is allowed to report an unproven owner (it can
// legitimately observe a lease or a delete that has not settled yet), but it
// must never double-settle a lease, lose a handle, or leak budget. Once the
// settlements finish, the pool must still converge to a clean teardown.
TEST(UbSendJettyPoolConcurrencyTest, DrainIdleRacingSettlementIsSafe) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(4, 2, 8, 0, 2, 1024).ok());
    const auto key = makePoolKey();

    std::vector<LeaseWithCredit> grants;
    grants.reserve(4);
    for (uint64_t generation = 1; generation <= 4; ++generation) {
        LeaseWithCredit grant;
        ASSERT_TRUE(harness.pool
                        ->tryLease(key,
                                   makeAttemptKey(1, generation, generation),
                                   grant)
                        .ok());
        grants.push_back(std::move(grant));
    }

    std::atomic<bool> keep_draining{true};
    std::thread drainer([&] {
        while (keep_draining.load(std::memory_order_acquire)) {
            // The verdict is deliberately ignored: this test is about the
            // interleaving, not about what a single barrier observed.
            (void)harness.pool->drainIdle();
            std::this_thread::yield();
        }
    });

    // Half the leases return normally, half retire as faulted; every credit is
    // released exactly once. EXPECT (not ASSERT) so a failure cannot unwind
    // past the join and terminate on a joinable thread.
    for (size_t index = 0; index < grants.size(); ++index) {
        if (index % 2 == 0) {
            EXPECT_TRUE(
                harness.pool->returnOnce(std::move(grants[index].lease), true)
                    .ok());
        } else {
            EXPECT_TRUE(harness.pool
                            ->retireFaulted(std::move(grants[index].lease),
                                            "concurrent fault")
                            .ok());
        }
        harness.credits->release(grants[index].jfc_index,
                                 grants[index].jfc_credit_token);
    }
    keep_draining.store(false, std::memory_order_release);
    drainer.join();

    const auto stats = harness.pool->stats();
    EXPECT_EQ(stats.leaked_leases, 0u);
    EXPECT_EQ(stats.double_returns, 0u);
    EXPECT_EQ(stats.in_use_members, 0u);
    EXPECT_EQ(stats.draining_members, 0u);
    EXPECT_EQ(stats.quarantined_members, 0u);
    EXPECT_EQ(stats.total_returns, stats.total_leases);
    // A member returned after the drainer's last pass is still idle and owned,
    // which is not "unproven" - the final barrier below destroys it. Only then
    // is the teardown clean (plan §3 acceptance).
    EXPECT_EQ(harness.pool->unprovenCount(), 0u);
    ASSERT_TRUE(harness.pool->drainIdle().ok());
    EXPECT_EQ(harness.pool->stats().idle_members, 0u);
    EXPECT_EQ(harness.adapter->deleted(), harness.adapter->created());
    EXPECT_EQ(harness.budget->snapshot("dev0").total_jetties, 0u);
}

// ---------------------------------------------------------------------------
// UbParams pooled keys (C01)
// ---------------------------------------------------------------------------

namespace {

Status parseUbParams(const std::string& json_text, UbParams& params) {
    Config config;
    const Status loaded = config.load(json_text);
    if (!loaded.ok()) return loaded;
    return UbParams::FromConfig(config, params);
}

// F9.2: requestWake() used to notify a predicate that only watched stop_, so
// the worker slept until the original deadline. A wake edge must run one pass
// before the interval elapses.
TEST(UbJettyRefillWorkerTest, RequestWakeRunsAPassBeforeTheInterval) {
    std::atomic<int> passes{0};
    JettyRefillWorker worker([&] { passes.fetch_add(1); },
                             /*interval_ms=*/2000);
    ASSERT_TRUE(worker.start());
    EXPECT_TRUE(worker.running());
    EXPECT_EQ(passes.load(), 0);

    worker.requestWake();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    while (passes.load() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_GE(passes.load(), 1);

    worker.stop();
    EXPECT_FALSE(worker.running());
}

// F9.2: one requestWake() is one pass, not a permanent spin.
TEST(UbJettyRefillWorkerTest, WakeEdgeIsConsumedOnce) {
    std::atomic<int> passes{0};
    JettyRefillWorker worker([&] { passes.fetch_add(1); },
                             /*interval_ms=*/60000);
    ASSERT_TRUE(worker.start());
    worker.requestWake();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    while (passes.load() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_GE(passes.load(), 1);
    const int after_first = passes.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(passes.load(), after_first);
    worker.stop();
}

// M1: running() reads thread_ and stop_, and stop() used to read/join
// thread_ outside the mutex. All three accesses are now serialized on the
// worker mutex. The test cannot observe a data race without TSAN, but it
// exercises the interleaving (running()/enqueue() from several threads while
// stop() runs) so a regression shows up as a crash or a wedged join under
// the sanitizer build.
TEST(UbJettyRefillWorkerTest, RunningAndStopAreSafeToInterleave) {
    std::atomic<int> passes{0};
    JettyRefillWorker worker([&] { passes.fetch_add(1); },
                             /*interval_ms=*/1);
    ASSERT_TRUE(worker.start());
    std::atomic<bool> go{true};
    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) {
        threads.emplace_back([&] {
            while (go.load(std::memory_order_acquire)) {
                (void)worker.running();
                worker.requestWake();
                std::this_thread::yield();
            }
        });
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    worker.stop();
    go.store(false, std::memory_order_release);
    for (auto& thread : threads) thread.join();
    EXPECT_FALSE(worker.running());
    // stop() is idempotent.
    worker.stop();
    EXPECT_FALSE(worker.running());
}

// M1 (retire worker): same serialization contract. running() is polled by the
// pool under its own mutex while stop() joins the thread.
TEST(UbJettyRetireWorkerTest, RunningAndStopAreSafeToInterleave) {
    std::atomic<int> destroyed{0};
    JettyRetireWorker worker([&](std::vector<std::shared_ptr<PoolMember>>) {
        destroyed.fetch_add(1);
    });
    ASSERT_TRUE(worker.start());
    std::atomic<bool> go{true};
    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) {
        threads.emplace_back([&] {
            while (go.load(std::memory_order_acquire)) {
                (void)worker.running();
                worker.enqueue(std::vector<std::shared_ptr<PoolMember>>{});
                std::this_thread::yield();
            }
        });
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    worker.stop();
    go.store(false, std::memory_order_release);
    for (auto& thread : threads) thread.join();
    EXPECT_FALSE(worker.running());
    EXPECT_EQ(worker.pending(), 0U);
    worker.stop();
}

}  // namespace

TEST(UbParamsPooledTest, DefaultsAreLegacySafe) {
    UbParams params;
    ASSERT_TRUE(parseUbParams("{}", params).ok());
    EXPECT_EQ(params.jetty_pool.business_desired_serving, 6u);
    EXPECT_EQ(params.task_max_inflight_attempts, 4u);
    EXPECT_EQ(params.send_pool.max_creating_per_key, 2u);
    EXPECT_EQ(params.send_pool.jfc_credit_reserve, 16u);
    EXPECT_EQ(params.native_budget.max_jetty_per_device, 0u);
    EXPECT_EQ(params.native_budget.replacement_reserve, 2u);
}

TEST(UbParamsPooledTest, RejectsConflictingRenamedAndLegacyKeys) {
    UbParams params;
    // New and deprecated names both present with different values: fail
    // closed instead of silently preferring one.
    const Status conflict = parseUbParams(R"({
        "transports": {
            "ub": {
                "jetty_pool": {"business_desired_serving": 8},
                "send_pool": {"desired_per_context": 6}
            }
        }
    })",
                                          params);
    EXPECT_TRUE(conflict.IsInvalidArgument());

    // The deprecated name alone is still accepted (migration window).
    ASSERT_TRUE(parseUbParams(R"({
        "transports": {
            "ub": {
                "send_pool": {"desired_per_context": 9}
            }
        }
    })",
                              params)
                    .ok());
    EXPECT_EQ(params.jetty_pool.business_desired_serving, 9u);

    // business_min_size is the compatibility mapping of the legacy
    // jetty_per_endpoint; a conflicting pair is an operator error.
    EXPECT_TRUE(parseUbParams(R"({
        "transports": {
            "ub": {
                "jetty_per_endpoint": 6,
                "jetty_pool": {"business_min_size": 3}
            }
        }
    })",
                              params)
                    .IsInvalidArgument());
    // Both present and equal is accepted.
    ASSERT_TRUE(parseUbParams(R"({
        "transports": {
            "ub": {
                "jetty_per_endpoint": 6,
                "jetty_pool": {
                    "business_desired_serving": 6,
                    "business_min_size": 6,
                    "business_max_size": 6,
                    "business_initial_size": 6
                }
            }
        }
    })",
                              params)
                    .ok());
    EXPECT_EQ(params.jetty_pool.business_min_size, 6u);
}

TEST(UbParamsPooledTest, ParsesDeclaredProbeTopologyAndRejectsBadEdges) {
    UbParams params;
    ASSERT_TRUE(parseUbParams(R"({
        "transports": {
            "ub": {
                "trans_mode": "rm",
                "probe": {
                    "enabled": true,
                    "provider": "standalone",
                    "local_ports": [
                        {"id": "P0", "bind": "ub:udma0:eid0"},
                        {"id": "P1", "bind": "ub:udma1:eid0"}
                    ],
                    "peers": {
                        "node-b": {
                            "ports": [
                                {"id": "R0", "eid": "0000:0000:0000:0000:0000:0000:0000:0021"},
                                {"id": "R1", "eid": "0000:0000:0000:0000:0000:0000:0000:0022"}
                            ]
                        }
                    },
                    "adjacency": {
                        "node-b": {"P0": ["R0", "R1"], "P1": ["R0"]}
                    }
                }
            }
        }
    })",
                              params)
                    .ok());
    ASSERT_EQ(params.probe.local_ports.size(), 2u);
    EXPECT_EQ(params.probe.local_ports[0].id, "P0");
    EXPECT_EQ(params.probe.local_ports[0].bind, "ub:udma0:eid0");
    ASSERT_EQ(params.probe.peers.count("node-b"), 1u);
    ASSERT_EQ(params.probe.peers.at("node-b").ports.size(), 2u);
    ASSERT_EQ(params.probe.adjacency.at("node-b").at("P0").size(), 2u);
    EXPECT_TRUE(params.probe.dynamic_edges);
    EXPECT_TRUE(params.probe.enforcesAdjacency());

    // Bare-string local port: id == bind.
    ASSERT_TRUE(parseUbParams(R"({
        "transports": {"ub": {
            "trans_mode": "rm",
            "probe": {
                "enabled": true, "provider": "standalone",
                "local_ports": ["P0"],
                "peers": {"node-b": {"ports": [
                    {"id": "R0", "eid": "0000:0000:0000:0000:0000:0000:0000:0021"}
                ]}},
                "adjacency": {"node-b": {"P0": ["R0"]}}
            }
        }}
    })",
                              params)
                    .ok());
    EXPECT_EQ(params.probe.local_ports[0].bind, "P0");

    // The removed shape ({local: [peer...]}) is rejected, not reinterpreted.
    EXPECT_TRUE(parseUbParams(R"({
        "transports": {"ub": {
            "trans_mode": "rm",
            "probe": {
                "enabled": true, "provider": "standalone",
                "local_ports": ["P0"],
                "peers": {"peer-a": {"ports": [
                    {"id": "R0", "eid": "0000:0000:0000:0000:0000:0000:0000:0021"}
                ]}},
                "adjacency": {"P0": ["peer-a"]}
            }
        }}
    })",
                              params)
                    .IsInvalidArgument());

    // target_map was removed in favour of peers[].ports[].eid.
    EXPECT_TRUE(parseUbParams(R"({
        "transports": {"ub": {"probe": {"target_map": {"P0": ["t0"]}}}}
    })",
                              params)
                    .IsInvalidArgument());

    // An edge to an undeclared local port is fail-closed.
    EXPECT_TRUE(parseUbParams(R"({
        "transports": {"ub": {
            "trans_mode": "rm",
            "probe": {
                "enabled": true, "provider": "standalone",
                "local_ports": ["P0"],
                "peers": {"peer-a": {"ports": [
                    {"id": "R0", "eid": "0000:0000:0000:0000:0000:0000:0000:0021"}
                ]}},
                "adjacency": {"peer-a": {"P9": ["R0"]}}
            }
        }}
    })",
                              params)
                    .IsInvalidArgument());

    // Duplicate remote id in one local list is rejected.
    EXPECT_TRUE(parseUbParams(R"({
        "transports": {"ub": {
            "trans_mode": "rm",
            "probe": {
                "enabled": true, "provider": "standalone",
                "local_ports": ["P0"],
                "peers": {"peer-a": {"ports": [
                    {"id": "R0", "eid": "0000:0000:0000:0000:0000:0000:0000:0021"}
                ]}},
                "adjacency": {"peer-a": {"P0": ["R0", "R0"]}}
            }
        }}
    })",
                              params)
                    .IsInvalidArgument());

    // A declaration without probe enabled, or with the injected pool
    // provider, cannot form a mapping and is rejected.
    EXPECT_TRUE(parseUbParams(R"({
        "transports": {"ub": {
            "trans_mode": "rm",
            "probe": {
                "local_ports": ["P0"],
                "peers": {"peer-a": {"ports": [
                    {"id": "R0", "eid": "0000:0000:0000:0000:0000:0000:0000:0021"}
                ]}},
                "adjacency": {"peer-a": {"P0": ["R0"]}}
            }
        }}
    })",
                              params)
                    .IsInvalidArgument());
    EXPECT_TRUE(parseUbParams(R"({
        "transports": {"ub": {
            "trans_mode": "rm",
            "probe": {
                "enabled": true, "provider": "pool",
                "local_ports": ["P0"],
                "peers": {"peer-a": {"ports": [
                    {"id": "R0", "eid": "0000:0000:0000:0000:0000:0000:0000:0021"}
                ]}},
                "adjacency": {"peer-a": {"P0": ["R0"]}}
            }
        }}
    })",
                              params)
                    .IsInvalidArgument());
}

TEST(UbParamsPooledTest, ParsesObservabilitySwitches) {
    UbParams params;
    ASSERT_TRUE(parseUbParams(R"({
        "transports": {"ub": {"observability": {
            "verbose_events": true,
            "sample_every": 256,
            "topology_dump_limit": 128
        }}}
    })",
                              params)
                    .ok());
    EXPECT_TRUE(params.observability.verbose_events);
    EXPECT_EQ(params.observability.sample_every, 256U);
    EXPECT_EQ(params.observability.topology_dump_limit, 128U);
    EXPECT_EQ(params.observability.leaseSampleEvery(), 256U);
    EXPECT_EQ(params.observability.probeSampleEvery(), 256U);

    ASSERT_TRUE(parseUbParams("{}", params).ok());
    EXPECT_FALSE(params.observability.verbose_events);
    EXPECT_EQ(params.observability.leaseSampleEvery(), 1024U);
    EXPECT_EQ(params.observability.probeSampleEvery(), 100U);

    EXPECT_TRUE(parseUbParams(R"({
        "transports": {"ub": {"observability": {"sample_every": -1}}}
    })",
                              params)
                    .IsInvalidArgument());
}

TEST(UbParamsPooledTest, ParsesExplicitPoolKeys) {
    const std::string config_json = R"({
        "transports": {
            "ub": {
                "jetty_pool": {
                    "business_desired_serving": 8,
                    "business_initial_size": 8,
                    "business_min_size": 8,
                    "business_max_size": 8
                },
                "task_max_inflight_attempts": 2,
                "send_pool": {
                    "max_creating_per_key": 1,
                    "jfc_credit_reserve": 4
                },
                "native_budget": {
                    "max_jetty_per_device": 12,
                    "replacement_reserve": 3
                }
            }
        }
    })";
    UbParams params;
    ASSERT_TRUE(parseUbParams(config_json, params).ok());
    EXPECT_EQ(params.jetty_pool.business_desired_serving, 8u);
    EXPECT_EQ(params.task_max_inflight_attempts, 2u);
    EXPECT_EQ(params.send_pool.max_creating_per_key, 1u);
    EXPECT_EQ(params.send_pool.jfc_credit_reserve, 4u);
    EXPECT_EQ(params.native_budget.max_jetty_per_device, 12u);
    EXPECT_EQ(params.native_budget.replacement_reserve, 3u);
}

TEST(UbParamsPooledTest, RejectsInvalidPoolKeys) {
    UbParams params;
    // Negative values are rejected (signed parse guard).
    ASSERT_FALSE(parseUbParams(R"({
                         "transports": {
                             "ub": {
                                 "jetty_pool": {
                                     "business_desired_serving": -1
                                 }
                             }
                         }
                     })",
                               params)
                     .ok());
    // Zero is rejected for the explicit positive knobs.
    ASSERT_FALSE(parseUbParams(R"({
                         "transports": {
                             "ub": {
                                 "task_max_inflight_attempts": 0
                             }
                         }
                     })",
                               params)
                     .ok());
    // Non-integer values are rejected.
    ASSERT_FALSE(parseUbParams(R"({
                         "transports": {
                             "ub": {
                                 "native_budget": {
                                     "replacement_reserve": "two"
                                 }
                             }
                         }
                     })",
                               params)
                     .ok());
}

TEST(UbParamsPooledTest, PooledProfileOpensForWellFormedConfig) {
    // The pooled RM promotion gate accepts a structurally complete
    // configuration (INV16 opened): provider/capability, native budget and
    // JFC credit gates still run during install before any pooled Jetty is
    // created.
    UbParams params;
    ASSERT_TRUE(parseUbParams(R"({
                        "transports": {
                            "ub": {
                                "trans_mode": "rm",
                                "physical_only": true,
                                "device_identities": [{
                                    "native_device_name": "urma0",
                                    "native_device_path": "/sys/class/urma/urma0",
                                    "eid": "fe80::0001",
                                    "eid_index": 0,
                                    "transport_modes": 3,
                                    "kind": "physical"
                                }],
                                "jetty_pool": {"enable": true},
                                "probe": {"enabled": true}
                            }
                        }
                    })",
                              params)
                    .ok());
    UbRuntimeMode mode;
    const Status status = resolveUbRuntimeMode(params, mode);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(mode, UbRuntimeMode::kRmPooled);
}

// ---------------------------------------------------------------------------
// UbContext pooled attach point (integration seam)
// ---------------------------------------------------------------------------

TEST(UbQuiesceCompletionTest, SuccessfulFenceDefersSharedJfcCompletionsOnce) {
    auto adapter = std::make_shared<PooledFakeAdapter>();
    auto jfc = std::make_shared<PooledFakeJfc>();
    auto jetty = std::make_shared<PooledFakeJetty>(1, jfc);
    adapter->setQuiesceResult(
        {{CompletionCategory::SUCCESS, 0, 101, 64, 2},
         {CompletionCategory::ENDPOINT_ERROR, 1, 102, 0, 1}}, false);
    ASSERT_TRUE(adapter->quiesceJettyAndDefer(jetty, 1).ok());
    auto unrelated_jfc = std::make_shared<PooledFakeJfc>();
    std::vector<Completion> completed;
    ASSERT_TRUE(adapter->pollWithDeferred(unrelated_jfc, 64, completed).ok());
    EXPECT_TRUE(completed.empty());
    ASSERT_TRUE(adapter->pollWithDeferred(jfc, 1, completed).ok());
    ASSERT_EQ(completed.size(), 1U);
    EXPECT_EQ(completed[0].token, 101U);
    EXPECT_EQ(completed[0].local_jetty_id, 2U);
    ASSERT_TRUE(adapter->pollWithDeferred(jfc, 64, completed).ok());
    ASSERT_EQ(completed.size(), 1U);
    EXPECT_EQ(completed[0].token, 102U);
    ASSERT_TRUE(adapter->pollWithDeferred(jfc, 64, completed).ok());
    EXPECT_TRUE(completed.empty());
}

TEST(UbQuiesceCompletionTest, FailedFenceStillDeliversPartialCompletions) {
    auto adapter = std::make_shared<PooledFakeAdapter>();
    auto jfc = std::make_shared<PooledFakeJfc>();
    auto jetty = std::make_shared<PooledFakeJetty>(1, jfc);
    adapter->setQuiesceResult(
        {{CompletionCategory::SUCCESS, 0, 201, 64, 2}}, true);
    ASSERT_FALSE(adapter->quiesceJettyAndDefer(jetty, 1).ok());
    EXPECT_FALSE(jetty->flushFenced());
    std::vector<Completion> completed;
    ASSERT_TRUE(adapter->pollWithDeferred(jfc, 64, completed).ok());
    ASSERT_EQ(completed.size(), 1U);
    EXPECT_EQ(completed[0].token, 201U);
}

TEST(UbQuiesceCompletionTest, IdlePoolCleanupDeliversAnotherJettysCompletion) {
    PoolHarness harness;
    ASSERT_TRUE(harness.init(1, 1, 4, 0, 1, 16).ok());
    LeaseWithCredit grant;
    ASSERT_TRUE(harness.pool->tryLease(makePoolKey(), makeAttemptKey(1, 1, 1),
                                      grant).ok());
    ASSERT_TRUE(harness.pool->returnOnce(std::move(grant.lease), true).ok());
    harness.credits->release(grant.jfc_index, grant.jfc_credit_token);
    harness.adapter->setQuiesceResult(
        {{CompletionCategory::SUCCESS, 0, 301, 64, 999}}, false);
    ASSERT_TRUE(harness.pool->drainIdle().ok());
    std::vector<Completion> completed;
    ASSERT_TRUE(harness.jfcs[0]->poll(64, completed).ok());
    ASSERT_EQ(completed.size(), 1U);
    EXPECT_EQ(completed[0].token, 301U);
    EXPECT_EQ(completed[0].local_jetty_id, 999U);
    ASSERT_TRUE(harness.jfcs[0]->poll(64, completed).ok());
    EXPECT_TRUE(completed.empty());
}

TEST(UbContextPooledAttachTest, AttachIsDormantForLegacyPaths) {
    auto adapter = std::make_shared<PooledFakeAdapter>();
    DeviceInfo device{};
    device.native_device_name = "fake0";
    device.active = true;
    auto context =
        std::make_shared<UbContext>(Topology::NicID{0}, device, adapter);

    // No pooled pool attached: legacy behavior unchanged.
    EXPECT_EQ(context->pooledSendPool(), nullptr);

    auto budget = std::make_shared<NativeBudget>();
    ASSERT_TRUE(budget->configure("dev0", 0, 2, 0).ok());
    auto credits = std::make_shared<JfcCreditLedger>();
    ASSERT_TRUE(credits->install(0, 8).ok());
    ContextPtr handle = std::make_shared<PooledFakeContext>();
    std::vector<std::shared_ptr<UbJfc>> jfcs;
    JfcPtr jfc_handle;
    ASSERT_TRUE(adapter->createJfc(handle, JfcOptions{}, jfc_handle).ok());
    jfcs.push_back(std::make_shared<UbJfc>(0, adapter, std::move(jfc_handle)));
    SendJettyPoolOptions options;
    options.desired_serving = 1;
    auto pool = std::make_shared<SendJettyPool>(adapter, handle, jfcs, budget,
                                                "dev0", credits, options);

    context->attachPooledSendPool(pool);
    EXPECT_EQ(context->pooledSendPool(), pool);
    context->attachPooledSendPool(nullptr);
    EXPECT_EQ(context->pooledSendPool(), nullptr);
}
