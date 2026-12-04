// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ub/send_jetty_pool.h"

#include "tent/transport/ub/jetty_drain_controller.h"
#include "tent/transport/ub/jetty_refill_coordinator.h"
#include "tent/transport/ub/jetty_retire_worker.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <system_error>
#include <thread>
#include <utility>

namespace mooncake::tent::ub {
namespace {

uint64_t steadyNowNs() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

}  // namespace

SliceJettyLease::SliceJettyLease(SliceJettyLease&& other) noexcept
    : pool_(std::move(other.pool_)),
      member_(std::move(other.member_)),
      attempt_(other.attempt_) {
    other.pool_.reset();
    other.attempt_ = AttemptKey{};
}

SliceJettyLease& SliceJettyLease::operator=(SliceJettyLease&& other) noexcept {
    if (this != &other) {
        if (valid()) {
            if (auto pool = pool_.lock()) pool->onLeaseLeaked(member_);
        }
        pool_ = std::move(other.pool_);
        member_ = std::move(other.member_);
        attempt_ = other.attempt_;
        other.pool_.reset();
        other.attempt_ = AttemptKey{};
    }
    return *this;
}

SliceJettyLease::~SliceJettyLease() {
    if (!valid()) return;
    // RC-04: the pool may already be destroyed; the weak reference turns
    // the leak notification into a no-op instead of a use-after-free. The
    // member's JettyPtr still releases its handle best-effort.
    if (auto pool = pool_.lock()) pool->onLeaseLeaked(member_);
}

SendJettyPool::SendJettyPool(std::shared_ptr<UrmaAdapter> adapter,
                                     ContextPtr context_handle,
                                     std::vector<std::shared_ptr<UbJfc>> jfcs,
                                     std::shared_ptr<NativeBudget> budget,
                                     std::string device_key,
                                     std::shared_ptr<JfcCreditLedger> credits,
                                     SendJettyPoolOptions options)
    : adapter_(std::move(adapter)),
      context_handle_(std::move(context_handle)),
      jfcs_(std::move(jfcs)),
      budget_(std::move(budget)),
      device_key_(std::move(device_key)),
      credits_(std::move(credits)),
      options_(options) {
    // Executor threads only touch fully initialized members: the initializer
    // list has already stored every dependency before the body runs. A failed
    // thread start degrades to synchronous destruction instead of terminating
    // the process later (RC-06). Member creation has separate startup and
    // shared-refill paths.
    //
    // A pool without a JFC can never create a member (the JFC rotation below
    // divides by jfcs_.size()), so its refill thread must not start at all:
    // initialization rejects such a pool before the JFC rotation divides by
    // zero.
    const bool attachable = adapter_ != nullptr && context_handle_ != nullptr &&
                            !jfcs_.empty() && budget_ != nullptr &&
                            credits_ != nullptr;
    if (attachable) startWorkers();
}

SendJettyPool::~SendJettyPool() {
    (void)drainIdle();
    // Explicit shutdown normally empties these containers. If its caller
    // abandons a failed shutdown, keep the members and budget owner alive.
    std::vector<std::shared_ptr<PoolMember>> pending = std::move(quarantined_);
    pending.insert(pending.end(), retired_.begin(), retired_.end());
    for (auto& [_, member] : retained_) pending.push_back(std::move(member));
    for (auto& [_, member] : draining_) pending.push_back(std::move(member));
    for (auto& [_, bucket] : buckets_) {
        pending.insert(pending.end(), bucket.idle.begin(), bucket.idle.end());
    }
    if (!pending.empty()) {
        struct Retained {
            std::shared_ptr<UrmaAdapter> adapter;
            ContextPtr context;
            std::vector<std::shared_ptr<UbJfc>> jfcs;
            std::shared_ptr<NativeBudget> budget;
            std::vector<std::shared_ptr<PoolMember>> members;
        };
        (void)new Retained{adapter_, context_handle_, jfcs_, budget_,
                           std::move(pending)};
    }
}

uint64_t SendJettyPool::nowNs() const {
    return options_.now_ns ? options_.now_ns() : steadyNowNs();
}

void SendJettyPool::setAvailabilityCallback(std::function<void()> callback) {
    std::lock_guard<std::mutex> lock(availability_mutex_);
    availability_callback_ = std::move(callback);
}

void SendJettyPool::notifyAvailable() {
    // Neither the pool nor coordinator mutex may be held across this callback.
    // Holding its own mutex lets stop/clear fence a callback already in flight.
    std::lock_guard<std::mutex> lock(availability_mutex_);
    if (availability_callback_) availability_callback_();
}

Status SendJettyPool::initialize(const PoolKey& key) {
    std::lock_guard<std::recursive_mutex> lifecycle(refill_lifecycle_mutex_);
    if (options_.background_delete && !retire_worker_) {
        return Status::InternalError("Jetty retire executor did not start");
    }
    const Status filled = prefill(key, options_.initial_size);
    if (!filled.ok()) return filled;
    if (!options_.background_refill) return filled;
    if (stopping()) return Status::TooManyRequests("pool stopped during prefill");
    const auto owner = weak_from_this().lock();
    if (!owner) {
        return Status::InvalidArgument("shared refill requires a shared pool");
    }
    CHECK_STATUS(JettyRefillCoordinator::instance().registerPool(owner, key));
    refill_registered_ = true;
    if (stopping()) {
        JettyRefillCoordinator::instance().unregisterPool(this);
        refill_registered_ = false;
        return Status::TooManyRequests("pool stopped during registration");
    }
    return Status::OK();
}

Status SendJettyPool::prefill(const PoolKey& key, size_t count) {
    std::lock_guard<std::recursive_mutex> lifecycle(refill_lifecycle_mutex_);
    if (!key.valid() || !adapter_ || !context_handle_ || jfcs_.empty() ||
        !budget_ || !credits_ || count > options_.desired_serving) {
        return Status::InvalidArgument("invalid Jetty pool prefill");
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto& bucket = buckets_[key];
        if (stopping_ || admissionBlockedLocked() || bucket.prefilling ||
            bucket.in_use || bucket.creating || !bucket.idle.empty() ||
            refill_registered_) {
            return Status::InvalidArgument(
                "prefill requires an empty unpublished pool");
        }
        bucket.prefilling = true;
    }
    Status result = Status::OK();
    for (size_t i = 0; i < count; ++i) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopping_) {
                result = Status::TooManyRequests(
                    "pool stopped during prefill");
                break;
            }
            if (!reserveCreationLocked(buckets_[key])) {
                result = Status::TooManyRequests("pool key ownership limit");
                break;
            }
        }
        result = createAndPublish(key);
        if (!result.ok()) break;
    }
    std::vector<std::shared_ptr<PoolMember>> rollback;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto& bucket = buckets_[key];
        if (!result.ok()) {
            rollback.assign(bucket.idle.begin(), bucket.idle.end());
            bucket.idle.clear();
        }
        bucket.prefilling = false;
    }
    if (!rollback.empty()) destroyRetired(std::move(rollback));
    return result;
}

size_t SendJettyPool::ownedCountLocked(PoolBucket& bucket) const {
    size_t count = 0;
    for (auto it = bucket.members.begin(); it != bucket.members.end();) {
        auto member = it->lock();
        if (!member || member->state == PoolMemberState::kDestroyed) {
            it = bucket.members.erase(it);
        } else {
            ++count;
            ++it;
        }
    }
    return count;
}

bool SendJettyPool::reserveCreationLocked(PoolBucket& bucket) {
    const size_t extra =
        options_.refill_extra_size == std::numeric_limits<size_t>::max()
            ? options_.desired_serving
            : options_.refill_extra_size;
    if (extra > std::numeric_limits<size_t>::max() - options_.desired_serving)
        return false;
    const size_t limit = options_.desired_serving + extra;
    if (!bucket.identity_capacity && options_.tombstones) {
        bucket.identity_capacity = options_.tombstones->reserveCapacity(limit);
        if (!bucket.identity_capacity) return false;
    }
    const size_t owned = ownedCountLocked(bucket);
    if (owned >= limit || bucket.creating >= limit - owned) return false;
    ++bucket.creating;
    return true;
}

uint64_t SendJettyPool::refillOne(const PoolKey& key) {
    // Retained native deletion belongs to the delete executor when configured.
    (void)retryRetainedDeletes();
    const auto interval = std::max<uint32_t>(1, options_.refill_interval_ms) *
                          1'000'000ULL;
    const auto scheduleAfter = [](uint64_t delay_ns) {
        return steadyNowNs() + delay_ns;
    };
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = buckets_.find(key);
        if (stopping_ || it == buckets_.end() || jfcs_.empty() ||
            it->second.prefilling || admissionBlockedLocked()) {
            return scheduleAfter(interval);
        }
        auto& bucket = it->second;
        if (inCreateBackoffLocked(key)) {
            return scheduleAfter(bucket.backoff_until_ns - nowNs());
        }
        if (bucket.creating != 0 ||
            bucket.idle.size() + bucket.in_use >= options_.desired_serving) {
            return scheduleAfter(interval);
        }
        if (!reserveCreationLocked(bucket)) return scheduleAfter(interval);
    }
    const Status created = createAndPublish(key);
    bool ready = false;
    uint64_t next = scheduleAfter(interval);
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto& bucket = buckets_[key];
        if (inCreateBackoffLocked(key)) {
            next = scheduleAfter(bucket.backoff_until_ns - nowNs());
        } else if (created.ok() &&
                   bucket.idle.size() + bucket.in_use <
                       options_.desired_serving) {
            next = steadyNowNs();
        }
        ready = created.ok() && !stopping_;
    }
    if (ready) notifyAvailable();
    return next;
}

Status SendJettyPool::tryLease(const PoolKey& pool_key,
                                   const AttemptKey& attempt,
                                   LeaseWithCredit& out) {
    out = LeaseWithCredit{};
    if (!attempt.valid()) {
        return Status::InvalidArgument(
            "UB send pool lease requires a valid attempt key" LOC_MARK);
    }
    if (adapter_ == nullptr || context_handle_ == nullptr || jfcs_.empty() ||
        budget_ == nullptr || credits_ == nullptr) {
        return Status::InvalidArgument(
            "UB send pool is not fully attached" LOC_MARK);
    }

    {
        std::shared_ptr<PoolMember> chosen;
        size_t chosen_jfc = 0;
        uint64_t credit_token = 0;
        uint64_t chosen_error_epoch = 0;
        size_t idle_before = 0;
        size_t in_use_before = 0;
        PooledLeaseIdentity identity;

        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (stopping_) {
                ++stop_rejections_;
                return Status::TooManyRequests(
                    "UB send pool is stopping; defer the attempt" LOC_MARK);
            }
            if (admissionBlockedLocked()) {
                // The recovery budget is exhausted: new admissions stop
                // instead of shedding or TTL-evicting an unproven owner.
                ++backpressure_rejections_;
                return Status::TooManyRequests(
                    "UB send pool is under recovery backpressure; defer the "
                    "attempt" LOC_MARK);
            }
            PoolBucket& bucket = buckets_[pool_key];
            idle_before = bucket.idle.size();
            in_use_before = bucket.in_use;
            // LIFO scan: newest returned member first; JFC credit matching
            // happens inside the LIFO order (non-blocking reservation).
            for (auto it = bucket.idle.begin();
                 !bucket.prefilling && it != bucket.idle.end(); ++it) {
                auto token = credits_->tryReserve((*it)->jfc_index, 1);
                if (!token.has_value()) continue;
                chosen = std::move(*it);
                chosen_jfc = chosen->jfc_index;
                credit_token = *token;
                // Copied under the pool mutex: a claim compares this snapshot
                // after the lease without re-reading the member.
                chosen_error_epoch = chosen->error_epoch;
                bucket.idle.erase(it);
                break;
            }
            if (chosen != nullptr) {
                chosen->state = PoolMemberState::kInUse;
                // S1-1: the attempt pin the identity compares against, written
                // under the pool mutex with the lease snapshot below.
                chosen->lease_attempt = attempt;
                identity = PooledLeaseIdentity{pool_key, chosen->lane, attempt,
                                               chosen_error_epoch, chosen};
                ++bucket.in_use;
                ++total_leases_;
            }
        }

        if (chosen != nullptr) {
            const uint32_t lane_jetty = chosen->lane.jetty_id;
            const uint64_t lane_generation = chosen->lane.lane_generation;
            const uint64_t pool_generation = pool_key.context_incarnation;
            out.lease =
                SliceJettyLease(weak_from_this(), std::move(chosen), attempt);
            out.jfc_index = chosen_jfc;
            out.jfc_credit_token = credit_token;
            out.error_epoch = chosen_error_epoch;
            out.identity = std::move(identity);
            if (options_.verbose_events || VLOG_IS_ON(1)) {
                if (options_.verbose_events) {
                    LOG(INFO)
                        << "UB pool lease: device_key=" << device_key_
                        << " pool_gen=" << pool_generation
                        << " lane_gen=" << lane_generation
                        << " jetty=" << lane_jetty
                        << " task=" << attempt.task_id
                        << " slice=" << attempt.slice_id
                        << " attempt=" << attempt.attempt_generation
                        << " jfc=" << chosen_jfc << " credit=" << credit_token
                        << " idle_before=" << idle_before
                        << " in_use_before=" << in_use_before << " status=ok";
                } else {
                    VLOG(1)
                        << "UB pool lease: device_key=" << device_key_
                        << " pool_gen=" << pool_generation
                        << " lane_gen=" << lane_generation
                        << " jetty=" << lane_jetty
                        << " task=" << attempt.task_id
                        << " slice=" << attempt.slice_id
                        << " attempt=" << attempt.attempt_generation
                        << " jfc=" << chosen_jfc << " credit=" << credit_token
                        << " idle_before=" << idle_before
                        << " in_use_before=" << in_use_before << " status=ok";
                }
            } else {
                LOG_EVERY_N(INFO, options_.sample_every == 0
                                      ? 1024
                                      : options_.sample_every)
                    << "UB pool lease: device_key=" << device_key_
                    << " pool_gen=" << pool_generation
                    << " lane_gen=" << lane_generation
                    << " jetty=" << lane_jetty << " task=" << attempt.task_id
                    << " slice=" << attempt.slice_id
                    << " attempt=" << attempt.attempt_generation
                    << " jfc=" << chosen_jfc << " credit=" << credit_token
                    << " idle_before=" << idle_before
                    << " in_use_before=" << in_use_before << " status=ok";
            }
            return Status::OK();
        }

        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++pool_misses_;
            if (options_.verbose_events || VLOG_IS_ON(1)) {
                if (options_.verbose_events) {
                    LOG(INFO) << "UB pool lease: device_key=" << device_key_
                              << " pool_gen=" << pool_key.context_incarnation
                              << " task=" << attempt.task_id
                              << " slice=" << attempt.slice_id
                              << " attempt=" << attempt.attempt_generation
                              << " idle_before=" << idle_before
                              << " in_use_before=" << in_use_before
                              << " status=miss reason=no_leaseable_member";
                } else {
                    VLOG(1) << "UB pool lease: device_key=" << device_key_
                            << " pool_gen=" << pool_key.context_incarnation
                            << " task=" << attempt.task_id
                            << " slice=" << attempt.slice_id
                            << " attempt=" << attempt.attempt_generation
                            << " idle_before=" << idle_before
                            << " in_use_before=" << in_use_before
                            << " status=miss reason=no_leaseable_member";
                }
            }
            return Status::TooManyRequests(
                "UB send pool has no leaseable member; defer the "
                "attempt" LOC_MARK);
        }
    }
}

bool SendJettyPool::admissionBlockedLocked() const {
    // Each Key owns its retirement capacity; native device limits remain
    // shared.
    return false;
}

void SendJettyPool::refreshBackpressureLocked() {
    quarantine_backpressure_ =
        options_.quarantine_budget != 0 &&
        quarantined_.size() >= options_.quarantine_budget;
    tombstone_backpressure_ =
        options_.tombstones != nullptr && options_.tombstones->full();
}

bool SendJettyPool::noteTombstoneLocked(
    const std::shared_ptr<PoolMember>& member) {
    // No member or no table: nothing to record, and no entry will ever block a
    // later release, so report success ("recorded or recordable").
    if (!member || options_.tombstones == nullptr) return true;
    if (member->tombstone_recorded) return true;
    JettyTombstone stone;
    stone.context_incarnation = member->pool_key.context_incarnation;
    stone.kind = EntityKind::kJetty;
    stone.native_id = member->lane.jetty_id;
    stone.generation = member->lane.lane_generation;
    stone.error_epoch = member->error_epoch;
    stone.responsibility = Responsibility::kUnknown;
    stone.budget_hold = member->budget.quantities.jetties;
    stone.capacity_reservation = buckets_[member->pool_key].identity_capacity;
    if (options_.tombstones->insert(stone).ok()) {
        member->tombstone_recorded = true;
        return true;
    }
    ++tombstone_insert_failures_;
    refreshBackpressureLocked();
    return false;
}

bool SendJettyPool::eraseTombstoneForProvenDestruction(PoolMember& member) {
    if (options_.tombstones == nullptr) return true;
    if (!member.tombstone_recorded) {
        // A member can reach destruction without a recorded retirement (for
        // example a creation retired synchronously). Record it now, so the
        // release still has the entry it erases.
        JettyTombstone stone;
        stone.context_incarnation = member.pool_key.context_incarnation;
        stone.kind = EntityKind::kJetty;
        stone.native_id = member.lane.jetty_id;
        stone.generation = member.lane.lane_generation;
        stone.error_epoch = member.error_epoch;
        stone.responsibility = Responsibility::kUnknown;
        stone.budget_hold = member.budget.quantities.jetties;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stone.capacity_reservation =
                buckets_[member.pool_key].identity_capacity;
        }
        if (!options_.tombstones->insert(stone).ok()) {
            ++tombstone_insert_failures_;
            std::lock_guard<std::mutex> lock(mutex_);
            refreshBackpressureLocked();
            return false;
        }
        member.tombstone_recorded = true;
    }
    // Erase exactly the entry this pool inserted (INV-ID-2): the identity
    // carries the Context incarnation, so a pool never drops another Context's
    // entry and releases that Context's budget.
    const ResourceIdentity identity{member.pool_key.context_incarnation,
                                    EntityKind::kJetty, member.lane.jetty_id,
                                    member.lane.lane_generation};
    if (!options_.tombstones->erase(identity)) {
        ++tombstone_erase_misses_;
        return false;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    refreshBackpressureLocked();
    return true;
}

void SendJettyPool::noteCreateFailureLocked(const PoolKey& pool_key) {
    PoolBucket& bucket = buckets_[pool_key];
    ++bucket.backoff_attempts;
    bucket.backoff_until_ns = nowNs() +
        std::max<uint32_t>(1, options_.refill_interval_ms) * 1'000'000ULL;
    ++create_backoffs_;
}

void SendJettyPool::clearCreateBackoffLocked(const PoolKey& pool_key) {
    auto bucket = buckets_.find(pool_key);
    if (bucket == buckets_.end()) return;
    bucket->second.backoff_attempts = 0;
    bucket->second.backoff_until_ns = 0;
}

bool SendJettyPool::inCreateBackoffLocked(const PoolKey& pool_key) const {
    auto bucket = buckets_.find(pool_key);
    return bucket != buckets_.end() && bucket->second.backoff_attempts != 0 &&
           nowNs() < bucket->second.backoff_until_ns;
}

Status SendJettyPool::createAndPublish(const PoolKey& pool_key) {
    // The coordinator reaches this without the tryLease() attachment check,
    // and the JFC rotation below divides by jfcs_.size(): reject explicitly.
    if (adapter_ == nullptr || context_handle_ == nullptr || jfcs_.empty()) {
        return Status::InvalidArgument(
            "UB send pool is not fully attached" LOC_MARK);
    }
    // Budget first: a member without device budget must never be created.
    BudgetQuantities quantities;
    quantities.jetties = 1;
    auto reservation =
        budget_->tryReserve(device_key_, BudgetRole::kBusiness, quantities);
    if (!reservation.has_value()) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto bucket = buckets_.find(pool_key);
        if (bucket != buckets_.end() && bucket->second.creating > 0) {
            --bucket->second.creating;
        }
        ++create_failures_;
        noteCreateFailureLocked(pool_key);
        LOG_EVERY_N(WARNING, 100)
            << "UB pool member create failed: device_key=" << device_key_
            << " pool_gen=" << pool_key.context_incarnation
            << " reason=budget_exhausted";
        return Status::TooManyRequests(
            "UB native budget exhausted for device " + device_key_ + LOC_MARK);
    }

    size_t jfc_index = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        jfc_index = next_jfc_rotation_++ % jfcs_.size();
    }

    JettyPtr jetty;
    const Status created =
        adapter_->createJetty(context_handle_, jfcs_[jfc_index]->handle(),
                              options_.jetty_options, jetty);

    if (!created.ok()) {
        // Provider contract: a failed createJetty may still hand back a
        // partially allocated handle. retireUnpublished is the *only* cleanup
        // point: it does reset -> delete -> release-after-proof, and on an
        // unproven destruction keeps the handle and the budget in
        // quarantined_ (INV-BUD-1/INV-1). The caller must not delete the Jetty
        // or release the reservation before it runs.
        const Status retired = retireUnpublished(
            std::move(jetty), std::move(*reservation), pool_key, jfc_index);
        if (!retired.ok()) {
            create_failures_unproven_.fetch_add(1, std::memory_order_relaxed);
        }
        std::lock_guard<std::mutex> lock(mutex_);
        ++create_failures_;
        noteCreateFailureLocked(pool_key);
        LOG_EVERY_N(WARNING, 100)
            << "UB pool member create failed: device_key=" << device_key_
            << " pool_gen=" << pool_key.context_incarnation
            << " reason=provider status=" << created.ToString();
        return created;
    }

    // Publish-time re-verification (T-09 step 3: OPEN/generation/profile/ID).
    // A provider returning OK without a usable Jetty is a contract violation
    // and fails closed exactly like the legacy endpoint check: a null Jetty
    // allocated nothing, while an invalid or zero-ID one may still hold
    // partially allocated native resources, so it retires unpublished
    // (RESET-before-delete only when valid) and the budget is released only
    // once destruction is proven. tryLease then defers this round.
    if (!jetty || !jetty->valid() || jetty->id() == 0) {
        const Status retired = retireUnpublished(
            std::move(jetty), std::move(*reservation), pool_key, jfc_index);
        if (!retired.ok()) ++create_failures_unproven_;
        std::lock_guard<std::mutex> lock(mutex_);
        ++create_failures_;
        noteCreateFailureLocked(pool_key);
        return Status::InternalError(
            "URMA adapter returned an invalid Jetty" LOC_MARK);
    }

    // Re-check under the lock: publish only when the pool is still
    // accepting; otherwise the fresh Jetty is retired (stopped result).
    std::shared_ptr<PoolMember> member;
    bool publish = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!stopping_) {
            member = std::make_shared<PoolMember>();
            member->lane = PoolLaneKey{jetty->id(), next_lane_generation_++};
            member->pool_key = pool_key;
            member->jetty = std::move(jetty);
            member->jfc_index = jfc_index;
            member->budget = std::move(*reservation);
            member->state = PoolMemberState::kIdle;
            const Status activated =
                budget_->transition(member->budget, BudgetObjectState::kActive);
            if (activated.ok()) {
                --buckets_[pool_key].creating;
                buckets_[pool_key].members.push_back(member);
                buckets_[pool_key].idle.push_back(member);  // LIFO tail
                ++created_members_;
                clearCreateBackoffLocked(pool_key);
                publish = true;
            }
        }
    }

    if (publish) {
        if (VLOG_IS_ON(1)) {
            VLOG(1) << "UB pool member created: device_key=" << device_key_
                    << " pool_gen=" << member->pool_key.context_incarnation
                    << " lane_gen=" << member->lane.lane_generation
                    << " jetty=" << member->lane.jetty_id
                    << " jfc=" << member->jfc_index;
        }
        return Status::OK();
    }

    // Stopped (or activation failed) after creation: retire the fresh object
    // through the same single cleanup point. It never posted a WR, so a
    // successful reset+delete proves destruction and releases the budget; a
    // failed one keeps both quarantined for a later retry.
    JettyPtr doomed =
        member != nullptr ? std::move(member->jetty) : std::move(jetty);
    if (member != nullptr) reservation = std::move(member->budget);
    const Status retired = retireUnpublished(
        std::move(doomed), std::move(*reservation), pool_key, jfc_index);
    if (!retired.ok()) {
        create_failures_unproven_.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::TooManyRequests(
        "UB send pool stopped while creating a member" LOC_MARK);
}

Status SendJettyPool::retireUnpublished(JettyPtr jetty,
                                        BudgetReservation reservation,
                                        const PoolKey& pool_key,
                                        size_t jfc_index) {
    // A late/partially allocated runtime object owns a shared JFC too. Never
    // use the blocking quiesce path on the shared refill thread: normal Poll
    // must observe its marker while the controller advances the same chain.
    if (options_.async_drain && options_.background_delete && jetty) {
        auto controller = drainController();
        if (controller) {
            auto member = std::make_shared<PoolMember>();
            member->pool_key = pool_key;
            member->jetty = std::move(jetty);
            member->budget = std::move(reservation);
            member->jfc_index = jfc_index;
            member->retire_reason = "unpublished runtime creation";
            {
                std::lock_guard<std::mutex> lock(mutex_);
                member->lane =
                    PoolLaneKey{member->jetty->id(), next_lane_generation_++};
                member->error_epoch = 1;
                member->state = PoolMemberState::kDraining;
                (void)budget_->transition(member->budget,
                                          BudgetObjectState::kQuarantined);
                auto& bucket = buckets_[pool_key];
                if (bucket.creating > 0) --bucket.creating;
                bucket.members.push_back(member);
                noteTombstoneLocked(member);
                draining_[member->lane.lane_generation] = member;
            }
            const DrainRequest request{member->lane, pool_key,
                                       member->error_epoch, jfc_index, true};
            const Status begun = controller->beginDrain(request);
            if (!begun.ok())
                (void)quarantineDrain(member->lane, begun.ToString());
            return Status::TooManyRequests(
                "unpublished Jetty retained by asynchronous retirement");
        }
    }
    // Destroys a Jetty that never published (failed or stopped creation).
    // A live handle must pass the provider's retirement state machine
    // (READY -> ERROR -> flush fence -> RESET) before delete; a partially
    // allocated handle without a native resource only needs its wrapper
    // released. Even a Jetty that never posted a WR takes the ERROR step: the
    // driver requires the transition, and skipping it produces the field
    // READY -> RESET rejection.
    budget_->transition(reservation, BudgetObjectState::kQuarantined);
    Status destroyed = Status::OK();
    bool fence_proven = false;
    bool reset_done = false;
    if (jetty != nullptr) {
        if (jetty->valid()) {
            const Status fenced = adapter_->quiesceJettyAndDefer(
                jetty, options_.retire_timeout_ms);
            if (!fenced.ok()) {
                destroyed = fenced;
            } else {
                fence_proven = true;
                const Status reset = adapter_->resetJetty(jetty);
                reset_done = reset.ok();
                destroyed = reset.ok() ? adapter_->deleteJetty(jetty) : reset;
            }
        } else {
            destroyed = adapter_->deleteJetty(jetty);
        }
    }
    if (destroyed.ok()) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            --buckets_[pool_key].creating;
        }
        const Status released =
            budget_->releaseAfterProvenDestruction(reservation, true);
        if (!released.ok()) {
            // Should be impossible: exactly one release per reservation.
            budget_release_anomalies_.fetch_add(1, std::memory_order_relaxed);
            LOG_EVERY_N(ERROR, 10)
                << "UB pool budget release anomaly on unpublished creation: "
                << released.ToString();
        }
        return Status::OK();
    }
    // Unknown destruction: keep the handle and the budget (INV09/INV10) so
    // a later drainQuarantined can retry the native delete.
    auto member = std::make_shared<PoolMember>();
    member->pool_key = pool_key;
    member->jetty = std::move(jetty);
    member->budget = std::move(reservation);
    member->state = PoolMemberState::kQuarantined;
    member->retire_reason = "unpublished creation retired";
    member->fence_proven = fence_proven;
    member->reset_done = reset_done;
    std::lock_guard<std::mutex> lock(mutex_);
    member->lane = PoolLaneKey{member->jetty ? member->jetty->id() : 0,
                               next_lane_generation_++};
    auto& bucket = buckets_[pool_key];
    if (bucket.creating > 0) --bucket.creating;
    bucket.members.push_back(member);
    noteTombstoneLocked(member);
    quarantined_.push_back(std::move(member));
    refreshBackpressureLocked();
    return destroyed;
}

Status SendJettyPool::returnOnce(SliceJettyLease lease,
                                     bool completion_gate_passed) {
    if (!lease.valid()) {
        return Status::InvalidArgument(
            "UB send pool return requires a valid lease" LOC_MARK);
    }
    auto member = lease.member();
    lease.detach();

    std::vector<std::shared_ptr<PoolMember>> to_destroy;
    size_t idle_after = 0;
    bool register_drain = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (member->async_retire_started) {
            // S1-1 phase two: the two-phase retirement already moved this
            // member out of Serving and into the retirement chain. This return
            // only consumes the lease: no S decrement (already done), no
            // second R increment, no return to Idle. The member itself keeps
            // draining/deleting through the chain it is registered with.
            ++total_returns_;
            ++async_retire_settled_;
            return Status::OK();
        }
        if (member->state != PoolMemberState::kInUse) {
            ++double_returns_;
            LOG(ERROR) << "UB pool double return: device_key=" << device_key_
                       << " pool_gen=" << member->pool_key.context_incarnation
                       << " lane_gen=" << member->lane.lane_generation
                       << " jetty=" << member->lane.jetty_id << " state="
                       << static_cast<int>(
                              member->state.load(std::memory_order_relaxed));
            return Status::InvalidArgument(
                "UB send pool lease returned twice" LOC_MARK);
        }
        auto bucket = buckets_.find(member->pool_key);
        if (bucket != buckets_.end() && bucket->second.in_use > 0) {
            --bucket->second.in_use;
        }
        ++total_returns_;
        if (completion_gate_passed && !stopping_) {
            member->state = PoolMemberState::kIdle;
            // The attempt pin is no longer live; the next lease overwrites it.
            member->lease_attempt = AttemptKey{};
            buckets_[member->pool_key].idle.push_front(member);  // LIFO head
        } else {
            register_drain = options_.async_drain &&
                             options_.background_delete && drain_controller_;
            retireMemberLocked(member,
                               stopping_ ? "pool stopping" : "gate failed");
            to_destroy = retired_;
            retired_.clear();
        }
        idle_after = member->pool_key.context_incarnation == 0
                         ? 0
                         : buckets_[member->pool_key].idle.size();
    }

    if (options_.verbose_events || VLOG_IS_ON(1)) {
        if (options_.verbose_events) {
            LOG(INFO) << "UB pool return: device_key=" << device_key_
                      << " pool_gen=" << member->pool_key.context_incarnation
                      << " lane_gen=" << member->lane.lane_generation
                      << " jetty=" << member->lane.jetty_id
                      << " gate=" << (completion_gate_passed ? "pass" : "fail")
                      << " idle_after=" << idle_after;
        } else {
            VLOG(1) << "UB pool return: device_key=" << device_key_
                    << " pool_gen=" << member->pool_key.context_incarnation
                    << " lane_gen=" << member->lane.lane_generation
                    << " jetty=" << member->lane.jetty_id
                    << " gate=" << (completion_gate_passed ? "pass" : "fail")
                    << " idle_after=" << idle_after;
        }
    } else {
        LOG_EVERY_N(INFO,
                    options_.sample_every == 0 ? 1024 : options_.sample_every)
            << "UB pool return: device_key=" << device_key_
            << " pool_gen=" << member->pool_key.context_incarnation
            << " lane_gen=" << member->lane.lane_generation
            << " jetty=" << member->lane.jetty_id
            << " gate=" << (completion_gate_passed ? "pass" : "fail")
            << " idle_after=" << idle_after;
    }
    if (register_drain) {
        auto controller = drainController();
        const DrainRequest request{member->lane, member->pool_key,
                                   member->error_epoch, member->jfc_index,
                                   true};
        const Status status = controller->beginDrain(request);
        if (!status.ok())
            (void)quarantineDrain(member->lane, status.ToString());
    }
    if (!to_destroy.empty()) destroyRetired(std::move(to_destroy));
    return Status::OK();
}

Status SendJettyPool::retireFaulted(SliceJettyLease lease,
                                        const std::string& reason) {
    return retireFaulted(std::move(lease), reason,
                         /*fence_hardware=*/false);
}

Status SendJettyPool::retireFaulted(SliceJettyLease lease,
                                        const std::string& reason,
                                        bool fence_hardware) {
    if (!lease.valid()) {
        return Status::InvalidArgument(
            "UB send pool retire requires a valid lease" LOC_MARK);
    }
    auto member = lease.member();
    lease.detach();

    std::shared_ptr<JettyDrainController> controller;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (member->async_retire_started) {
            // S1-1 phase two (settle-once): the timeout scan already retired
            // this member into the drain chain. Consuming the lease here is
            // the whole settlement: the fence is already registered and the
            // member never re-enters circulation, so a second fence would be
            // a duplicate of evidence the chain already owns.
            ++total_returns_;
            ++async_retire_settled_;
            return Status::OK();
        }
        if (member->state != PoolMemberState::kInUse) {
            ++double_returns_;
            return Status::InvalidArgument(
                "UB send pool lease retired twice" LOC_MARK);
        }
        auto bucket = buckets_.find(member->pool_key);
        if (bucket != buckets_.end() && bucket->second.in_use > 0) {
            --bucket->second.in_use;
        }
        ++total_returns_;
        member->retire_reason = reason.empty() ? "fault" : reason;
        // false explicitly means the caller already supplied a native fence.
        if (!fence_hardware && options_.async_drain &&
            options_.background_delete)
            member->fence_proven = true;
        // Leave kInUse and raise the epoch *before* the fence: no claim may
        // succeed on a member whose hardware is being retired. This is also the
        // PostGate close the asynchronous chain requires (§4.4/§5.3 ①).
        ++member->error_epoch;
        noteTombstoneLocked(member);
        const bool async = fence_hardware && options_.async_drain &&
                           drain_controller_ != nullptr &&
                           member->jetty != nullptr;
        if (async) {
            member->state = PoolMemberState::kDraining;
            controller = drain_controller_;
            // The budget stays charged for the whole drain; the object merely
            // stops counting as serving (design §4.4).
            (void)budget_->transition(member->budget,
                                      BudgetObjectState::kQuarantined);
            draining_[member->lane.lane_generation] = member;
            ++drain_begin_;
        } else {
            // Legacy/synchronous fence: the member rests in kFlushing while the
            // provider call runs outside the pool lock below.
            member->state = fence_hardware ? PoolMemberState::kFlushing
                                           : PoolMemberState::kDraining;
            if (fence_hardware) ++flushing_;
        }
    }

    LOG(WARNING) << "UB pool retire: device_key=" << device_key_
                 << " pool_gen=" << member->pool_key.context_incarnation
                 << " lane_gen=" << member->lane.lane_generation
                 << " jetty=" << member->lane.jetty_id
                 << " reason=" << member->retire_reason << " state="
                 << static_cast<int>(
                        member->state.load(std::memory_order_relaxed))
                 << " epoch=" << member->error_epoch;
    if (controller != nullptr) {
        // Non-blocking hand-off: the chain continues on the control executor.
        DrainRequest request;
        request.lane = member->lane;
        request.pool_key = member->pool_key;
        request.error_epoch = member->error_epoch;
        request.jfc_index = member->jfc_index;
        request.post_gate_closed = true;
        const Status begun = controller->beginDrain(request);
        if (begun.ok()) return Status::OK();
        // The drain could not be scheduled (controller stopping or executor
        // full). Keep responsibility: quarantine, never guess and never block.
        LOG_EVERY_N(WARNING, 100)
            << "UB pooled member drain could not begin; keeping it "
               "quarantined: "
            << begun.ToString();
        return quarantineDrain(member->lane,
                               "drain begin rejected: " + begun.ToString());
    }

    if (fence_hardware && member->jetty != nullptr) {
        // Legacy hardware retirement fence (design §7.2 rule 5 / §5.2): modify
        // ERROR, consume the flush-done marker, flush the software SQ. Lives
        // only behind async_drain=false, shutdown, or direct-pool users; it is
        // exactly the hot-path behavior the asynchronous chain replaces.
        std::vector<Completion> drained;
        const Status fence = adapter_->quiesceJetty(
            member->jetty, options_.retire_timeout_ms, drained);
        size_t with_token = 0;
        for (const auto& completion : drained) {
            if (completion.token != 0) ++with_token;
        }
        member->jetty->completionJfc()->deferCompletions(drained);
        if (with_token != 0) {
            std::lock_guard<std::mutex> lock(mutex_);
            fence_drained_completions_ += with_token;
        }
        if (!fence.ok()) {
            // Keep responsibility: the member is quarantined with its budget
            // charged instead of being deleted on an unproven fence.
            LOG_EVERY_N(WARNING, 100)
                << "UB pooled member retirement fence failed; keeping it "
                   "quarantined: "
                << fence.ToString();
            std::lock_guard<std::mutex> lock(mutex_);
            if (fence_hardware && flushing_ > 0) --flushing_;
            member->state = PoolMemberState::kQuarantined;
            budget_->transition(member->budget,
                                BudgetObjectState::kQuarantined);
            quarantined_.push_back(std::move(member));
            refreshBackpressureLocked();
            return fence;
        }
    }

    std::vector<std::shared_ptr<PoolMember>> to_destroy;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (fence_hardware && flushing_ > 0) --flushing_;
        if (fence_hardware) member->fence_proven = true;
        enqueueRetirementLocked(member);
        to_destroy = std::move(retired_);
        retired_.clear();
    }

    if (!to_destroy.empty()) destroyRetired(std::move(to_destroy));
    return Status::OK();
}

Status SendJettyPool::beginAsyncRetire(const PooledLeaseIdentity& identity,
                                       const std::string& reason) {
    if (!identity.valid()) {
        return Status::InvalidArgument(
            "UB send pool async retire requires a valid identity" LOC_MARK);
    }
    const std::shared_ptr<PoolMember> member = identity.member;
    std::shared_ptr<JettyDrainController> controller;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (member->pool_key != identity.pool_key ||
            member->lane != identity.lane) {
            return Status::InvalidArgument(
                "UB send pool async retire identity does not name this "
                "member" LOC_MARK);
        }
        if (member->async_retire_started) {
            // Idempotent: a repeated scan or a racing fence proof. Phase one
            // already ran; the lease settles through phase two. The answer
            // still tells the caller whether a fence proof is coming: a
            // phase-one member whose chain ended without publishing one
            // (registration failed, chain quarantined it) must not be waited
            // for, so the caller falls back instead (R2).
            if (member->state == PoolMemberState::kDraining ||
                member->state == PoolMemberState::kFlushing) {
                return Status::OK();
            }
            return Status::TooManyRequests(
                "UB send pool async retire already finished without a "
                "pending fence" LOC_MARK);
        }
        if (member->state != PoolMemberState::kInUse) {
            // Retired or settled through another path. kDraining/kFlushing
            // means a hardware fence for this member is in flight through the
            // chain it is registered with, so the scan's registration is
            // satisfied; every other state (quarantined, delete-ready,
            // deleting, destroyed) has no fence left to publish for this
            // record. Its request ownership stays retained until a real CQE
            // or shutdown; it must never fall back to a synchronous fence.
            if (member->state == PoolMemberState::kDraining ||
                member->state == PoolMemberState::kFlushing) {
                return Status::OK();
            }
            return Status::TooManyRequests(
                "UB send pool async retire names a member with no pending "
                "fence" LOC_MARK);
        }
        if (member->error_epoch != identity.lease_epoch ||
            !(member->lease_attempt == identity.attempt)) {
            // The member was retired and re-leased after the identity was
            // snapshotted, or the epoch moved another way: refuse rather than
            // retire a generation the identity cannot vouch for.
            return Status::InvalidArgument(
                "UB send pool async retire identity is stale "
                "(epoch/attempt moved)" LOC_MARK);
        }
        // Phase one under the pool mutex: S→R. Leave Serving, close the post
        // gate and record the tombstone; the lease stays with the record.
        auto bucket = buckets_.find(member->pool_key);
        if (bucket != buckets_.end() && bucket->second.in_use > 0) {
            --bucket->second.in_use;
        }
        member->async_retire_started = true;
        member->retire_reason = reason.empty() ? "async retire" : reason;
        ++member->error_epoch;
        noteTombstoneLocked(member);
        const bool async = options_.async_drain && drain_controller_ != nullptr &&
                           member->jetty != nullptr;
        if (async) {
            member->state = PoolMemberState::kDraining;
            controller = drain_controller_;
            // The budget stays charged for the whole drain; the object merely
            // stops counting as serving (design §4.4).
            (void)budget_->transition(member->budget,
                                      BudgetObjectState::kQuarantined);
            draining_[member->lane.lane_generation] = member;
            ++drain_begin_;
        } else {
            // No asynchronous chain attached (registration failure or a
            // direct-pool user): local quarantine keeps the handle, the
            // tombstone and the budget charged; never a synchronous drain.
            member->state = PoolMemberState::kQuarantined;
            (void)budget_->transition(member->budget,
                                      BudgetObjectState::kQuarantined);
            quarantined_.push_back(member);
            refreshBackpressureLocked();
        }
        ++async_retire_begun_;
    }
    if (controller != nullptr) {
        // Phase one tail, outside the pool lock: register the hardware fence
        // with the drain controller (non-blocking hand-off).
        DrainRequest request;
        request.lane = member->lane;
        request.pool_key = member->pool_key;
        request.error_epoch = member->error_epoch;
        request.jfc_index = member->jfc_index;
        request.post_gate_closed = true;
        const Status begun = controller->beginDrain(request);
        if (!begun.ok()) {
            // Registration failure (controller stopping or executor full):
            // keep the member, its identity and its budget; local quarantine,
            // never a synchronous drain (S1-4).
            LOG_EVERY_N(WARNING, 100)
                << "UB pooled member async retire could not register its "
                   "drain; keeping it quarantined: "
                << begun.ToString();
            const Status quarantined =
                quarantineDrain(member->lane,
                                "async retire drain begin rejected: " +
                                    begun.ToString());
            // Surface the failure without allowing a synchronous fallback.
            // The record retains its request resources until real evidence.
            (void)quarantined;
            return begun;
        }
    }
    return controller ? Status::OK()
                      : Status::TooManyRequests(
                            "async retire unavailable; member quarantined");
}

void SendJettyPool::attachDrainController(
    std::shared_ptr<JettyDrainController> controller) {
    std::lock_guard<std::mutex> lock(mutex_);
    drain_controller_ = std::move(controller);
}

std::shared_ptr<JettyDrainController> SendJettyPool::drainController()
    const {
    std::lock_guard<std::mutex> lock(mutex_);
    return drain_controller_;
}

bool SendJettyPool::asyncRetireAvailable() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return options_.async_drain && drain_controller_ != nullptr;
}

JettyPtr SendJettyPool::drainJettyFor(const PoolLaneKey& lane) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = draining_.find(lane.lane_generation);
    if (it == draining_.end()) return nullptr;
    if (it->second->lane != lane) return nullptr;
    return it->second->jetty;
}

Status SendJettyPool::markDrainDeleteReady(const PoolLaneKey& lane,
                                               uint64_t error_epoch) {
    std::vector<std::shared_ptr<PoolMember>> to_destroy;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = draining_.find(lane.lane_generation);
        if (it == draining_.end()) {
            return Status::InvalidArgument(
                "UB drain delete-ready names a lane that is not draining");
        }
        auto member = it->second;
        if (member->lane != lane) {
            return Status::InvalidArgument(
                "UB drain delete-ready lane generation mismatch");
        }
        if (member->error_epoch != error_epoch) {
            // The epoch moved after the drain was registered: the evidence the
            // controller proved belongs to a different generation.
            return Status::InvalidArgument(
                "UB drain delete-ready error epoch mismatch");
        }
        if (member->state != PoolMemberState::kDraining) {
            return Status::InvalidArgument(
                "UB drain delete-ready member is not in the draining state");
        }
        draining_.erase(it);
        ++drain_delete_ready_;
        // The controller proved marker + empty software SQ + finishDrain for
        // this generation, so the retirement needs no second blocking fence.
        member->fence_proven = true;
        // Only the pool moves the member and enqueues it; the native delete
        // still runs on the retire executor (or synchronously on this thread
        // when no executor is running).
        enqueueRetirementLocked(member);
        to_destroy = std::move(retired_);
        retired_.clear();
    }
    if (!to_destroy.empty()) destroyRetired(std::move(to_destroy));
    return Status::OK();
}

Status SendJettyPool::quarantineDrain(const PoolLaneKey& lane,
                                          const std::string& reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = draining_.find(lane.lane_generation);
    if (it == draining_.end()) {
        return Status::InvalidArgument(
            "UB drain quarantine names a lane that is not draining");
    }
    auto member = it->second;
    if (member->lane != lane) {
        return Status::InvalidArgument(
            "UB drain quarantine lane generation mismatch");
    }
    draining_.erase(it);
    ++drain_quarantined_;
    // Keep responsibility: the handle, the tombstone and the budget all stay.
    member->state = PoolMemberState::kQuarantined;
    member->retire_reason = reason.empty() ? "drain quarantined" : reason;
    (void)budget_->transition(member->budget, BudgetObjectState::kQuarantined);
    quarantined_.push_back(std::move(member));
    refreshBackpressureLocked();
    return Status::OK();
}

void SendJettyPool::enqueueRetirementLocked(
    std::shared_ptr<PoolMember> member) {
    // First real error retires permanently (INV07): the member never
    // re-enters the idle stack even if the path recovers.
    if (retire_worker_ && retire_worker_->running()) {
        // The delete executor owns the native reset+delete from here; the
        // caller returns immediately instead of blocking on the provider.
        member->state = PoolMemberState::kDeleteReady;
        retire_worker_->enqueue(std::move(member));
        // A retirement opens a refill deficit; wake the refill pass instead of
        // waiting for its interval.
        return;
    }
    retired_.push_back(std::move(member));
}

void SendJettyPool::retireMemberLocked(std::shared_ptr<PoolMember> member,
                                           const std::string& reason) {
    member->state = PoolMemberState::kDraining;
    member->retire_reason = reason;
    // The only retirement-epoch writer besides onLeaseLeaked(). Bumping here
    // is what makes a lease taken before this point unable to claim again. The
    // pool mutex provides the atomicity; the value is never written elsewhere.
    ++member->error_epoch;
    noteTombstoneLocked(member);
    if (options_.async_drain && options_.background_delete &&
        drain_controller_) {
        (void)budget_->transition(member->budget,
                                  BudgetObjectState::kQuarantined);
        draining_[member->lane.lane_generation] = member;
        ++drain_begin_;
    } else {
        enqueueRetirementLocked(std::move(member));
    }
}

void SendJettyPool::destroyRetired(
    std::vector<std::shared_ptr<PoolMember>> members) {
    // All native calls happen outside the pool lock.
    for (auto& member : members) {
        member->state = PoolMemberState::kDeleting;
        const DeleteOutcome outcome = resetAndDeleteMember(*member);
        finishDelete(member, outcome);
    }
}

DeleteOutcome SendJettyPool::resetAndDeleteMember(PoolMember& member) {
    DeleteOutcome outcome;
    JettyPtr jetty = std::move(member.jetty);
    if (!jetty) {
        // Nothing native is left to reclaim: the handle was already released,
        // so destruction is proven by construction.
        outcome.kind = DeleteOutcome::Kind::kConsumed;
        return outcome;
    }
    // The retirement state machine: READY -> ERROR -> flush fence -> RESET ->
    // delete. A READY -> RESET is rejected (and logged by the kernel), and an
    // ERROR Jetty may only be reset after its flush fence. The asynchronous
    // drain (or a successful legacy quiesce) already proved the fence for this
    // generation, so the hot path only resets; a member that never got a proof
    // (idle shutdown retirement, a fault without a drain, a quarantined retry)
    // runs the fence here.
    if (options_.reset_before_delete && jetty->valid() && !member.reset_done) {
        if (!member.fence_proven) {
            const Status fenced = adapter_->quiesceJettyAndDefer(
                jetty, options_.retire_timeout_ms);
            if (!fenced.ok()) {
                // No fence, no RESET, no delete: keep the handle for a retry.
                outcome.status = fenced;
                outcome.kind = fenced.IsTooManyRequests()
                                   ? DeleteOutcome::Kind::kRetained
                                   : DeleteOutcome::Kind::kUnknown;
                member.jetty = std::move(jetty);
                return outcome;
            }
            member.fence_proven = true;
        }
        const Status reset = adapter_->resetJetty(jetty);
        if (!reset.ok()) {
            outcome.status = reset;
            outcome.kind = reset.IsTooManyRequests()
                               ? DeleteOutcome::Kind::kRetained
                               : DeleteOutcome::Kind::kUnknown;
            member.jetty = std::move(jetty);
            return outcome;
        }
    }
    member.reset_done = true;
    outcome = adapter_->deleteJettyWithOutcome(jetty);
    if (outcome.kind != DeleteOutcome::Kind::kConsumed) {
        member.jetty = std::move(jetty);
    }
    return outcome;
}

void SendJettyPool::finishDelete(const std::shared_ptr<PoolMember>& member,
                                     DeleteOutcome outcome) {
    switch (outcome.kind) {
        case DeleteOutcome::Kind::kConsumed: {
            ++delete_consumed_;
            // No release without evidence: the tombstone entry is erased only
            // now that the provider proved destruction.
            if (!eraseTombstoneForProvenDestruction(*member)) {
                // R1: the destruction is proven but its tombstone entry cannot
                // be cleared (full table, or the entry was never recorded).
                // Dropping the member here would leak its budget reservation
                // forever, so park it in quarantined_ instead: drainQuarantined
                // retries the erase-then-release through the same classified
                // path (the native handle is already gone, so the retry is a
                // pure bookkeeping pass).
                LOG_EVERY_N(WARNING, 100)
                    << "UB pooled member was deleted but its tombstone could "
                       "not be cleared; keeping the member for a retry: "
                       "device_key="
                    << device_key_ << " pool_gen="
                    << member->pool_key.context_incarnation << " lane_gen="
                    << member->lane.lane_generation;
                (void)budget_->transition(member->budget,
                                          BudgetObjectState::kQuarantined);
                std::lock_guard<std::mutex> lock(mutex_);
                member->state.store(PoolMemberState::kQuarantined,
                                    std::memory_order_release);
                member->retire_reason =
                    "consumed delete with unerasable tombstone";
                delete_retry_at_ns_.erase(member->lane.lane_generation);
                retained_.erase(member->lane.lane_generation);
                quarantined_.push_back(member);
                refreshBackpressureLocked();
                return;
            }
            {
                // State transition and container mutation in one critical
                // section: no observer may see "destroyed" while the member is
                // still in a container (and vice versa).
                std::lock_guard<std::mutex> lock(mutex_);
                member->state.store(PoolMemberState::kDestroyed,
                                    std::memory_order_release);
                delete_retry_at_ns_.erase(member->lane.lane_generation);
                retained_.erase(member->lane.lane_generation);
            }
            // The reservation may already be in kQuarantined (a drain always
            // moves it there); release accepts both kRetiring and kQuarantined,
            // so the transition is best effort and never gates the release.
            (void)budget_->transition(member->budget,
                                      BudgetObjectState::kRetiring);
            budget_->releaseAfterProvenDestruction(member->budget, true);
            LOG_EVERY_N(INFO, 100)
                << "UB pool member deleted: device_key=" << device_key_
                << " pool_gen=" << member->pool_key.context_incarnation
                << " lane_gen=" << member->lane.lane_generation
                << " jetty=" << member->lane.jetty_id << " outcome=consumed";
            return;
        }
        case DeleteOutcome::Kind::kRetained: {
            // The provider explicitly says the handle is still valid. Retry
            // after the fixed retry interval; the owner, tombstone and budget
            // stay exactly where they are.
            ++delete_retained_;
            ++member->delete_retry_attempts;
            const uint64_t delay_ms =
                std::max<uint32_t>(1, options_.refill_interval_ms);
            std::lock_guard<std::mutex> lock(mutex_);
            member->state.store(PoolMemberState::kDeleteReady,
                                std::memory_order_release);
            delete_retry_at_ns_[member->lane.lane_generation] =
                steadyNowNs() + delay_ms * 1'000'000ULL;
            retained_[member->lane.lane_generation] = member;
            LOG_EVERY_N(WARNING, 100)
                << "UB pool member delete retained: device_key=" << device_key_
                << " pool_gen=" << member->pool_key.context_incarnation
                << " lane_gen=" << member->lane.lane_generation
                << " jetty=" << member->lane.jetty_id
                << " retry_attempts=" << member->delete_retry_attempts;
            return;
        }
        case DeleteOutcome::Kind::kUnknown: {
            // Undecidable destruction: keep the handle owned by the member so
            // a later drain can retry, and keep the budget charged (INV09).
            ++delete_unknown_;
            (void)budget_->transition(member->budget,
                                      BudgetObjectState::kQuarantined);
            std::lock_guard<std::mutex> lock(mutex_);
            member->state.store(PoolMemberState::kQuarantined,
                                std::memory_order_release);
            delete_retry_at_ns_.erase(member->lane.lane_generation);
            retained_.erase(member->lane.lane_generation);
            quarantined_.push_back(member);
            refreshBackpressureLocked();
            return;
        }
    }
}

size_t SendJettyPool::retryRetainedDeletes() {
    std::vector<std::shared_ptr<PoolMember>> due;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const uint64_t now = steadyNowNs();
        for (auto it = delete_retry_at_ns_.begin();
             it != delete_retry_at_ns_.end();) {
            if (it->second > now) {
                ++it;
                continue;
            }
            auto retained = retained_.find(it->first);
            if (retained != retained_.end()) {
                due.push_back(retained->second);
                retained_.erase(retained);
            }
            it = delete_retry_at_ns_.erase(it);
        }
    }
    if (due.empty()) return 0;
    const size_t count = due.size();
    destroyRetired(std::move(due));
    return count;
}

void SendJettyPool::onLeaseLeaked(
    const std::shared_ptr<PoolMember>& member) {
    // A lease dropped without returnOnce(): responsibility is unknown, so
    // the member is quarantined with its budget retained; it never returns
    // to circulation.
    uint64_t pool_generation = 0;
    uint64_t lane_generation = 0;
    uint32_t jetty_id = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++leaked_leases_;
        if (member == nullptr) return;
        if (member->state.load(std::memory_order_acquire) ==
            PoolMemberState::kInUse) {
            auto bucket = buckets_.find(member->pool_key);
            if (bucket != buckets_.end() && bucket->second.in_use > 0) {
                --bucket->second.in_use;
            }
        }
        member->state = PoolMemberState::kQuarantined;
        // A leaked lease removes the member from circulation just like a
        // retirement, so the epoch must move; a stale claim cannot succeed.
        ++member->error_epoch;
        noteTombstoneLocked(member);
        budget_->transition(member->budget, BudgetObjectState::kQuarantined);
        quarantined_.push_back(member);
        refreshBackpressureLocked();
        pool_generation = member->pool_key.context_incarnation;
        lane_generation = member->lane.lane_generation;
        jetty_id = member->lane.jetty_id;
    }
    LOG(WARNING) << "UB pool lease leaked: device_key=" << device_key_
                 << " pool_gen=" << pool_generation
                 << " lane_gen=" << lane_generation << " jetty=" << jetty_id;
}

ClaimVerdict SendJettyPool::tryClaimPost(
    const PoolKey& pool_key, const AttemptKey& attempt,
    const ClaimRequest& request) const {
    // Pure read (IN-1): no state change, no counter, no provider call. The
    // fixed check order is stopping -> bucket -> member state -> generation ->
    // error epoch; diagnostics and tests depend on it.
    //
    // A null member, or a member that never belonged to this pool key, is
    // reported as retired: the lease is the only proof of identity the caller
    // has, and without it the pool cannot vouch for anything.
    //
    // Reachability: only kPoolStopping occurs under today's single-lease
    // model. The other verdicts are defensive and pinned by unit tests.
    if (!attempt.valid() || request.member == nullptr) {
        return ClaimVerdict{ClaimClosed::kMemberRetired};
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if (stopping_) return ClaimVerdict{ClaimClosed::kPoolStopping};
    auto bucket = buckets_.find(pool_key);
    if (bucket == buckets_.end()) {
        return ClaimVerdict{ClaimClosed::kMemberRetired};
    }
    const PoolMember& member = *request.member;
    if (member.pool_key != pool_key ||
        member.state != PoolMemberState::kInUse) {
        return ClaimVerdict{ClaimClosed::kMemberRetired};
    }
    if (member.lane.lane_generation != request.lane_generation) {
        return ClaimVerdict{ClaimClosed::kGenerationMoved};
    }
    if (member.error_epoch != request.error_epoch_snapshot) {
        return ClaimVerdict{ClaimClosed::kErrorEpochMoved};
    }
    return ClaimVerdict{ClaimClosed::kNone};
}

void SendJettyPool::beginStop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    // No lifecycle lock, join or provider wait on this admission-close path.
    // initialize rechecks stopping after registration to cover their race.
    JettyRefillCoordinator::instance().unregisterPool(this);
    refill_registered_ = false;
    setAvailabilityCallback({});
}

bool SendJettyPool::stopping() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return stopping_;
}

Status SendJettyPool::drainIdle() {
    return drainIdle(options_.stop_timeout_ms);
}

Status SendJettyPool::drainIdle(uint32_t wait_budget_ms) {
    beginStop();
    auto owner = weak_from_this().lock();
    // Destruction/direct stack users cannot transfer ownership to a task.
    // Explicit transport shutdown always owns a shared pool and uses the
    // bounded path below; its failure keeps that complete graph alive.
    if (!owner) return drainIdleImpl();

    std::shared_ptr<ShutdownAttempt> attempt;
    {
        std::lock_guard<std::mutex> lock(shutdown_mutex_);
        if (!shutdown_attempt_) {
            auto completion = std::make_shared<std::promise<Status>>();
            attempt = std::make_shared<ShutdownAttempt>();
            attempt->result = completion->get_future().share();
            shutdown_attempt_ = attempt;
            shutdown_inflight_.store(true, std::memory_order_release);
            try {
                std::thread([owner, completion]() mutable {
                    Status result;
                    try {
                        result = owner->drainIdleImpl();
                    } catch (const std::exception& error) {
                        result = Status::InternalError(
                            std::string("Jetty pool shutdown failed: ") +
                            error.what());
                    } catch (...) {
                        result = Status::InternalError(
                            "Jetty pool shutdown failed with unknown exception");
                    }
                    owner->shutdown_inflight_.store(false,
                                                   std::memory_order_release);
                    // No task-owned pool reference may survive publication
                    // of success: the caller may close the parent graph next.
                    owner.reset();
                    completion->set_value(std::move(result));
                }).detach();
            } catch (const std::system_error& error) {
                shutdown_inflight_.store(false, std::memory_order_release);
                shutdown_attempt_.reset();
                return Status::InternalError(
                    std::string("cannot start Jetty pool shutdown: ") +
                    error.what());
            }
        } else {
            attempt = shutdown_attempt_;
        }
    }
    if (attempt->result.wait_for(std::chrono::milliseconds(wait_budget_ms)) !=
        std::future_status::ready) {
        return Status::TooManyRequests(
            "Jetty pool stop budget expired; shutdown work and ownership "
            "remain retained for retry");
    }
    const Status result = attempt->result.get();
    {
        std::lock_guard<std::mutex> lock(shutdown_mutex_);
        // A stopped pool cannot acquire new responsibility after a successful
        // barrier. Reuse that receipt; only failed attempts may be restarted.
        if (!result.ok() && shutdown_attempt_ == attempt)
            shutdown_attempt_.reset();
    }
    return result;
}

Status SendJettyPool::drainIdleImpl() {
    // These potentially unbounded waits run only on the pinned shutdown task,
    // outside the caller's stop budget and outside all process-wide locks.
    JettyRefillCoordinator::instance().waitForPool(this);
    std::lock_guard<std::recursive_mutex> lifecycle(refill_lifecycle_mutex_);
    if (options_.async_drain && options_.background_delete &&
        drainController()) {
        return drainAsynchronously();
    }
    // Installation rollback/direct pools have no live poll/controller chain.
    // These calls stay on the remote baseline's pinned shutdown task.
    // Shutdown fallback (design §11.3): every in-flight asynchronous drain
    // degrades to the synchronous quiesce fence, and only a proven fence is
    // allowed to release the member. Leftover entries are quarantined below.
    if (auto controller = drainController()) controller->drainSynchronously();
    // The pump is now fenced, so it cannot enqueue into a worker being joined
    // or reset. Join only after the last controller-to-pool callback.
    stopWorkers();
    CHECK_STATUS(drainQuarantinedImpl());
    std::vector<std::shared_ptr<PoolMember>> to_destroy;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        // A drain that never reached DELETE_READY by the shutdown barrier keeps
        // its responsibility: the member goes to quarantine (handle, tombstone
        // and budget retained) instead of being deleted on unproven evidence.
        for (auto& entry : draining_) {
            auto member = entry.second;
            member->state = PoolMemberState::kQuarantined;
            member->retire_reason = "draining at shutdown";
            (void)budget_->transition(member->budget,
                                      BudgetObjectState::kQuarantined);
            quarantined_.push_back(std::move(member));
        }
        draining_.clear();
        for (auto& entry : retained_) {
            auto member = entry.second;
            member->retire_reason = "retained delete at shutdown";
            to_destroy.push_back(std::move(member));
        }
        retained_.clear();
        delete_retry_at_ns_.clear();
        for (auto& entry : buckets_) {
            for (auto& member : entry.second.idle) {
                member->retire_reason = "drain idle";
                to_destroy.push_back(std::move(member));
            }
            entry.second.idle.clear();
        }
    }
    destroyRetired(std::move(to_destroy));

    // Post-condition (design §11, RC-03): the shutdown barrier only counts as a
    // success when nothing is left whose destruction is unproven: a quarantined
    // or still-draining member owns its native handle and budget hold, and a
    // live lease or mid-creation means a consumer outlived the barrier. A
    // kRetained delete is excluded on purpose - the pool keeps that member with
    // a scheduled retry, and a transient provider "busy" must not turn an
    // otherwise clean shutdown into a failure. The verdict is taken after
    // destroyRetired() so a delete that fails just now is classified first.
    size_t unproven;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        unproven = unprovenLocked().total();
    }
    if (unproven == 0) {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto& [_, bucket] : buckets_) bucket.identity_capacity.reset();
        return Status::OK();
    }
    // Fail closed: every handle, tombstone and budget charge stays owned so the
    // caller keeps the ownership graph and retries instead of closing the
    // parent JFC under live members.
    std::string message =
        "UB send pool drainIdle found " + std::to_string(unproven) +
        " unproven member(s)/lease(s) at the shutdown barrier; handles and "
        "budget stay charged until destruction is proven" LOC_MARK;
    LOG(ERROR) << message;
    return Status::InternalError(std::move(message));
}

Status SendJettyPool::drainAsynchronously() {
    auto controller = drainController();
    // A prior failed barrier joined the controller and delete worker. An
    // explicit retry reuses the baseline cleanup on this pinned task; it must
    // not restart background native work or retry a fresh failure twice.
    if (!controller->running()) CHECK_STATUS(drainQuarantinedImpl());
    std::vector<DrainRequest> requests;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto& [key, bucket] : buckets_) {
            for (auto& member : bucket.idle) {
                member->state = PoolMemberState::kDraining;
                member->retire_reason = "shutdown";
                ++member->error_epoch;
                noteTombstoneLocked(member);
                (void)budget_->transition(member->budget,
                                          BudgetObjectState::kQuarantined);
                draining_[member->lane.lane_generation] = member;
                requests.push_back(DrainRequest{member->lane, key,
                                                member->error_epoch,
                                                member->jfc_index, true});
            }
            bucket.idle.clear();
        }
    }
    for (const auto& request : requests) {
        const Status status = controller->beginDrain(request);
        if (!status.ok())
            (void)quarantineDrain(request.lane, status.ToString());
    }
    // The remote baseline owns this task and bounds caller waits. Missing
    // markers retain that same task and all dependencies; retries never start
    // a second native drain.
    bool isolated = false;
    for (;;) {
        (void)retryRetainedDeletes();
        bool complete = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto counts = unprovenLocked();
            isolated = counts.quarantined != 0 && counts.draining == 0 &&
                       counts.deleting == 0 && counts.in_use == 0 &&
                       counts.creating == 0 && counts.retained == 0 &&
                       counts.async_outstanding == 0;
            complete = counts.total() == 0;
        }
        if (complete || isolated) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    controller->stop();
    stopWorkers();
    if (isolated) {
        return Status::TooManyRequests(
            "pooled shutdown retains locally isolated members");
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto& [_, bucket] : buckets_) bucket.identity_capacity.reset();
    }
    return Status::OK();
}

size_t SendJettyPool::unprovenCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return unprovenLocked().total() +
           (shutdown_inflight_.load(std::memory_order_acquire) ? 1 : 0);
}

SendJettyPool::UnprovenCounts SendJettyPool::unprovenLocked() const {
    UnprovenCounts counts;
    for (const auto& [_, bucket] : buckets_) {
        for (const auto& weak : bucket.members) {
            auto member = weak.lock();
            if (member &&
                (member->state == PoolMemberState::kDeleting ||
                 member->state == PoolMemberState::kDeleteReady) &&
                retained_.count(member->lane.lane_generation) == 0)
                ++counts.deleting;
        }
    }
    counts.draining = draining_.size();
    counts.quarantined = quarantined_.size();
    counts.retained = retained_.size();
    for (const auto& entry : buckets_) {
        counts.in_use += entry.second.in_use;
        counts.creating += entry.second.creating;
    }
    const uint64_t begun = async_retire_begun_.load(std::memory_order_relaxed);
    const uint64_t settled =
        async_retire_settled_.load(std::memory_order_relaxed);
    if (begun > settled) counts.async_outstanding = begun - settled;
    return counts;
}

Status SendJettyPool::drainQuarantined() {
    // During stop this must share the same budget and task as idle cleanup;
    // never run a second native cleanup alongside a timed-out attempt.
    if (stopping()) return drainIdle();
    return drainQuarantinedImpl();
}

Status SendJettyPool::drainQuarantinedImpl() {
    std::vector<std::shared_ptr<PoolMember>> candidates;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        candidates = std::move(quarantined_);
        quarantined_.clear();
        // A shutdown drain is the last chance for a retained delete; it goes
        // through the same classified path, so a provider that still says
        // "valid" simply keeps the member.
        for (auto& entry : retained_) {
            candidates.push_back(std::move(entry.second));
        }
        retained_.clear();
        delete_retry_at_ns_.clear();
    }
    for (auto& member : candidates) {
        member->state = PoolMemberState::kDeleting;
        const DeleteOutcome outcome = resetAndDeleteMember(*member);
        // kRetained during shutdown parks the member in retained_ again, which
        // then still holds the handle and budget: no release without proof.
        finishDelete(member, outcome);
    }
    return Status::OK();
}

void SendJettyPool::startWorkers() {
    if (options_.background_delete) {
        auto worker = std::make_unique<JettyRetireWorker>(
            [this](std::vector<std::shared_ptr<PoolMember>> members) {
                destroyRetired(std::move(members));
            });
        if (worker->start()) {
            retire_worker_ = std::move(worker);
        }
    }

}

void SendJettyPool::stopWorkers() {
    std::unique_ptr<JettyRetireWorker> worker;
    {
        // Diagnostics and retirement enqueue inspect this pointer under the
        // pool lock. Remove it there, but never hold that lock across join.
        std::lock_guard<std::mutex> lock(mutex_);
        worker = std::move(retire_worker_);
    }
    if (worker) worker->stop();
}

std::optional<BudgetDeviceSnapshot> SendJettyPool::budgetSnapshot() const {
    if (budget_ == nullptr) return std::nullopt;
    return budget_->snapshot(device_key_);
}

SendJettyPoolStats SendJettyPool::stats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    SendJettyPoolStats result{};
    for (const auto& entry : buckets_) {
        result.idle_members += entry.second.idle.size();
        result.in_use_members += entry.second.in_use;
        result.creating_members += entry.second.creating;
    }
    result.delete_ready_members =
        retire_worker_ ? retire_worker_->pending() : 0;
    result.retired_members =
        retired_.size() + result.delete_ready_members + retained_.size();
    result.flushing_members = flushing_;
    result.draining_members = draining_.size();
    result.quarantined_members = quarantined_.size();
    result.drain_begin = drain_begin_.load(std::memory_order_relaxed);
    result.drain_delete_ready =
        drain_delete_ready_.load(std::memory_order_relaxed);
    result.drain_quarantined =
        drain_quarantined_.load(std::memory_order_relaxed);
    result.async_retire_begun =
        async_retire_begun_.load(std::memory_order_relaxed);
    result.async_retire_settled =
        async_retire_settled_.load(std::memory_order_relaxed);
    result.delete_consumed = delete_consumed_.load(std::memory_order_relaxed);
    result.delete_retained = delete_retained_.load(std::memory_order_relaxed);
    result.delete_unknown = delete_unknown_.load(std::memory_order_relaxed);
    for (const auto& entry : buckets_) {
        if (entry.second.backoff_attempts != 0 &&
            steadyNowNs() < entry.second.backoff_until_ns) {
            ++result.backoff_keys;
        }
    }
    result.total_leases = total_leases_.load(std::memory_order_relaxed);
    result.total_returns = total_returns_.load(std::memory_order_relaxed);
    result.pool_misses = pool_misses_.load(std::memory_order_relaxed);
    result.stop_rejections = stop_rejections_.load(std::memory_order_relaxed);
    result.leaked_leases = leaked_leases_.load(std::memory_order_relaxed);
    result.created_members = created_members_.load(std::memory_order_relaxed);
    result.create_failures = create_failures_.load(std::memory_order_relaxed);
    result.create_failures_unproven =
        create_failures_unproven_.load(std::memory_order_relaxed);
    result.budget_release_anomalies =
        budget_release_anomalies_.load(std::memory_order_relaxed);
    result.double_returns = double_returns_.load(std::memory_order_relaxed);
    result.create_backoffs = create_backoffs_.load(std::memory_order_relaxed);
    result.fence_drained_completions =
        fence_drained_completions_.load(std::memory_order_relaxed);
    result.tombstone_insert_failures =
        tombstone_insert_failures_.load(std::memory_order_relaxed);
    result.tombstone_erase_misses =
        tombstone_erase_misses_.load(std::memory_order_relaxed);
    result.backpressure_rejections =
        backpressure_rejections_.load(std::memory_order_relaxed);
    result.tombstone_backpressure = tombstone_backpressure_;
    result.quarantine_backpressure = quarantine_backpressure_;
    result.drain_admission_stopped = drain_controller_ != nullptr &&
                                     !drain_controller_->asyncDrainSupported();
    if (options_.tombstones != nullptr) {
        result.tombstone_entries = options_.tombstones->size();
        result.tombstone_capacity = options_.tombstones->capacity();
    }
    return result;
}

std::vector<PoolMemberState> SendJettyPool::memberStates() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PoolMemberState> states;
    for (const auto& entry : buckets_) {
        for (const auto& member : entry.second.idle) {
            states.push_back(member->state.load(std::memory_order_acquire));
        }
        states.insert(states.end(), entry.second.in_use,
                      PoolMemberState::kInUse);
    }
    for (const auto& member : retired_) states.push_back(member->state);
    // Members on the delete executor are owned by it and their state/jetty
    // fields mutate without the pool lock; report the queue state instead.
    if (retire_worker_) {
        states.insert(states.end(), retire_worker_->pending(),
                      PoolMemberState::kDeleteReady);
    }
    // Members owned by the asynchronous drain chain are not in a container that
    // memberStates() otherwise walks.
    for (const auto& entry : draining_)
        states.push_back(entry.second->state.load(std::memory_order_acquire));
    for (const auto& entry : retained_)
        states.push_back(entry.second->state.load(std::memory_order_acquire));
    for (const auto& member : quarantined_)
        states.push_back(member->state.load(std::memory_order_acquire));
    return states;
}

size_t SendJettyPool::servingCount(const PoolKey& pool_key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto bucket = buckets_.find(pool_key);
    if (bucket == buckets_.end()) return 0;
    return bucket->second.idle.size() + bucket->second.in_use;
}

size_t SendJettyPool::idleCount(const PoolKey& pool_key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto bucket = buckets_.find(pool_key);
    if (bucket == buckets_.end()) return 0;
    return bucket->second.idle.size();
}

size_t SendJettyPool::creatingCount(const PoolKey& pool_key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto bucket = buckets_.find(pool_key);
    if (bucket == buckets_.end()) return 0;
    return bucket->second.creating;
}

}  // namespace mooncake::tent::ub
