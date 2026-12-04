// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ub/tombstone.h"

#include <utility>

namespace mooncake::tent::ub {

TombstoneTable::TombstoneTable(size_t capacity)
    : capacity_(capacity == 0 ? 1 : capacity) {}

TombstoneCapacityReservation::~TombstoneCapacityReservation() {
    if (auto owner = owner_.lock()) owner->releaseCapacity(slots_);
}

std::shared_ptr<TombstoneCapacityReservation> TombstoneTable::reserveCapacity(
    size_t slots) {
    auto owner = weak_from_this();
    if (owner.expired()) return {};
    auto reservation = std::make_shared<TombstoneCapacityReservation>();
    std::lock_guard<std::mutex> lock(mutex_);
    if (slots > SIZE_MAX - capacity_) return {};
    reservation->owner_ = owner;
    reservation->slots_ = slots;
    capacity_ += slots;
    reserved_free_ += slots;
    return reservation;
}

void TombstoneTable::releaseCapacity(size_t slots) {
    std::lock_guard<std::mutex> lock(mutex_);
    capacity_ -= slots;
    reserved_free_ -= slots;
}

Status TombstoneTable::insert(const JettyTombstone& stone) {
    if (stone.context_incarnation == 0) {
        // INV-ID-1: an entry without a global identity cannot be told apart
        // from another Context's entry, so it must never enter the table.
        // Fail closed and count it; the caller keeps its responsibility.
        std::lock_guard<std::mutex> lock(mutex_);
        ++invalid_identity_;
        return Status::InvalidArgument(
            "UB tombstone has no context incarnation; refusing to record an "
            "entry that cannot be distinguished across Contexts" LOC_MARK);
    }
    const ResourceIdentity identity{stone.context_incarnation, stone.kind,
                                    stone.native_id, stone.generation};
    std::lock_guard<std::mutex> lock(mutex_);
    if (by_identity_.count(identity) != 0) {
        // Idempotent re-insert (a retried retirement of the same generation).
        return Status::OK();
    }
    const auto& capacity = stone.capacity_reservation;
    if (capacity && capacity->owner_.lock().get() != this) {
        return Status::InvalidArgument(
            "tombstone reservation belongs to another table");
    }
    if (by_identity_.size() >= capacity_ ||
        (capacity ? capacity->used_ >= capacity->slots_
                  : by_identity_.size() + reserved_free_ >= capacity_)) {
        ++rejected_;
        return Status::TooManyRequests(
            "UB tombstone table is full; backpressure the caller instead of "
            "shedding a native owner" LOC_MARK);
    }
    const ResourceEntity entity = ResourceEntity::of(identity);
    by_identity_.emplace(identity, stone);
    if (capacity) {
        ++capacity->used_;
        --reserved_free_;
    }
    auto newest = newest_by_entity_.find(entity);
    if (newest == newest_by_entity_.end()) {
        newest_by_entity_.emplace(entity, stone.generation);
    } else if (newest->second < stone.generation) {
        // Same native object, newer generation: the newer stone supersedes it
        // for attribution, while the older entry stays until it is erased.
        newest->second = stone.generation;
    }
    return Status::OK();
}

std::optional<JettyTombstone> TombstoneTable::lookup(
    const ResourceEntity& entity) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto newest = newest_by_entity_.find(entity);
    if (newest == newest_by_entity_.end()) return std::nullopt;
    auto stone = by_identity_.find(
        ResourceIdentity{entity.context_incarnation, entity.kind,
                         entity.native_id, newest->second});
    if (stone == by_identity_.end()) return std::nullopt;
    return stone->second;
}

std::optional<JettyTombstone> TombstoneTable::lookup(EntityKind kind,
                                                     uint32_t native_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    bool found = false;
    uint64_t newest_generation = 0;
    JettyTombstone newest_stone;
    for (const auto& [identity, stone] : by_identity_) {
        if (identity.kind != kind || identity.native_id != native_id) continue;
        if (found && identity.generation <= newest_generation) continue;
        found = true;
        newest_generation = identity.generation;
        newest_stone = stone;
    }
    if (!found) return std::nullopt;
    return newest_stone;
}

bool TombstoneTable::erase(const ResourceIdentity& identity) {
    // Release the last reservation reference only after unlocking the table.
    std::shared_ptr<TombstoneCapacityReservation> capacity;
    std::lock_guard<std::mutex> lock(mutex_);
    auto stone = by_identity_.find(identity);
    if (stone == by_identity_.end()) return false;
    capacity = stone->second.capacity_reservation;
    if (capacity) {
        --capacity->used_;
        ++reserved_free_;
    }
    by_identity_.erase(stone);
    ++erased_;
    const ResourceEntity entity = ResourceEntity::of(identity);
    auto newest = newest_by_entity_.find(entity);
    if (newest == newest_by_entity_.end()) return true;
    if (newest->second != identity.generation) return true;
    // The erased entry owned the "newest" pointer; recompute it from the
    // remaining generations of the same entity. The table is capacity-bounded,
    // so this linear scan is only paid once per proven destruction.
    bool remaining = false;
    uint64_t best = 0;
    for (const auto& [candidate, ignored] : by_identity_) {
        (void)ignored;
        if (candidate.context_incarnation != identity.context_incarnation ||
            candidate.kind != identity.kind ||
            candidate.native_id != identity.native_id) {
            continue;
        }
        if (!remaining || candidate.generation > best) {
            best = candidate.generation;
            remaining = true;
        }
    }
    if (remaining) {
        newest->second = best;
    } else {
        newest_by_entity_.erase(newest);
    }
    return true;
}

size_t TombstoneTable::size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return by_identity_.size();
}

size_t TombstoneTable::capacity() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return capacity_;
}

bool TombstoneTable::full() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return by_identity_.size() + reserved_free_ >= capacity_;
}

uint64_t TombstoneTable::rejectedInserts() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return rejected_;
}

uint64_t TombstoneTable::invalidIdentityInserts() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return invalid_identity_;
}

uint64_t TombstoneTable::erased() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return erased_;
}

}  // namespace mooncake::tent::ub
