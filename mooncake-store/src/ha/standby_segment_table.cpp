#include "ha/standby_segment_table.h"

#include <algorithm>
#include <limits>
#include <utility>

#include <glog/logging.h>

namespace mooncake {

void StandbySegmentTable::Clear() {
    std::lock_guard<std::mutex> lock(mutex_);
    by_endpoint_.clear();
}

void StandbySegmentTable::OnMount(const StandbySegmentInfo& info,
                                  bool already_mounted) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = by_endpoint_.find(info.transport_endpoint);
    if (it == by_endpoint_.end()) {
        auto entry = std::make_unique<Entry>();
        entry->orphan.info = info;
        if (info.is_memory_segment) {
            entry->orphan.keepalive = std::make_shared<DummyBufferAllocator>(
                info.segment_name, info.transport_endpoint);
            entry->orphan.lifetime = SegmentLifetime::Standby(already_mounted);
        }
        by_endpoint_.emplace(info.transport_endpoint, std::move(entry));
        return;
    }
    // Re-mount: refresh the info, keep the keepalive, lifetime, ranges, and
    // charged bytes so buffers restored before stay alive and re-adoptable.
    Entry& entry = *it->second;
    entry.orphan.info = info;
    if (info.is_memory_segment) {
        entry.orphan.lifetime.SetServing(already_mounted);
    }
}

void StandbySegmentTable::OnUpdate(const StandbySegmentInfo& info) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = by_endpoint_.find(info.transport_endpoint);
    if (it == by_endpoint_.end()) {
        // An update for a segment we never saw mounted is treated as a mount;
        // the log is authoritative, not our prior view.
        auto entry = std::make_unique<Entry>();
        entry->orphan.info = info;
        if (info.is_memory_segment) {
            entry->orphan.keepalive = std::make_shared<DummyBufferAllocator>(
                info.segment_name, info.transport_endpoint);
            entry->orphan.lifetime = SegmentLifetime::Standby(false);
        }
        by_endpoint_.emplace(info.transport_endpoint, std::move(entry));
        return;
    }
    it->second->orphan.info = info;
}

void StandbySegmentTable::OnUnmount(const std::string& transport_endpoint) {
    std::lock_guard<std::mutex> lock(mutex_);
    by_endpoint_.erase(transport_endpoint);
}

StandbySegmentTable::Entry* StandbySegmentTable::FindByEndpoint(
    const std::string& endpoint) {
    auto it = by_endpoint_.find(endpoint);
    return it == by_endpoint_.end() ? nullptr : it->second.get();
}

const StandbySegmentTable::Entry* StandbySegmentTable::FindByEndpoint(
    const std::string& endpoint) const {
    auto it = by_endpoint_.find(endpoint);
    return it == by_endpoint_.end() ? nullptr : it->second.get();
}

std::optional<StandbySegmentTable::BindTarget> StandbySegmentTable::Lookup(
    const std::string& endpoint) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const Entry* entry = FindByEndpoint(endpoint);
    if (entry == nullptr || entry->orphan.keepalive == nullptr) {
        return std::nullopt;
    }
    return BindTarget{.keepalive = entry->orphan.keepalive,
                      .lifetime = entry->orphan.lifetime,
                      .capacity = entry->orphan.info.capacity};
}

bool StandbySegmentTable::ReserveRange(const std::string& endpoint,
                                       uintptr_t addr, uint64_t size,
                                       ReserveFailure* failure) {
    std::lock_guard<std::mutex> lock(mutex_);
    Entry* entry = FindByEndpoint(endpoint);
    if (entry == nullptr) {
        if (failure != nullptr) {
            failure->reason = "unknown_segment";
        }
        return false;
    }
    const uint64_t capacity = entry->orphan.info.capacity;
    if (failure != nullptr) {
        failure->charged_bytes = entry->orphan.charged_bytes;
        failure->capacity = capacity;
    }
    if (size == 0 ||
        addr > std::numeric_limits<uintptr_t>::max() - size) {
        if (failure != nullptr) {
            failure->reason = "invalid_range";
        }
        return false;
    }
    if (entry->orphan.charged_bytes > capacity ||
        size > capacity - entry->orphan.charged_bytes) {
        if (failure != nullptr) {
            failure->reason = "over_capacity";
        }
        return false;
    }
    const uintptr_t end = addr + size;
    auto next = entry->ranges.lower_bound(addr);
    const bool overlaps_next = next != entry->ranges.end() && end > next->first;
    const bool overlaps_prev =
        next != entry->ranges.begin() &&
        std::prev(next)->first + std::prev(next)->second > addr;
    if (overlaps_next || overlaps_prev) {
        if (failure != nullptr) {
            failure->reason = "overlap";
            const auto conflict = overlaps_prev ? std::prev(next) : next;
            failure->conflict_addr = conflict->first;
            failure->conflict_size = conflict->second;
        }
        return false;
    }
    entry->ranges.emplace(addr, size);
    entry->orphan.charged_bytes += size;
    return true;
}

bool StandbySegmentTable::ReleaseRange(const std::string& endpoint,
                                       uintptr_t addr, uint64_t size) {
    std::lock_guard<std::mutex> lock(mutex_);
    Entry* entry = FindByEndpoint(endpoint);
    if (entry == nullptr) {
        return false;
    }
    auto it = entry->ranges.find(addr);
    if (it == entry->ranges.end() || it->second != size) {
        return false;
    }
    if (entry->orphan.charged_bytes >= size) {
        entry->orphan.charged_bytes -= size;
    } else {
        entry->orphan.charged_bytes = 0;
    }
    entry->ranges.erase(it);
    return true;
}

void StandbySegmentTable::RecordReplica(const std::string& endpoint,
                                        const TenantId& tenant,
                                        const route::ObjectRef& ref,
                                        ReplicaID replica_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    Entry* entry = FindByEndpoint(endpoint);
    if (entry == nullptr) {
        return;
    }
    entry->orphan.replicas_by_tenant[tenant].push_back({ref, replica_id});
}

void StandbySegmentTable::ReleaseObject(const TenantId& tenant,
                                        const route::ObjectRef& ref,
                                        const ObjectMetadata& metadata) {
    std::lock_guard<std::mutex> lock(mutex_);
    for (const Replica& replica : metadata.GetAllReplicas()) {
        if (!replica.is_live_memory_replica()) {
            continue;
        }
        const auto& buffer =
            replica.get_descriptor().get_memory_descriptor().buffer_descriptor;
        Entry* entry = FindByEndpoint(buffer.transport_endpoint_);
        if (entry == nullptr) {
            continue;
        }
        auto range = entry->ranges.find(buffer.buffer_address_);
        if (range != entry->ranges.end() && range->second == buffer.size_) {
            if (entry->orphan.charged_bytes >= range->second) {
                entry->orphan.charged_bytes -= range->second;
            } else {
                entry->orphan.charged_bytes = 0;
            }
            entry->ranges.erase(range);
        }
        auto tenant_it = entry->orphan.replicas_by_tenant.find(tenant);
        if (tenant_it != entry->orphan.replicas_by_tenant.end()) {
            auto& replicas = tenant_it->second;
            std::erase_if(replicas, [&](const OrphanedReplica& orphaned) {
                return orphaned.object.key == ref.key &&
                       orphaned.replica_id == replica.id();
            });
            if (replicas.empty()) {
                entry->orphan.replicas_by_tenant.erase(tenant_it);
            }
        }
    }
}

std::vector<StandbySegmentInfo> StandbySegmentTable::SnapshotSegments() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<StandbySegmentInfo> segments;
    segments.reserve(by_endpoint_.size());
    for (const auto& [endpoint, entry] : by_endpoint_) {
        segments.push_back(entry->orphan.info);
    }
    return segments;
}

std::vector<OrphanedSegment> StandbySegmentTable::AdoptOrphans() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<OrphanedSegment> orphans;
    orphans.reserve(by_endpoint_.size());
    for (auto& [endpoint, entry] : by_endpoint_) {
        orphans.push_back(std::move(entry->orphan));
    }
    by_endpoint_.clear();
    return orphans;
}

bool StandbySegmentTable::empty() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return by_endpoint_.empty();
}

}  // namespace mooncake
