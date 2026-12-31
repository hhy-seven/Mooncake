#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "allocator.h"
#include "ha/orphaned_segments.h"
#include "metadata/object_route.h"
#include "metadata_store.h"
#include "replica.h"
#include "tenant_id.h"

namespace mooncake {

// Segments a standby knows about while replaying the OpLog directly into its
// MasterService index.
//
// A promoted leader normally rebuilds this state from a snapshot inside
// RestoreFromStandbyStateCore, using a handful of transient locals
// (bounded_memory_ranges, restored_accounted_memory_bytes, orphans). A
// replaying standby instead maintains the same state incrementally as
// SEGMENT_MOUNT/UNMOUNT/UPDATE and object publications arrive, so promotion is
// a mode switch rather than a rebuild. This table owns:
//   - the placeholder allocator and segment lifetime every restored memory
//     buffer binds to,
//   - the ordered [address, size) ranges of live memory replicas per segment,
//     so overlap and capacity are detected as the log is applied, and
//   - which object holds each live memory replica, so a remount can re-adopt
//     it without walking the whole index.
//
// Callers are the single replication/applier thread; the mutex only keeps the
// table safe against metrics/snapshot readers.
class StandbySegmentTable {
   public:
    StandbySegmentTable() = default;
    StandbySegmentTable(const StandbySegmentTable&) = delete;
    StandbySegmentTable& operator=(const StandbySegmentTable&) = delete;

    // What a restored memory buffer binds to: the placeholder allocator, the
    // segment lifetime, and the segment capacity for accounting.
    struct BindTarget {
        std::shared_ptr<BufferAllocatorBase> keepalive;
        SegmentLifetime lifetime;
        uint64_t capacity{0};
    };

    // Drop every segment and range. Used before seeding a baseline.
    void Clear();

    // Register or refresh a segment from SEGMENT_MOUNT (or a baseline load).
    // Only memory segments get a keepalive; non-memory segments are recorded
    // for snapshots but never bind replicas.
    void OnMount(const StandbySegmentInfo& info, bool already_mounted);

    // Refresh a segment's capacity/metadata (SEGMENT_UPDATE) without dropping
    // its ranges or keepalive.
    void OnUpdate(const StandbySegmentInfo& info);

    // Forget a segment (SEGMENT_UNMOUNT).
    void OnUnmount(const std::string& transport_endpoint);

    // The keepalive/lifetime for a memory replica on `endpoint`, or nullopt
    // when the segment is unknown (a replica on an unloaded segment).
    std::optional<BindTarget> Lookup(const std::string& endpoint) const;

    // Reserve [addr, addr + size) on `endpoint` and charge it against the
    // segment capacity. Returns false on zero size, address overflow, capacity
    // overflow, or overlap with an already-reserved live range. A false result
    // is not a corrupt log: the caller drops the replica and rolls back the
    // publication, so one bad replica cannot stop OpLog replication.
    struct ReserveFailure {
        uint64_t charged_bytes{0};
        uint64_t capacity{0};
        const char* reason{"unknown_segment"};
        std::optional<uintptr_t> conflict_addr;
        std::optional<uint64_t> conflict_size;
    };
    bool ReserveRange(const std::string& endpoint, uintptr_t addr, uint64_t size,
                      ReserveFailure* failure = nullptr);

    // Release one exact reservation (addr, size) on `endpoint`, undoing a
    // successful ReserveRange. Used to roll back reservations when a
    // publication is abandoned. Returns false when no matching range exists.
    bool ReleaseRange(const std::string& endpoint, uintptr_t addr,
                      uint64_t size);

    // Record that `ref` holds memory `replica_id` on `endpoint` so a remount
    // re-adopts it. No-op when the segment is unknown.
    void RecordReplica(const std::string& endpoint, const TenantId& tenant,
                       const route::ObjectRef& ref, ReplicaID replica_id);

    // Release every live memory replica `ref` holds: free their ranges and
    // charged bytes and drop them from the segment's replica list. Safe to
    // call for an object with no memory replicas.
    void ReleaseObject(const TenantId& tenant, const route::ObjectRef& ref,
                       const ObjectMetadata& metadata);

    // Every known segment's info (memory and non-memory).
    std::vector<StandbySegmentInfo> SnapshotSegments() const;

    // Move out the per-segment orphan state for orphaned_segments_.Reset at
    // promotion, preserving charged_bytes and replicas_by_tenant.
    std::vector<OrphanedSegment> AdoptOrphans();

    bool empty() const;

   private:
    struct Entry {
        OrphanedSegment orphan;
        // Allocated [addr, size) ranges of live memory replicas on this
        // segment, ordered for O(log n) overlap detection.
        std::map<uintptr_t, uint64_t> ranges;
    };

    Entry* FindByEndpoint(const std::string& endpoint);
    const Entry* FindByEndpoint(const std::string& endpoint) const;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::unique_ptr<Entry>> by_endpoint_;
};

}  // namespace mooncake
