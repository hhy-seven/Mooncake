#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

#include "ha/oplog/oplog_types.h"
#include "metadata_store.h"

namespace mooncake {

class MasterService;

/**
 * @brief Sink an OpLog entry is applied into.
 *
 * The legacy path applies into a StandbyMetadataStore (a shallow
 * tenant -> key -> StandbyObjectMetadata map). The standby-replay path applies
 * directly into a MasterService index, so promotion is a mode switch rather
 * than a rebuild. Both receive the same operations; the applier owns ordering,
 * checksum, and validation and delegates only the state mutation here.
 */
class OpLogApplyTarget {
   public:
    virtual ~OpLogApplyTarget() = default;

    // Replace the key's metadata (upsert), or delete it. Return false on
    // failure.
    virtual bool PutMetadata(const std::string& tenant_id,
                             const std::string& key,
                             const StandbyObjectMetadata& metadata) = 0;
    virtual bool Remove(const std::string& tenant_id,
                        const std::string& key) = 0;

    // Segment lifecycle events.
    virtual void OnSegmentMount(const StandbySegmentInfo& info) = 0;
    virtual void OnSegmentUpdate(const StandbySegmentInfo& info) = 0;
    virtual void OnSegmentUnmount(const std::string& transport_endpoint) = 0;
    virtual std::vector<StandbySegmentInfo> SnapshotSegments() const = 0;
    virtual void LoadSegments(
        const std::vector<StandbySegmentInfo>& segments) = 0;

    // Weight metadata, leases, and operations live outside the object index
    // in both targets, so they keep using a MetadataStore.
    virtual MetadataStore& weight_metadata_store() = 0;
};

/**
 * @brief Applies into a StandbyMetadataStore (the legacy standby path).
 *
 * Segment events are kept in a StandbySegmentRegistry so promotion can rebuild
 * the segment view.
 */
class StandbyMetadataStoreTarget final : public OpLogApplyTarget {
   public:
    explicit StandbyMetadataStoreTarget(MetadataStore* metadata_store);

    bool PutMetadata(const std::string& tenant_id, const std::string& key,
                     const StandbyObjectMetadata& metadata) override;
    bool Remove(const std::string& tenant_id,
                const std::string& key) override;

    void OnSegmentMount(const StandbySegmentInfo& info) override;
    void OnSegmentUpdate(const StandbySegmentInfo& info) override;
    void OnSegmentUnmount(const std::string& transport_endpoint) override;
    std::vector<StandbySegmentInfo> SnapshotSegments() const override;
    void LoadSegments(const std::vector<StandbySegmentInfo>& segments) override;

    MetadataStore& weight_metadata_store() override;

    const StandbySegmentRegistry& segment_registry() const {
        return segment_registry_;
    }

   private:
    MetadataStore* metadata_store_;
    StandbySegmentRegistry segment_registry_;
};

/**
 * @brief Applies OpLog entries to Standby metadata with ordering guarantee.
 *
 * Applies into an OpLogApplyTarget, ensuring global ordering and checksum
 * validity before delegating the state mutation.
 */
class OpLogApplier {
   public:
    /**
     * @brief Constructor over a target.
     * @param target Sink to apply entries into
     * @param cluster_id Cluster ID (for validation only)
     */
    explicit OpLogApplier(std::unique_ptr<OpLogApplyTarget> target,
                          const std::string& cluster_id = std::string());

    /**
     * @brief Constructor over a MetadataStore (legacy standby path).
     * @param metadata_store Metadata store to apply changes to
     * @param cluster_id Cluster ID (for validation only)
     */
    explicit OpLogApplier(MetadataStore* metadata_store,
                          const std::string& cluster_id = std::string());

    ~OpLogApplier() = default;

    /**
     * @brief Apply a single OpLog entry (with ordering checks)
     * @param entry OpLog entry to apply
     * @return true on success, false on failure or ordering violation
     */
    bool ApplyOpLogEntry(const OpLogEntry& entry);

    /**
     * @brief Apply multiple OpLog entries
     * @param entries OpLog entries to apply
     * @return Number of successfully applied entries
     */
    size_t ApplyOpLogEntries(const std::vector<OpLogEntry>& entries);

    /**
     * @brief Get the expected global sequence ID
     * @return Expected global sequence ID
     */
    uint64_t GetExpectedSequenceId() const;

    /**
     * @brief Recover from a given sequence ID
     * @param last_applied_sequence_id Last applied sequence ID
     */
    void Recover(uint64_t last_applied_sequence_id);

    // Segment view, delegated to the target.
    std::vector<StandbySegmentInfo> SnapshotSegments() const;
    void LoadSegments(const std::vector<StandbySegmentInfo>& segments);

    OpLogApplyTarget& target() { return *target_; }

   private:
   /**
     * @brief Apply PUT_END operation
     * @param entry OpLog entry
     */
    bool ApplyPutEnd(const OpLogEntry& entry);

    /**
     * @brief Apply PUT_REVOKE operation
     * @param entry OpLog entry
     */
    void ApplyPutRevoke(const OpLogEntry& entry);

    /**
     * @brief Apply REMOVE operation
     * @param entry OpLog entry
     */
    void ApplyRemove(const OpLogEntry& entry);

    void ApplySegmentMount(const OpLogEntry& entry);
    void ApplySegmentUnmount(const OpLogEntry& entry);
    void ApplySegmentUpdate(const OpLogEntry& entry);

    bool ApplyWeightMetadataUpsert(const OpLogEntry& entry);
    bool ApplyWeightMetadataDelete(const OpLogEntry& entry);
    bool ApplyWeightLeaseUpsert(const OpLogEntry& entry);
    bool ApplyWeightLeaseDelete(const OpLogEntry& entry);

    std::unique_ptr<OpLogApplyTarget> target_;

    std::string cluster_id_;

    // Next expected global sequence_id. Read frequently from monitoring thread,
    // updated by watch/apply thread. Use atomic to avoid data races.
    std::atomic<uint64_t> expected_sequence_id_{1};
};

}  // namespace mooncake
