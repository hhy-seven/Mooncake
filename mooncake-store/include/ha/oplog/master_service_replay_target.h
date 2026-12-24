#pragma once

#include <string>
#include <vector>

#include "ha/oplog/oplog_applier.h"
#include "ha/standby_metadata_store.h"
#include "metadata_store.h"

namespace mooncake {

class MasterService;

// Applies OpLog entries directly into a MasterService index running in replay
// mode: no workers, writer, metrics, or RPC. Promotion flips that same
// instance to serving, so there is no StandbyObjectMetadata -> Replica rebuild.
//
// Weight metadata, leases, and operations live outside the object index, so
// they still go to a local StandbyMetadataStore.
class MasterServiceReplayTarget final : public OpLogApplyTarget {
   public:
    explicit MasterServiceReplayTarget(MasterService* service);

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

   private:
    MasterService* service_;
    StandbyMetadataStore weight_store_;
};

}  // namespace mooncake
