#include "ha/oplog/master_service_replay_target.h"

#include <utility>

#include <glog/logging.h>

#include "master_service.h"

namespace mooncake {

MasterServiceReplayTarget::MasterServiceReplayTarget(MasterService* service)
    : service_(service) {
    if (service_ == nullptr) {
        LOG(FATAL) << "MasterServiceReplayTarget: service cannot be null";
    }
}

bool MasterServiceReplayTarget::PutMetadata(
    const std::string& tenant_id, const std::string& key,
    const StandbyObjectMetadata& metadata) {
    auto result = service_->ReplayPublish(TenantId(tenant_id), key,
                                          ToMetadataPayload(metadata));
    if (!result.has_value()) {
        LOG(ERROR) << "MasterServiceReplayTarget: ReplayPublish failed, "
                   << "tenant=" << tenant_id << ", key=" << key
                   << ", error=" << static_cast<int>(result.error());
        return false;
    }
    return true;
}

bool MasterServiceReplayTarget::Remove(const std::string& tenant_id,
                                       const std::string& key) {
    auto result = service_->ReplayErase(TenantId(tenant_id), key);
    return result.has_value();
}

void MasterServiceReplayTarget::OnSegmentMount(
    const StandbySegmentInfo& info) {
    (void)service_->ReplaySegmentMount(info);
}

void MasterServiceReplayTarget::OnSegmentUpdate(
    const StandbySegmentInfo& info) {
    (void)service_->ReplaySegmentUpdate(info);
}

void MasterServiceReplayTarget::OnSegmentUnmount(
    const std::string& transport_endpoint) {
    service_->ReplaySegmentUnmount(transport_endpoint);
}

std::vector<StandbySegmentInfo> MasterServiceReplayTarget::SnapshotSegments()
    const {
    return service_->ReplaySnapshotSegments();
}

void MasterServiceReplayTarget::LoadSegments(
    const std::vector<StandbySegmentInfo>& segments) {
    (void)service_->ReplayLoadSegments(segments);
}

MetadataStore& MasterServiceReplayTarget::weight_metadata_store() {
    return weight_store_;
}

}  // namespace mooncake
