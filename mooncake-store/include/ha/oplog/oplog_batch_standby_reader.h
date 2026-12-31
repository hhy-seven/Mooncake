#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

#include "ha/oplog/oplog_batch_storage.h"
#include "types.h"

namespace mooncake {

class HaKvBackend;
class OpLogApplier;

enum class OpLogBatchStandbyPollDisposition {
    OK,
    RETRYABLE,
    REBOOTSTRAP_REQUIRED,
    FATAL,
};

struct OpLogBatchStandbyPollResult {
    OpLogBatchStandbyPollDisposition disposition{
        OpLogBatchStandbyPollDisposition::OK};
    ErrorCode error{ErrorCode::OK};
    bool durable_prefix_present{false};
    size_t applied_entries{0};
    // Complete batches processed in this poll, including before a later error.
    size_t applied_batches{0};
    DurablePrefix durable_prefix{};
    uint64_t compaction_floor{0};
    // True when the poll stopped early because the caller's deadline elapsed.
    // Applied progress is kept; an unfinished batch is not advanced, so the
    // next poll re-reads it and skips already-applied entries.
    bool deadline_reached{false};
};

class OpLogBatchStandbyReader {
   public:
    OpLogBatchStandbyReader(std::string cluster_id, HaKvBackend& backend,
                            OpLogApplier& applier);

    // `max_batches` bounds the work per poll; `deadline` (optional) bounds the
    // wall-clock time. When the deadline elapses the poll returns early with
    // `deadline_reached=true` and keeps the applied prefix for the next call.
    OpLogBatchStandbyPollResult PollOnce(
        size_t max_batches = 1024,
        std::optional<std::chrono::steady_clock::time_point> deadline =
            std::nullopt);
    // Seed the reader after a materialized snapshot. The next poll starts at
    // cursor.batch_id + 1 and validates the complete suffix.
    ErrorCode SetBaselineCursor(const DurablePrefix& cursor);
    ErrorCode ReadProducerView(ViewVersionId& producer_view_version) const {
        return storage_.ReadProducerView(producer_view_version);
    }
    std::optional<DurablePrefix> GetLastAppliedDurablePrefix() const {
        return last_applied_durable_prefix_;
    }
    // Cursor of the last fully applied batch, including while the reader is
    // still catching up (GetLastAppliedDurablePrefix only advances once the
    // durable prefix is reached). Used to preserve replication progress across
    // a fatal poll failure.
    std::optional<DurablePrefix> GetAppliedBatchCursor() const {
        if (last_applied_batch_id_ == 0 && !last_scanned_batch_last_seq_) {
            return std::nullopt;
        }
        return DurablePrefix{
            .batch_id = last_applied_batch_id_,
            .last_seq = last_scanned_batch_last_seq_.value_or(0)};
    }

   private:
    OpLogBatchStandbyPollResult PollBatches(
        size_t max_batches, uint64_t floor,
        std::optional<std::chrono::steady_clock::time_point> deadline =
            std::nullopt);
    OpLogBatchStorage storage_;
    OpLogApplier& applier_;
    bool batch_format_seen_{false};
    std::optional<DurablePrefix> last_observed_prefix_;
    std::optional<DurablePrefix> last_applied_durable_prefix_;
    std::optional<uint64_t> last_scanned_batch_last_seq_;
    uint64_t last_applied_batch_id_{0};
    bool require_complete_history_{false};
};

}  // namespace mooncake
