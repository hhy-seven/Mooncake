#include "ha/standby_segment_table.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <string>

namespace mooncake::test {
namespace {

StandbySegmentInfo MakeMemorySegment(const std::string& endpoint,
                                     uint64_t capacity) {
    StandbySegmentInfo info;
    info.segment_name = "seg-" + endpoint;
    info.transport_endpoint = endpoint;
    info.capacity = capacity;
    info.is_memory_segment = true;
    return info;
}

}  // namespace

TEST(StandbySegmentTableTest, ReserveRangeRejectsOverlapWithDiagnostics) {
    StandbySegmentTable table;
    table.OnMount(MakeMemorySegment("ep", 1 << 20), /*already_mounted=*/false);
    ASSERT_TRUE(table.ReserveRange("ep", 0x1000, 0x100));

    StandbySegmentTable::ReserveFailure failure;
    EXPECT_FALSE(table.ReserveRange("ep", 0x1080, 0x40, &failure));
    EXPECT_STREQ("overlap", failure.reason);
    ASSERT_TRUE(failure.conflict_addr.has_value());
    EXPECT_EQ(static_cast<uintptr_t>(0x1000), *failure.conflict_addr);
    ASSERT_TRUE(failure.conflict_size.has_value());
    EXPECT_EQ(static_cast<uint64_t>(0x100), *failure.conflict_size);
    EXPECT_EQ(static_cast<uint64_t>(0x100), failure.charged_bytes);
    EXPECT_EQ(static_cast<uint64_t>(1) << 20, failure.capacity);
}

TEST(StandbySegmentTableTest, ReserveRangeRejectsCapacityOverflow) {
    StandbySegmentTable table;
    table.OnMount(MakeMemorySegment("ep", 0x200), /*already_mounted=*/false);
    ASSERT_TRUE(table.ReserveRange("ep", 0x1000, 0x200));

    StandbySegmentTable::ReserveFailure failure;
    EXPECT_FALSE(table.ReserveRange("ep", 0x1200, 1, &failure));
    EXPECT_STREQ("over_capacity", failure.reason);
    EXPECT_EQ(static_cast<uint64_t>(0x200), failure.charged_bytes);
    EXPECT_EQ(static_cast<uint64_t>(0x200), failure.capacity);
}

TEST(StandbySegmentTableTest, ReserveRangeRejectsUnknownSegment) {
    StandbySegmentTable table;
    StandbySegmentTable::ReserveFailure failure;
    EXPECT_FALSE(table.ReserveRange("missing", 0x1000, 0x100, &failure));
    EXPECT_STREQ("unknown_segment", failure.reason);
}

TEST(StandbySegmentTableTest, ReleaseRangeRollsBackAndAllowsReuse) {
    StandbySegmentTable table;
    table.OnMount(MakeMemorySegment("ep", 1 << 20), /*already_mounted=*/false);
    ASSERT_TRUE(table.ReserveRange("ep", 0x1000, 0x100));

    // Undo the reservation (the rollback path ReplayPublish uses when it
    // abandons a publication).
    EXPECT_TRUE(table.ReleaseRange("ep", 0x1000, 0x100));
    // A second release of the same range is a no-op miss.
    EXPECT_FALSE(table.ReleaseRange("ep", 0x1000, 0x100));
    // The range is free again.
    EXPECT_TRUE(table.ReserveRange("ep", 0x1000, 0x100));
    // A mismatched size does not release the reservation.
    EXPECT_FALSE(table.ReleaseRange("ep", 0x1000, 0x80));
}

}  // namespace mooncake::test
