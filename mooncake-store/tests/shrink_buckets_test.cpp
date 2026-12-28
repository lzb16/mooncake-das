#include "common/dfs_hash_stripe_count.h"
#include "common/shrink_buckets.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <vector>

namespace mooncake::test {
namespace {

using Map = std::unordered_map<int, int>;

Map Filled(size_t count, size_t reserve_buckets) {
    Map map;
    if (reserve_buckets > 0) map.rehash(reserve_buckets);
    for (size_t i = 0; i < count; ++i) {
        map.emplace(static_cast<int>(i), static_cast<int>(i));
    }
    return map;
}

TEST(ComputeStripeBucketFloorTest, ZeroExpectedKeysOrStripesReservesNothing) {
    EXPECT_EQ(ComputeStripeBucketFloor(0, 1024), 0u);
    EXPECT_EQ(ComputeStripeBucketFloor(1000, 0), 0u);
}

TEST(ComputeStripeBucketFloorTest, LessThanOneKeyPerStripeReservesNothing) {
    EXPECT_EQ(ComputeStripeBucketFloor(100, 1024), 0u);
}

TEST(ComputeStripeBucketFloorTest, AddsSixSigmaToTheMean) {
    // One key per stripe on average: 1 + 6 * sqrt(1).
    EXPECT_EQ(ComputeStripeBucketFloor(1024, 1024), 7u);
    // Two hundred million keys over 32768 stripes: mean 6103.5, sigma 78.1.
    EXPECT_EQ(ComputeStripeBucketFloor(200000000, 32768), 6573u);
}

TEST(ShrinkBucketsIfSparseTest, ZeroFloorShrinksASparseMapToTwiceItsSize) {
    // The LeaseEvictionIndex path: a map that once held many entries shrinks
    // below kShrinkMinBucketCount when fewer than half that many remain.
    Map map = Filled(100, 8192);
    ASSERT_GT(map.bucket_count(), kShrinkMinBucketCount);
    ShrinkBucketsIfSparse(map);
    EXPECT_GE(map.bucket_count(), 200u);
    EXPECT_LT(map.bucket_count(), kShrinkMinBucketCount);
}

TEST(ShrinkBucketsIfSparseTest, ZeroFloorLeavesADenseOrSmallMapAlone) {
    Map dense = Filled(3000, 8192);
    const size_t dense_buckets = dense.bucket_count();
    ASSERT_LT(dense.size(), dense_buckets);
    ASSERT_GE(dense.size(), dense_buckets / 4);
    ShrinkBucketsIfSparse(dense);
    EXPECT_EQ(dense.bucket_count(), dense_buckets);

    Map small = Filled(1, 512);
    const size_t small_buckets = small.bucket_count();
    ShrinkBucketsIfSparse(small);
    EXPECT_EQ(small.bucket_count(), small_buckets);
}

TEST(ShrinkBucketsIfSparseTest, FloorKeepsAShrinkingMapAboveTheFloor) {
    Map map = Filled(20000, 0);
    ASSERT_GT(map.bucket_count(), 5000u);
    for (int key = 1; key < 20000; ++key) {
        map.erase(key);
    }
    ASSERT_EQ(map.size(), 1u);
    ShrinkBucketsIfSparse(map, 5000);
    EXPECT_GE(map.bucket_count(), 5000u);
    EXPECT_EQ(map.at(0), 0);
}

TEST(ShrinkBucketsIfSparseTest, FloorShrinksDownToJustAboveTheFloor) {
    Map map = Filled(100, 8192);
    const size_t high_water = map.bucket_count();
    ASSERT_GT(high_water, 5000u);
    ShrinkBucketsIfSparse(map, 5000);
    EXPECT_GE(map.bucket_count(), 5000u);
    EXPECT_LT(map.bucket_count(), high_water);
}

TEST(ShrinkBucketsIfSparseTest, MapAtItsFloorIsNotRehashed) {
    Map map = Filled(0, 5000);
    const size_t floor = map.bucket_count();
    ASSERT_GE(floor, 5000u);
    map.emplace(1, 1);
    ShrinkBucketsIfSparse(map, floor);
    EXPECT_EQ(map.bucket_count(), floor);
}

}  // namespace
}  // namespace mooncake::test
