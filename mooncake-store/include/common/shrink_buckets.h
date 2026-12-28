#pragma once

#include <algorithm>
#include <cstddef>

namespace mooncake {

// std::unordered_map/set never shrink their bucket array on erase, so a
// container that once held millions of entries keeps its high-water bucket
// memory (8 bytes per bucket) forever. ShrinkBucketsIfSparse rehashes a
// container down to roughly twice its live size once the bucket array is
// both large enough to matter and less than a quarter full. The bucket
// floor avoids rehash churn on small containers; the 2x headroom keeps a
// freshly shrunk container from growing again right away.
//
// `bucket_floor` is the bucket count reserved up front for the container
// (see ComputeStripeBucketFloor). When positive, the container is never
// shrunk below it and a container already at or below it is left alone. A
// zero floor keeps every branch identical to the original behavior.
// Rehashing invalidates iterators: callers must hold the lock guarding the
// container and must not be iterating it.
inline constexpr size_t kShrinkMinBucketCount = 1024;

template <typename UnorderedContainer>
void ShrinkBucketsIfSparse(UnorderedContainer& container,
                           size_t bucket_floor = 0) {
    if (container.bucket_count() <=
        std::max(kShrinkMinBucketCount, bucket_floor)) {
        return;
    }
    if (container.size() >= container.bucket_count() / 4) return;
    size_t target = container.size() * 2;
    if (bucket_floor > 0) target = std::max(target, bucket_floor);
    container.rehash(target);
}

}  // namespace mooncake
