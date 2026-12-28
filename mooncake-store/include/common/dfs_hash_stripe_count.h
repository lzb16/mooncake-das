#pragma once

#include <cmath>
#include <cstddef>
#include <cstdint>

#ifndef MOONCAKE_DEFAULT_DFS_HASH_STRIPE_COUNT
#define MOONCAKE_DEFAULT_DFS_HASH_STRIPE_COUNT 1024
#endif

namespace mooncake {

inline constexpr std::size_t kDefaultDfsHashStripeCount =
    MOONCAKE_DEFAULT_DFS_HASH_STRIPE_COUNT;

// Bucket count to reserve in every one of `stripe_count` hash stripes so that
// a table holding up to `expected_keys` keys never rehashes. Keys spread over
// the stripes binomially, so a stripe holds expected_keys / stripe_count keys
// on average with a standard deviation of about the square root of that; the
// 6-sigma margin keeps the heaviest stripe of a large table under the floor.
// Returns 0 when nothing is to be reserved.
inline std::size_t ComputeStripeBucketFloor(std::uint64_t expected_keys,
                                            std::size_t stripe_count) {
    if (expected_keys == 0 || stripe_count == 0) return 0;
    const double mean = static_cast<double>(expected_keys) /
                        static_cast<double>(stripe_count);
    if (mean < 1.0) return 0;
    return static_cast<std::size_t>(std::ceil(mean + 6.0 * std::sqrt(mean)));
}

}  // namespace mooncake
