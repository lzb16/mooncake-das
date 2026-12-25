#pragma once

#include <atomic>
#include <cstddef>
#include <string>
#include <string_view>

#include "lease.h"

namespace mooncake {

// The group name and deadline have the same lifetime, including when a
// reader of the eviction index still holds an old group incarnation.
struct NamedGroupLease : Lease {
    explicit NamedGroupLease(std::string_view name) : group_id(name) {}
    const std::string group_id;
    std::atomic<uint64_t> membership_version{0};
    // Keys with at least one replica on each tier. A dual-replica key
    // contributes once to each counter, regardless of replica status.
    std::atomic<size_t> memory_members{0};
    std::atomic<size_t> dfs_members{0};
};

}  // namespace mooncake
