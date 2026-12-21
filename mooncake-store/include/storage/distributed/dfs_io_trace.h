#pragma once

#include <cstdlib>

#include "bool_parser.h"

namespace mooncake {

// Opt-in client-side diagnostics for positional DFS I/O and retry decisions.
inline bool DfsIoTraceEnabled() {
    static const bool enabled = [] {
        const char* value = std::getenv("MC_STORE_DFS_IO_TRACE");
        return value != nullptr && TryParseBool(value).value_or(false);
    }();
    return enabled;
}

// Diagnose one eligible direct-read EFAULT when tracing, unless overridden.
inline bool DfsDioCompareEnabled() {
    static const bool enabled = [] {
        const char* value = std::getenv("MC_STORE_DFS_DIO_COMPARE");
        return value == nullptr ? DfsIoTraceEnabled()
                                : TryParseBool(value).value_or(false);
    }();
    return enabled;
}

}  // namespace mooncake
