// Copyright (c) 2026 Hygon Information Technology Co., Ltd.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <iosfwd>

#include "runtime_log_config.h"

namespace mooncake::l4 {

enum class ReadPrepareMode { kCast, kExpand, kBuild, kBuildAll, kRefresh };

// The adapter and the synchronous range read run on the same thread. Only
// instrument the C++ preparation, after any Python argument conversions.
class ScopedReadPrepareTrace {
   public:
    explicit ScopedReadPrepareTrace(ReadPrepareMode mode,
                                    bool reuse_ranges = false)
        : enabled_(GetDfsReadTraceEnabled()) {
        if (enabled_) Enter(mode, reuse_ranges);
    }
    ~ScopedReadPrepareTrace() {
        if (enabled_) Leave();
    }
    ScopedReadPrepareTrace(const ScopedReadPrepareTrace&) = delete;
    ScopedReadPrepareTrace& operator=(const ScopedReadPrepareTrace&) = delete;

    struct Fields {
        std::chrono::steady_clock::time_point range_start;
    };
    friend std::ostream& operator<<(std::ostream& out, Fields fields);

   private:
    // Keep TLS in the Store library, shared with the Python extension.
    void Enter(ReadPrepareMode mode, bool reuse_ranges);
    void Leave();

    const bool enabled_;
    ReadPrepareMode mode_;
    bool reuse_ranges_;
    const ScopedReadPrepareTrace* previous_;
    std::chrono::steady_clock::time_point start_;
};

}  // namespace mooncake::l4
