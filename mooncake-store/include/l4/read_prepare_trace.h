// Copyright (c) 2026 Hygon Information Technology Co., Ltd.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <iosfwd>

#include "l4/read_metric.h"
#include "runtime_log_config.h"

namespace mooncake {
class PyClient;

namespace l4 {

// The adapter and the synchronous range read run on the same thread. Only
// instrument the C++ preparation, after any Python argument conversions.
class ScopedReadPrepareTrace {
   public:
    explicit ScopedReadPrepareTrace(ReadPrepareMode mode,
                                    const PyClient* client = nullptr) noexcept;
    ~ScopedReadPrepareTrace() {
        if (enabled_) Leave();
    }
    ScopedReadPrepareTrace(const ScopedReadPrepareTrace&) = delete;
    ScopedReadPrepareTrace& operator=(const ScopedReadPrepareTrace&) = delete;

    static void Observe(ReadMetric& metric, ReadMetric::Clock::time_point start,
                        ReadMetric::Clock::time_point end) noexcept;
    struct Fields {
        std::chrono::steady_clock::time_point range_start;
    };
    friend std::ostream& operator<<(std::ostream& out, Fields fields);

   private:
    // Keep TLS in the Store library, shared with the Python extension.
    void Leave() noexcept;

    const bool enabled_;
    const ReadPrepareMode mode_;
    const ScopedReadPrepareTrace* previous_;
    std::chrono::steady_clock::time_point start_;
};

}  // namespace l4
}  // namespace mooncake
