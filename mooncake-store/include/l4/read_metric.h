// Copyright (c) 2026 Hygon Information Technology Co., Ltd.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <string>

namespace mooncake::l4 {

// One slot per valid label combination. Direct C++ calls have no adapter.
enum class ReadPrepareMode {
    kCast,
    kExpand,
    kBuild,
    kBuildReuse,
    kBuildAll,
    kRefresh,
    kNone
};

class ReadMetric {
   public:
    using Clock = std::chrono::steady_clock;
    struct Scatter {
        uint64_t device_ranges, device_ops, ext_batches;
        bool has_host_copies, dfs_success, scatter_success;
        Clock::time_point io_done, plan_done, submit_done, sync_done, end;
    };

    explicit ReadMetric(const std::map<std::string, std::string>& labels = {});
    void ObserveRange(ReadPrepareMode mode, Clock::duration prepare,
                      Clock::duration read) noexcept;
    void ObservePrefetch(uint64_t requests) noexcept;
    void ObserveScatter(const Scatter& sample) noexcept;
    void serialize(std::string& out) const;

   private:
    // One disjoint bin per observation. Prefix sums and labels are built only
    // when scraped. The final bin is overflow (+Inf), not a separate count.
    template <size_t N>
    struct Histogram {
        std::array<std::atomic<uint64_t>, N + 1> bins{};
        std::atomic<uint64_t> sum{0};
    };
    struct ScatterMetrics {
        Histogram<18> total;
        std::array<Histogram<22>, 4> stages;
        std::atomic<uint64_t> ranges{0}, operations{0}, batches{0};
    };

    static constexpr size_t kAdapters =
        static_cast<size_t>(ReadPrepareMode::kNone);
    std::array<Histogram<16>, kAdapters> prepare_;
    std::array<Histogram<18>, kAdapters + 1> read_;
    Histogram<11> prefetch_;
    std::array<ScatterMetrics, 6> scatter_;  // two targets x three outcomes
    std::string static_labels_;
};

}  // namespace mooncake::l4
