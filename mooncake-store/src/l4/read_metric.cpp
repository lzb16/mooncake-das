// Copyright (c) 2026 Hygon Information Technology Co., Ltd.
// SPDX-License-Identifier: Apache-2.0

#include "l4/read_metric.h"

#include <algorithm>
#include <iterator>
#include <limits>
#include <string_view>

namespace mooncake::l4 {
namespace {

constexpr uint64_t kSecond = 1000000000;

template <size_t N>
constexpr auto NanosecondBounds(std::array<uint64_t, N> us) {
    for (auto& bound : us) bound *= 1000;
    return us;
}

constexpr auto kPrepare = NanosecondBounds<16>(
    {1, 2, 5, 10, 20, 30, 50, 75, 100, 150, 200, 300, 500, 1000, 2000, 5000});
constexpr auto kRead = NanosecondBounds<18>(
    {50, 100, 250, 500, 1000, 2000, 5000, 10000, 20000, 50000, 100000, 200000,
     500000, 1000000, 2000000, 5000000, 10000000, 20000000});
constexpr auto kScatter = NanosecondBounds<18>(
    {50, 100, 250, 500, 1000, 2000, 3000, 4000, 5000, 6000, 8000, 10000, 15000,
     20000, 50000, 100000, 500000, 1000000});
constexpr auto kStage = NanosecondBounds<22>(
    {1,     5,     10,    25,     50,     100,    200,  300,
     500,   750,   1000,  2000,   3000,   4000,   5000, 8000,
     10000, 20000, 50000, 100000, 500000, 1000000});
constexpr std::array<uint64_t, 11> kRequests{1,  2,  3,  4,  6, 8,
                                             12, 16, 24, 32, 64};

uint64_t Nanoseconds(ReadMetric::Clock::duration d) noexcept {
    return d > ReadMetric::Clock::duration::zero()
               ? std::chrono::duration_cast<std::chrono::nanoseconds>(d).count()
               : 0;
}

// A wrapped counter would look like a process restart to Prometheus. Clamp
// both individual slots and the cumulative count computed during a scrape.
uint64_t Saturate(uint64_t current, uint64_t delta) noexcept {
    constexpr auto max = std::numeric_limits<uint64_t>::max();
    return delta > max - current ? max : current + delta;
}

void Add(std::atomic<uint64_t>& slot, uint64_t delta) noexcept {
    if (!delta) return;
    auto value = slot.load(std::memory_order_relaxed);
    while (value != std::numeric_limits<uint64_t>::max() &&
           !slot.compare_exchange_weak(value, Saturate(value, delta),
                                       std::memory_order_relaxed)) {
    }
}

template <class H, size_t N>
void Observe(H& histogram, const std::array<uint64_t, N>& bounds,
             uint64_t value) noexcept {
    static_assert(std::tuple_size_v<decltype(histogram.bins)> == N + 1);
    auto it = std::lower_bound(bounds.begin(), bounds.end(), value);
    Add(histogram.sum, value);
    Add(histogram.bins[it - bounds.begin()], 1);
}

// Render integer nanoseconds exactly, including sub-microsecond observations.
std::string Format(uint64_t value, bool seconds) {
    if (!seconds) return std::to_string(value);
    auto text = std::to_string(value / kSecond);
    if (const auto fraction = value % kSecond) {
        auto digits = std::to_string(kSecond + fraction);
        digits[0] = '.';
        while (digits.back() == '0') digits.pop_back();
        text += digits;
    }
    return text;
}

// One header per active family. Only the bucket bounds are shared across
// scrapes.
struct Family {
    using Labels = std::array<std::string_view, 3>;
    std::string& out;
    std::string_view name, help;
    bool started = false;

    void Begin(std::string_view type) {
        if (started) return;
        out.append("# HELP ").append(name).append(" ").append(help);
        out.append("\n# TYPE ").append(name).append(" ").append(type) += '\n';
        started = true;
    }

    void Sample(std::string_view suffix, const Labels& labels,
                std::string_view value, std::string_view le = {}) {
        out.append(name).append(suffix);
        const auto& [client, group, stage] = labels;
        char sep = '{';
        for (auto field : {client, group, stage, le}) {
            if (field.empty()) continue;
            out.append(1, sep).append(field);
            sep = ',';
        }
        if (sep == ',') out += '}';
        out.append(" ").append(value).append("\n");
    }

    template <const auto& Bounds, bool Seconds = true>
    bool Histogram(const auto& h, const Labels& labels) {
        constexpr size_t n = Bounds.size() + 1;
        static_assert(std::tuple_size_v<decltype(h.bins)> == n);
        std::array<uint64_t, n> counts;
        uint64_t count = 0;
        for (size_t i = 0; i < n; ++i) {
            count = Saturate(count, h.bins[i].load(std::memory_order_relaxed));
            counts[i] = count;
        }
        if (!count) return false;
        // Read and scatter have equal bucket counts but different bounds.
        static const auto le = [] {
            std::array<std::string, n> text;
            for (size_t i = 0; i < Bounds.size(); ++i)
                text[i] = "le=\"" + Format(Bounds[i], Seconds) + '"';
            text.back() = "le=\"+Inf\"";
            return text;
        }();
        Begin("histogram");
        for (size_t i = 0; i < n; ++i)
            Sample("_bucket", labels, std::to_string(counts[i]), le[i]);
        Sample("_sum", labels,
               Format(h.sum.load(std::memory_order_relaxed), Seconds));
        Sample("_count", labels, std::to_string(count));
        return true;
    }
};

}  // namespace

ReadMetric::ReadMetric(const std::map<std::string, std::string>& labels) {
    for (const auto& [name, value] : labels) {
        // Metric dimensions take precedence over caller-supplied labels.
        if (name == "le" || name == "read_api" || name == "prepare_mode" ||
            name == "reuse_ranges" || name == "stage" || name == "target" ||
            name == "result")
            continue;
        if (!static_labels_.empty()) static_labels_ += ',';
        static_labels_.append(name).append("=\"");
        for (char c : value) {
            if (c == '\\' || c == '"') static_labels_ += '\\';
            if (c == '\n')
                static_labels_ += "\\n";
            else
                static_labels_ += c;
        }
        static_labels_ += '"';
    }
}

void ReadMetric::ObserveRange(ReadPrepareMode mode, Clock::duration prepare,
                              Clock::duration read) noexcept {
    const size_t i = static_cast<size_t>(mode);
    if (i >= read_.size()) return;
    if (i < prepare_.size())
        Observe(prepare_[i], kPrepare, Nanoseconds(prepare));
    Observe(read_[i], kRead, Nanoseconds(read));
}

void ReadMetric::ObservePrefetch(uint64_t requests) noexcept {
    if (requests) Observe(prefetch_, kRequests, requests);
}

void ReadMetric::ObserveScatter(const Scatter& s) noexcept {
    if (!s.device_ops) return;
    const size_t outcome = !s.scatter_success ? 2 : (!s.dfs_success ? 1 : 0);
    auto& m = scatter_[3 * s.has_host_copies + outcome];
    Observe(m.stages[0], kStage, Nanoseconds(s.plan_done - s.io_done));
    Observe(m.stages[1], kStage, Nanoseconds(s.submit_done - s.plan_done));
    Observe(m.stages[2], kStage, Nanoseconds(s.sync_done - s.submit_done));
    Observe(m.stages[3], kStage, Nanoseconds(s.end - s.sync_done));
    Add(m.ranges, s.device_ranges);
    Add(m.operations, s.device_ops);
    Add(m.batches, s.ext_batches);
    Observe(m.total, kScatter, Nanoseconds(s.end - s.io_done));
}

void ReadMetric::serialize(std::string& out) const {
    // Indexed by ReadPrepareMode. Only the last mode has no preparation time.
    static constexpr std::string_view modes[] = {
        R"(read_api="range",prepare_mode="cast",reuse_ranges="na")",
        R"(read_api="layout",prepare_mode="expand",reuse_ranges="na")",
        R"(read_api="plan",prepare_mode="build",reuse_ranges="0")",
        R"(read_api="plan",prepare_mode="build",reuse_ranges="1")",
        R"(read_api="plan",prepare_mode="build_all",reuse_ranges="0")",
        R"(read_api="plan",prepare_mode="refresh",reuse_ranges="1")",
        R"(read_api="range",prepare_mode="none",reuse_ranges="na")"};
    static_assert(std::size(modes) == kAdapters + 1);
    Family prepare{out, "mooncake_range_prepare_duration_seconds",
                   "C++ address preparation time before a batch range read."};
    Family read{out, "mooncake_range_read_duration_seconds",
                "Batch range read time excluding adapter preparation."};
    for (size_t i = 0; i < prepare_.size(); ++i)
        prepare.Histogram<kPrepare>(prepare_[i], {static_labels_, modes[i]});
    for (size_t i = 0; i < read_.size(); ++i)
        read.Histogram<kRead>(read_[i], {static_labels_, modes[i]});
    Family prefetch{
        out, "mooncake_l4_prefetch_requests_per_batch",
        "Nonempty input request groups per background DFS prefetch batch."};
    prefetch.Histogram<kRequests, false>(prefetch_, {static_labels_});

    static constexpr std::string_view groups[] = {
        R"(target="device",result="success")",
        R"(target="device",result="dfs_error")",
        R"(target="device",result="scatter_error")",
        R"(target="mixed",result="success")",
        R"(target="mixed",result="dfs_error")",
        R"(target="mixed",result="scatter_error")"};
    static constexpr std::string_view stages[] = {
        R"(stage="plan")", R"(stage="submit")", R"(stage="sync")",
        R"(stage="finalize")"};
    static_assert(std::size(groups) == std::tuple_size_v<decltype(scatter_)>);
    Family total{out, "mooncake_l4_scatter_duration_seconds",
                 "Foreground scatter time for chunks with device copies."};
    std::array<bool, std::size(groups)> active{};
    for (size_t i = 0; i < scatter_.size(); ++i)
        active[i] = total.Histogram<kScatter>(scatter_[i].total,
                                              {static_labels_, groups[i]});
    if (!total.started) return;

    // Keep each family contiguous, including zero counters for active groups.
    Family stage{out, "mooncake_l4_scatter_stage_duration_seconds",
                 "Host elapsed time per foreground scatter stage."};
    for (size_t i = 0; i < scatter_.size(); ++i) {
        if (!active[i]) continue;
        for (size_t j = 0; j < std::size(stages); ++j)
            stage.Histogram<kStage>(scatter_[i].stages[j],
                                    {static_labels_, groups[i], stages[j]});
    }
    auto counter = [&](auto field, auto name, auto help) {
        Family family{out, name, help};
        family.Begin("counter");
        for (size_t i = 0; i < scatter_.size(); ++i) {
            if (!active[i]) continue;
            const auto& slot = scatter_[i].*field;
            family.Sample("", {static_labels_, groups[i]},
                          std::to_string(slot.load(std::memory_order_relaxed)));
        }
    };
    counter(&ScatterMetrics::ranges, "mooncake_l4_h2d_copy_ranges_total",
            "Device copy ranges before merging.");
    counter(&ScatterMetrics::operations,
            "mooncake_l4_h2d_copy_operations_total",
            "Device copy operations after merging.");
    counter(&ScatterMetrics::batches, "mooncake_l4_h2d_ext_batches_total",
            "Successfully submitted accelerator extension batches.");
}

}  // namespace mooncake::l4
