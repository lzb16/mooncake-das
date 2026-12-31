// Copyright (c) 2026 Hygon Information Technology Co., Ltd.
// SPDX-License-Identifier: Apache-2.0

#include "l4/read_metric.h"

#include <gtest/gtest.h>
#include <chrono>
#include <limits>
#include <thread>
#include <vector>

namespace mooncake::l4 {
namespace {
using namespace std::chrono_literals;

std::string Scrape(const ReadMetric& metric) {
    std::string text;
    metric.serialize(text);
    return text;
}

void ExpectSample(const std::string& text, const std::string& sample) {
    const auto line = "\nmooncake_" + sample + "\n";
    const auto pos = text.find(line);
    ASSERT_NE(pos, std::string::npos) << sample;
    EXPECT_EQ(text.find(line, pos + 1), std::string::npos) << sample;
}

TEST(ReadMetricTest, InclusiveBoundsSubMicrosecondPrecisionAndDirectCalls) {
    ReadMetric metric;
    EXPECT_TRUE(Scrape(metric).empty());
    metric.ObserveRange(ReadPrepareMode::kExpand, 0ns, 50us);
    metric.ObserveRange(ReadPrepareMode::kExpand, 1us, 20s);
    metric.ObserveRange(ReadPrepareMode::kExpand, 1001ns, 21s);
    metric.ObserveRange(ReadPrepareMode::kNone, 0ns, 3us);
    const auto text = Scrape(metric);
    const std::string layout =
        "{read_api=\"layout\",prepare_mode=\"expand\",reuse_ranges=\"na\"";
    const std::string direct =
        "{read_api=\"range\",prepare_mode=\"none\",reuse_ranges=\"na\"";
    ExpectSample(text, "range_prepare_duration_seconds_bucket" + layout +
                           ",le=\"0.000001\"} 2");
    ExpectSample(text, "range_prepare_duration_seconds_bucket" + layout +
                           ",le=\"0.000002\"} 3");
    ExpectSample(
        text, "range_prepare_duration_seconds_sum" + layout + "} 0.000002001");
    ExpectSample(
        text, "range_read_duration_seconds_bucket" + layout + ",le=\"20\"} 2");
    ExpectSample(text, "range_read_duration_seconds_bucket" + layout +
                           ",le=\"+Inf\"} 3");
    ExpectSample(text, "range_read_duration_seconds_count" + layout + "} 3");
    ExpectSample(text, "range_read_duration_seconds_count" + direct + "} 1");
    EXPECT_EQ(text.find("range_prepare_duration_seconds_count" + direct),
              std::string::npos);
    EXPECT_EQ(text, Scrape(metric));
}

TEST(ReadMetricTest, PrefetchGroupsAndStaticLabels) {
    ReadMetric metric({{"cluster_id", "a\"b\\c\nd"}, {"le", "invalid"}});
    metric.ObservePrefetch(0);
    EXPECT_TRUE(Scrape(metric).empty());
    metric.ObservePrefetch(1);
    metric.ObservePrefetch(3);
    metric.ObservePrefetch(65);
    const auto text = Scrape(metric);
    const std::string labels = "{cluster_id=\"a\\\"b\\\\c\\nd\"";
    ExpectSample(text, "l4_prefetch_requests_per_batch_bucket" + labels +
                           ",le=\"1\"} 1");
    ExpectSample(text, "l4_prefetch_requests_per_batch_bucket" + labels +
                           ",le=\"64\"} 2");
    ExpectSample(text, "l4_prefetch_requests_per_batch_bucket" + labels +
                           ",le=\"+Inf\"} 3");
    ExpectSample(text, "l4_prefetch_requests_per_batch_sum" + labels + "} 69");
    ExpectSample(text, "l4_prefetch_requests_per_batch_count" + labels + "} 3");
}

ReadMetric::Scatter DeviceChunk() {
    const auto t = ReadMetric::Clock::time_point{};
    return {7, 4, 2, false, true, true, t, t + 1us, t + 3us, t + 7us, t + 10us};
}

TEST(ReadMetricTest, OnlyDeviceChunksAndSeparateFailureOutcomes) {
    ReadMetric metric;
    auto chunk = DeviceChunk();
    chunk.device_ops = 0;
    metric.ObserveScatter(chunk);
    EXPECT_TRUE(Scrape(metric).empty());
    chunk = DeviceChunk();
    metric.ObserveScatter(chunk);
    chunk.has_host_copies = true;
    chunk.dfs_success = false;
    chunk.ext_batches = 0;
    metric.ObserveScatter(chunk);
    chunk.scatter_success = false;
    metric.ObserveScatter(chunk);
    const auto text = Scrape(metric);
    const std::string device = "{target=\"device\",result=\"success\"";
    ExpectSample(text,
                 "l4_scatter_duration_seconds_sum" + device + "} 0.00001");
    for (const auto& [stage, us] : std::map<std::string, int>{
             {"plan", 1}, {"submit", 2}, {"sync", 4}, {"finalize", 3}}) {
        ExpectSample(text, "l4_scatter_stage_duration_seconds_sum" + device +
                               ",stage=\"" + stage + "\"} 0.00000" +
                               std::to_string(us));
    }
    ExpectSample(text, "l4_h2d_copy_ranges_total" + device + "} 7");
    ExpectSample(text, "l4_h2d_copy_operations_total" + device + "} 4");
    ExpectSample(text, "l4_h2d_ext_batches_total" + device + "} 2");
    ExpectSample(
        text,
        "l4_h2d_ext_batches_total{target=\"mixed\",result=\"dfs_error\"} 0");
    ExpectSample(text,
                 "l4_scatter_duration_seconds_count{target=\"mixed\",result="
                 "\"scatter_error\"} 1");
}

TEST(ReadMetricTest, LargeCountersAndNanosecondSumsSaturate) {
    ReadMetric metric;
    constexpr uint64_t max = std::numeric_limits<uint64_t>::max();
    metric.ObservePrefetch(max - 1);
    metric.ObservePrefetch(3);
    auto chunk = DeviceChunk();
    chunk.device_ranges = max - 1;
    metric.ObserveScatter(chunk);
    metric.ObserveScatter(DeviceChunk());
    for (int i = 0; i < 3; ++i)
        metric.ObserveRange(ReadPrepareMode::kCast,
                            std::chrono::nanoseconds::max(), 1us);
    const auto text = Scrape(metric);
    ExpectSample(text,
                 "l4_prefetch_requests_per_batch_sum " + std::to_string(max));
    ExpectSample(
        text,
        "l4_h2d_copy_ranges_total{target=\"device\",result=\"success\"} " +
            std::to_string(max));
    ExpectSample(
        text,
        "range_prepare_duration_seconds_sum{read_api=\"range\",prepare_mode="
        "\"cast\",reuse_ranges=\"na\"} 18446744073.709551615");
    ExpectSample(text, "l4_prefetch_requests_per_batch_count 2");
}

TEST(ReadMetricTest, ConcurrentObservationsKeepCumulativeBuckets) {
    ReadMetric metric;
    std::vector<std::thread> workers;
    for (int i = 1; i <= 4; ++i) {
        workers.emplace_back([&metric, i] {
            for (int j = 0; j < 10000; ++j) metric.ObservePrefetch(i);
        });
    }
    for (int i = 0; i < 10; ++i) {
        const auto text = Scrape(metric);
        if (text.empty()) continue;
        const auto count = text.substr(text.rfind(' ') + 1);
        EXPECT_NE(text.find("le=\"+Inf\"} " + count), std::string::npos);
    }
    for (auto& worker : workers) worker.join();
    const auto text = Scrape(metric);
    ExpectSample(text, "l4_prefetch_requests_per_batch_bucket{le=\"2\"} 20000");
    ExpectSample(text, "l4_prefetch_requests_per_batch_count 40000");
    ExpectSample(text, "l4_prefetch_requests_per_batch_sum 100000");
}
}  // namespace
}  // namespace mooncake::l4
