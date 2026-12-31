// Manual stress test for the Master RSS pressure eviction.
//
// DFS-only objects are committed through the same PutStart/PutEnd path the RPC
// handlers use, with a local directory standing in for DFS (posix adapter), so
// no real DFS is needed. The threshold is placed above the RSS the process has
// when the test starts, and the PUT loop runs until the real metadata has grown
// the RSS past it; from there the real eviction thread has to sample, start and
// finish rounds on its own while the loop keeps committing objects.
//
// Skipped unless MOONCAKE_KEY_PRESSURE_STRESS_KEYS is set, because it needs a
// few hundred MB of metadata and a minute or more:
//
//   MOONCAKE_KEY_PRESSURE_STRESS_KEYS=300000 \
//   MOONCAKE_KEY_PRESSURE_STRESS_GROWTH_MB=64 \
//   ./build/mooncake-store/tests/key_pressure_stress_test
//
// key_pressure_start / key_pressure_finish on stderr carry the per-round
// numbers; the test itself only checks that rounds ran and prints the totals.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <optional>
#include <string>
#include <thread>

#include <unistd.h>

#include "allocator_metric.h"
#include "master_config.h"
#include "master_service.h"
#include "master_service/master_service_test_peer.h"
#include "master_service_test_fixture.h"
#include "storage/distributed/dfs_filesystem.h"
#include "types.h"
#include "utils.h"

namespace mooncake::test {
namespace {

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const std::string& value) : name_(name) {
        if (const char* previous = ::getenv(name)) previous_ = previous;
        ::setenv(name, value.c_str(), 1);
    }
    ~ScopedEnvVar() {
        if (previous_.has_value()) {
            ::setenv(name_.c_str(), previous_->c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> previous_;
};

// The environment the BUCKET allocator needs, with a local directory playing
// the DFS. Bucket space is generous: every object reserves its size in a
// bucket and the PUT loop commits many of them.
class ScopedStressDfsEnv {
   public:
    explicit ScopedStressDfsEnv(const std::string& root)
        : enable_dfs_("MOONCAKE_ENABLE_DFS", "1"),
          fs_adapter_("MOONCAKE_DFS_FS_ADAPTER", "posix"),
          root_dir_("MOONCAKE_DFS_ROOT_DIR", root),
          allocator_type_("MOONCAKE_DFS_ALLOCATOR_TYPE", "bucket"),
          allowed_fs_types_("MOONCAKE_DFS_ALLOWED_FS_TYPES",
                            ReadDfsFilesystemType(root)),
          bucket_capacity_("MOONCAKE_DFS_BUCKET_CAPACITY",
                           std::to_string(1ull << 30)),
          max_bucket_count_("MOONCAKE_DFS_MAX_BUCKET_COUNT", "64"),
          alignment_("MOONCAKE_DFS_ALIGNMENT", "4096"),
          eviction_("MOONCAKE_DFS_EVICTION_ENABLED", "0"),
          deferred_free_("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0"),
          single_tenant_("MOONCAKE_DFS_SINGLE_TENANT", "true"),
          shard_count_("MOONCAKE_DFS_SHARD_COUNT", "1"),
          shard_capacity_("MOONCAKE_DFS_SHARD_CAPACITY", "1048576") {}

   private:
    ScopedEnvVar enable_dfs_;
    ScopedEnvVar fs_adapter_;
    ScopedEnvVar root_dir_;
    ScopedEnvVar allocator_type_;
    ScopedEnvVar allowed_fs_types_;
    ScopedEnvVar bucket_capacity_;
    ScopedEnvVar max_bucket_count_;
    ScopedEnvVar alignment_;
    ScopedEnvVar eviction_;
    ScopedEnvVar deferred_free_;
    ScopedEnvVar single_tenant_;
    ScopedEnvVar shard_count_;
    ScopedEnvVar shard_capacity_;
};

uint64_t EnvOr(const char* name, uint64_t fallback) {
    const char* value = ::getenv(name);
    return value != nullptr ? std::stoull(value) : fallback;
}

uint64_t ReadRssOrZero() {
    uint64_t rss = 0;
    return ReadProcessRssBytes(rss) ? rss : 0;
}

ReplicateConfig DfsOnlyConfig() {
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    return config;
}

TEST_F(MasterServiceTest, KeyPressureStressRealRss) {
    const uint64_t keys = EnvOr("MOONCAKE_KEY_PRESSURE_STRESS_KEYS", 0);
    if (keys == 0) {
        GTEST_SKIP() << "set MOONCAKE_KEY_PRESSURE_STRESS_KEYS to run";
    }
    const uint64_t growth_mb =
        EnvOr("MOONCAKE_KEY_PRESSURE_STRESS_GROWTH_MB", 64);

    const uint64_t rss_start = ReadRssOrZero();
    ASSERT_GT(rss_start, 0u) << "process RSS is not readable";
    const uint64_t threshold = rss_start + (growth_mb << 20);

    const auto dfs_root = std::filesystem::temp_directory_path() /
                          ("master_key_pressure_stress_" +
                           std::to_string(::getpid()));
    std::filesystem::create_directories(dfs_root);
    ScopedStressDfsEnv dfs_env(dfs_root.string());
    ScopedEnvVar threshold_env("MOONCAKE_MASTER_MEMORY_EVICT_THRESHOLD_BYTES",
                               std::to_string(threshold));
    ScopedEnvVar ratio_env("MOONCAKE_MASTER_MEMORY_EVICT_RATIO", "0.1");

    MasterServiceConfig master_config;
    master_config.default_kv_lease_ttl = 0;
    MasterService service(master_config);
    // The eviction thread stays on: it has to find the threshold by itself.
    // Tick() only runs a round on a serving master.
    service.MarkReadyForServing();
    service.ActivateServing();
    const auto context = PrepareSimpleSegment(service);
    const UUID client = context.client_id;
    const auto config = DfsOnlyConfig();

    std::cerr << "action=key_pressure_stress_begin rss_start=" << rss_start
              << " threshold_bytes=" << threshold << " keys=" << keys << "\n";

    uint64_t rss_peak = rss_start;
    for (uint64_t i = 0; i < keys; ++i) {
        const std::string key = "kp_stress_" + std::to_string(i);
        auto put_start =
            service.PutStart(client, key, TenantId::Default(), 4096, config);
        ASSERT_TRUE(put_start.has_value())
            << "key=" << key << " error=" << toString(put_start.error());
        ASSERT_TRUE(service
                        .PutEnd(client, key, TenantId::Default(),
                                ReplicaType::ALL)
                        .has_value());
        if ((i + 1) % 50000 == 0) {
            const uint64_t rss = ReadRssOrZero();
            rss_peak = std::max(rss_peak, rss);
            std::cerr << "action=key_pressure_stress_progress committed="
                      << (i + 1) << " rss_bytes=" << rss
                      << " live_keys=" << service.GetKeyCount() << "\n";
        }
    }

    const uint64_t rss_after_load = ReadRssOrZero();
    const uint64_t loaded = service.GetKeyCount();
    std::cerr << "action=key_pressure_stress_loaded committed=" << keys
              << " live_keys=" << loaded << " rss_bytes=" << rss_after_load
              << " rss_peak=" << rss_peak << "\n";
    // Without this the eviction thread never starts a round and the rest of
    // the test would only measure the wait.
    ASSERT_GT(rss_after_load, threshold)
        << "RSS did not reach the threshold; raise "
           "MOONCAKE_KEY_PRESSURE_STRESS_KEYS or lower "
           "MOONCAKE_KEY_PRESSURE_STRESS_GROWTH_MB";

    // The thread samples the RSS every 5 s and opens a round right after the
    // first sample above the threshold. The key count is the locked signal
    // that the round has started deleting; the round counter itself is only
    // read once the thread is joined.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (service.GetKeyCount() >= loaded &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
    // Give the first round time to run across a few ticks before reading the
    // totals; the per-round numbers are in key_pressure_finish. The thread is
    // joined first: the peer reads the round state without its lock.
    std::this_thread::sleep_for(std::chrono::seconds(15));
    MasterServiceTestPeer::StopEviction(service);

    std::cerr << "action=key_pressure_stress_result live_keys="
              << service.GetKeyCount() << " rss_bytes=" << ReadRssOrZero()
              << " rounds="
              << MasterServiceTestPeer::KeyPressureRound(service)
              << " no_progress="
              << MasterServiceTestPeer::KeyPressureNoProgress(service)
              << " no_effect="
              << MasterServiceTestPeer::KeyPressureNoEffect(service)
              << " backoff_s="
              << MasterServiceTestPeer::KeyPressureBackoff(service).count()
              << "\n";
    EXPECT_GE(MasterServiceTestPeer::KeyPressureRound(service), 1u);
    EXPECT_LT(service.GetKeyCount(), loaded);

    std::error_code ec;
    std::filesystem::remove_all(dfs_root, ec);
}

}  // namespace
}  // namespace mooncake::test
