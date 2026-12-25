#include "storage/distributed/cmx/cmx_io_perf.h"
#include "storage/distributed/cmx/cmx_read_policy.h"
#include "storage/distributed/cmx/cmx_object_storage_adapter.h"
#include "storage/distributed/cmx/cmx_client_c_api.h"
#include "storage/distributed/cmx/cmx_config.h"
#include "storage/distributed/cmx/cmx_sdk_driver.h"
#include "storage/distributed/distributed_storage_backend.h"

#include "allocator.h"
#include "client_service.h"
#include "common/network.h"
#include "file_storage.h"
#include "test_server_helpers.h"
#include "utils/common.h"

#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <unistd.h>

namespace mooncake {
namespace {

struct CmxFaultConfig {
    bool fail_init = false;
    bool fail_health = false;
    bool fail_put_timeout = false;
    bool force_short_read = false;
    uint64_t max_value_size = 64;
    uint32_t max_key_size = kCmxDefaultMaxKeySize;
    std::string key_prefix = "cluster-a/";
};

class FakeCmxDriver final : public CmxDriver {
   public:
    using FaultConfig = CmxFaultConfig;

    explicit FakeCmxDriver(FaultConfig faults = FaultConfig{})
        : faults_(std::move(faults)) {}

    tl::expected<void, ErrorCode> Init() override {
        if (faults_.fail_init) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        initialized_ = true;
        return {};
    }

    void Shutdown() override {
        initialized_ = false;
        ++shutdown_calls_;
    }

    tl::expected<void, ErrorCode> CheckHealth() override {
        ++health_calls_;
        if (faults_.fail_health) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return {};
    }

    uint64_t MaxValueSize() const override { return faults_.max_value_size; }
    uint32_t MaxKeySize() const override { return faults_.max_key_size; }
    const std::string& KeyPrefix() const override { return faults_.key_prefix; }
    CmxIoResults BatchPut(std::span<const CmxIoRequest> requests) override {
        std::lock_guard lock(mutex_);
        ++put_calls_;
        CmxIoResults results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            if (faults_.fail_put_timeout) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::RPC_FAIL));
                continue;
            }
            std::string value;
            for (const auto& slice : request.slices) {
                value.append(static_cast<const char*>(slice.ptr), slice.size);
            }
            values_[request.provider_key] = std::move(value);
            results.emplace_back();
        }
        return results;
    }

    CmxIoResults BatchGet(std::span<const CmxIoRequest> requests) override {
        std::lock_guard lock(mutex_);
        ++get_calls_;
        CmxIoResults results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            auto it = values_.find(request.provider_key);
            if (it == values_.end()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            if (faults_.force_short_read ||
                request.size != it->second.size()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::FILE_READ_FAIL));
                continue;
            }
            size_t offset = 0;
            for (const auto& slice : request.slices) {
                std::memcpy(slice.ptr, it->second.data() + offset, slice.size);
                offset += slice.size;
            }
            if (offset == it->second.size()) {
                results.emplace_back();
            } else {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            }
        }
        return results;
    }

    tl::expected<bool, ErrorCode> Exists(
        const ObjectKey& provider_key) override {
        std::lock_guard lock(mutex_);
        return values_.contains(provider_key);
    }

    FaultConfig& faults() { return faults_; }
    size_t put_calls() const { return put_calls_; }
    size_t get_calls() const { return get_calls_; }
    size_t health_calls() const { return health_calls_; }
    size_t shutdown_calls() const { return shutdown_calls_; }

   private:
    mutable std::mutex mutex_;
    FaultConfig faults_;
    bool initialized_ = false;
    size_t put_calls_ = 0;
    size_t get_calls_ = 0;
    size_t health_calls_ = 0;
    size_t shutdown_calls_ = 0;
    std::map<ObjectKey, std::string> values_;
};

class ScopedCmxEnv {
   public:
    explicit ScopedCmxEnv(std::initializer_list<const char*> names) {
        for (const char* name : names) {
            const char* value = std::getenv(name);
            saved_.emplace_back(
                name, value ? std::optional<std::string>(value) : std::nullopt);
            ::unsetenv(name);
        }
    }

    ~ScopedCmxEnv() {
        for (const auto& [name, value] : saved_) {
            if (value.has_value()) {
                ::setenv(name.c_str(), value->c_str(), 1);
            } else {
                ::unsetenv(name.c_str());
            }
        }
    }

    void Set(const char* name, const char* value) {
        ::setenv(name, value, 1);
    }

   private:
    std::vector<std::pair<std::string, std::optional<std::string>>> saved_;
};

TEST(CmxIoPerfTest, AccumulatesTimeWeightedDepthAndQueueDelay) {
    cmx_perf::Chunk c;
    c.depth = 4;
    c.ops = 2;
    c.queued = 10;
    c.start = c.previous = 20;
    c.Submitted(25);
    c.Submitted(30);
    c.Completed(40);
    c.Completed(60);
    c.end = 65;
    c.Advance(c.end);
    c.resumed = 68;
    cmx_perf::Totals t;
    t.Add(c);
    EXPECT_EQ(t.area, 45u);  // 5*1 + 10*2 + 20*1
    EXPECT_EQ(t.low, 10u);   // exclude natural drain after last submit
    EXPECT_EQ(t.wait, 10u);
    EXPECT_EQ(t.execute, 45u);
    EXPECT_EQ(t.resume, 3u);
    EXPECT_EQ(t.peak, 2u);
    EXPECT_EQ(c.half, 40u);
    EXPECT_EQ(c.p90, 60u);
    EXPECT_EQ(t.completed, 2u);
}

TEST(CmxReadPolicyTest, YieldResumesAtNextChunk) {
    size_t next = 0;
    std::vector<size_t> executed;
    auto run = [&](size_t index) { executed.push_back(index); };
    EXPECT_TRUE(cmx::RunRound(next, 4, run, [&] { return next == 2; }));
    EXPECT_EQ(next, 2u);
    EXPECT_FALSE(cmx::RunRound(next, 3, run, [] { return false; }));
    EXPECT_EQ(executed, (std::vector<size_t>{0, 1, 2, 3, 4}));
}

TEST(CmxReadPolicyTest, LimitsPriorityAndRespectsBarriers) {
    using cmx::ReadClass;
    struct Task { ReadClass kind; };
    std::vector<Task> tasks{{ReadClass::Prefetch}, {ReadClass::Foreground},
                            {ReadClass::Foreground}, {ReadClass::Foreground}};
    cmx::ReadPolicy fifo;
    EXPECT_EQ(fifo.Select(tasks.begin(), tasks.end()), tasks.begin());
    cmx::ReadPolicy policy(2);
    for (int i = 0; i < 2; ++i) {
        auto next = policy.Select(tasks.begin(), tasks.end());
        ASSERT_EQ(next, tasks.begin() + 1);
        tasks.erase(next);
    }
    EXPECT_EQ(policy.Select(tasks.begin(), tasks.end()), tasks.begin());
    tasks.insert(tasks.begin() + 1, Task{ReadClass::Other});
    EXPECT_EQ(policy.Select(tasks.begin(), tasks.end()), tasks.begin());
}

TEST(CmxIoPerfTest, GroupedOperationsCountObjectsSeparately) {
    cmx_perf::Chunk c;
    c.ops = c.depth = 4;
    c.Submitted(10, 2);
    c.Submitted(20, 2);
    c.Completed(30, 2);
    c.Completed(40, 2);
    EXPECT_EQ(c.completed, 2u);
    EXPECT_EQ(c.harvested, 4u);
    EXPECT_EQ(c.object_peak, 4u);
    EXPECT_EQ(c.object_area, 2 * c.area);
    EXPECT_EQ(c.half, 30u);
    EXPECT_EQ(c.p90, 40u);
}

TEST(CmxIoPerfTest, RestoresCallerAndOwnerContext) {
    const auto before = cmx_perf::caller;
    {
        cmx_perf::ReadScope outer(42, 2, true);
        {
            cmx_perf::ReadScope inner(43, 1, false);
            EXPECT_STREQ(cmx_perf::caller.type, "fg");
        }
        EXPECT_STREQ(cmx_perf::caller.type, "pf");
        EXPECT_EQ(cmx_perf::caller.trace, 42u);
        cmx_perf::Chunk c;
        { cmx_perf::OwnerScope owner(&c); }
        EXPECT_EQ(cmx_perf::current, nullptr);
        EXPECT_GE(c.end, c.start);
    }
    EXPECT_EQ(cmx_perf::caller.trace, before.trace);
}

TEST(CmxKeyEncodingTest, EncodesBinaryKeysAndDerivesDeterministicAkey16) {
    const std::string logical_key = std::string("a/b\0c:1", 7);
    const std::string prefix = "ns/";
    const ObjectKey encoded = EncodeCmxKey(logical_key, prefix);
    EXPECT_TRUE(IsCmxKeyStringSafe(encoded));
    EXPECT_EQ(encoded.find('\0'), std::string::npos);

    EXPECT_EQ(encoded, "ns/mc1:612f6200633a31");

    EXPECT_EQ(DeriveCmxAkey16(encoded), DeriveCmxAkey16(encoded));
    EXPECT_NE(DeriveCmxAkey16(encoded),
              DeriveCmxAkey16(EncodeCmxKey("other", prefix)));
}

TEST(CmxConfigTest, LoadsDefaultsAndOverlaysYaml) {
    ScopedCmxEnv env({"MOONCAKE_CMX_BUCKET_NAME", "MOONCAKE_CMX_INSTANCE_KEY",
                      "MOONCAKE_CMX_MAX_VALUE_SIZE", "MOONCAKE_CMX_IO_DEPTH"});
    env.Set("MOONCAKE_CMX_BUCKET_NAME", "env-bucket");
    env.Set("MOONCAKE_CMX_INSTANCE_KEY", "node0-gpu0");
    const auto temp_yaml = std::filesystem::temp_directory_path() /
                           ("cmx_config_test_" + std::to_string(::getpid()) + ".yaml");
    {
        std::ofstream out(temp_yaml);
        out << "deployment_config_path: /etc/cmx/sdk.json\n"
            << "bucket_name: yaml-bucket\n"
            << "io_depth: 32\n"
            << "enable_direct_dram_io: true\n"
            << "enable_fg_priority: true\n"
            << "max_consecutive_fg_chunks: 3\n"
            << "chunks_per_dispatch: 2\n"
            << "submit_batch_size: 8\n"
            << "max_inflight_batches: 4\n"
            << "enable_shared_window: true\n"
            << "max_active_batchgets: 3\n"
            << "key_prefix: cmx-l4/\n"
            << "max_value_size: 4194304\n"
            << "staging_buffer_bytes: 8388608\n";
    }
    auto loaded = LoadCmxConfig(temp_yaml.string());
    std::filesystem::remove(temp_yaml);
    ASSERT_TRUE(loaded);
    EXPECT_EQ(loaded->deployment_config_path, "/etc/cmx/sdk.json");
    EXPECT_EQ(loaded->bucket_name, "yaml-bucket");
    EXPECT_EQ(loaded->instance_key, "node0-gpu0");
    EXPECT_EQ(loaded->io_depth, 32u);
    EXPECT_TRUE(loaded->enable_direct_dram_io);
    EXPECT_TRUE(loaded->enable_fg_priority);
    EXPECT_EQ(loaded->max_consecutive_fg_chunks, 3u);
    EXPECT_EQ(loaded->chunks_per_dispatch, 2u);
    EXPECT_EQ(loaded->submit_batch_size, 8u);
    EXPECT_EQ(loaded->max_inflight_batches, 4u);
    EXPECT_TRUE(loaded->enable_shared_window);
    EXPECT_EQ(loaded->max_active_batchgets, 3u);
    EXPECT_EQ(loaded->key_prefix, "cmx-l4/");
    EXPECT_EQ(loaded->max_value_size, 4194304ULL);
    EXPECT_EQ(loaded->staging_buffer_bytes, 8388608ULL);
}

TEST(CmxConfigTest, RejectsRemovedInterfaceOptionsAndUnknownSettings) {
    const auto path =
        std::filesystem::temp_directory_path() /
        ("cmx_removed_options_" + std::to_string(::getpid()) + ".yaml");
    struct Guard {
        std::filesystem::path p;
        ~Guard() {
            std::error_code ec;
            std::filesystem::remove(p, ec);
        }
    } guard{path};
    for (const auto* option :
         {"use_host_prefetch_for_get: true", "visible_device_ordinal: 0",
          "staging_buffer_byte: 8192"}) {
        {
            std::ofstream out(path);
            out << option << "\n";
        }
        const auto loaded = LoadCmxConfig(path.string());
        ASSERT_FALSE(loaded);
        EXPECT_EQ(loaded.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST(CmxConfigTest, RejectsOversizePayloadLimit) {
    ScopedCmxEnv env({"MOONCAKE_CMX_MAX_VALUE_SIZE"});
    env.Set("MOONCAKE_CMX_MAX_VALUE_SIZE",
            std::to_string(kCmxDefaultMaxValueSize + 1).c_str());
    auto loaded = LoadCmxConfig();
    ASSERT_FALSE(loaded);
    EXPECT_EQ(loaded.error(), ErrorCode::INVALID_PARAMS);
}

TEST(CmxConfigTest, EnforcesKeySizeBounds) {
    CmxConfig cfg;
    cfg.key_prefix.clear();
    cfg.max_key_size = 5;
    EXPECT_FALSE(cfg.Validate());

    cfg.max_key_size = 6;
    EXPECT_TRUE(cfg.Validate());
    EXPECT_LE(EncodeCmxKey("a", cfg.key_prefix).size(), cfg.max_key_size);

    cfg.key_prefix = "p/";
    cfg.max_key_size = 7;
    EXPECT_FALSE(cfg.Validate());
    cfg.max_key_size = 8;
    EXPECT_TRUE(cfg.Validate());

    cfg.key_prefix.clear();
    cfg.max_key_size = kCmxMaxKeySize;
    EXPECT_TRUE(cfg.Validate());
    cfg.max_key_size = kCmxMaxKeySize + 1;
    EXPECT_FALSE(cfg.Validate());
}

TEST(CmxObjectStorageAdapterTest, RejectsDriverWithUnusableKeySpace) {
    FakeCmxDriver::FaultConfig faults;
    faults.key_prefix.clear();
    faults.max_key_size = 5;
    auto too_small_driver = std::make_unique<FakeCmxDriver>(faults);
    auto* too_small_ptr = too_small_driver.get();
    CmxObjectStorageAdapter too_small(std::move(too_small_driver));
    auto res1 = too_small.Init();
    ASSERT_FALSE(res1);
    EXPECT_EQ(res1.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(too_small_ptr->shutdown_calls(), 1u);

    faults.key_prefix = "p/";
    faults.max_key_size = 7;
    auto prefix_driver = std::make_unique<FakeCmxDriver>(faults);
    auto* prefix_ptr = prefix_driver.get();
    CmxObjectStorageAdapter prefix_too_long(std::move(prefix_driver));
    auto res2 = prefix_too_long.Init();
    ASSERT_FALSE(res2);
    EXPECT_EQ(res2.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(prefix_ptr->shutdown_calls(), 1u);
}

TEST(CmxObjectStorageAdapterTest, PutGetAndUnsupportedAdministration) {
    auto driver = std::make_unique<FakeCmxDriver>();
    CmxObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());
    EXPECT_STREQ(adapter.GetName(), "cmx");
    EXPECT_TRUE(adapter.CheckHealth());

    const char part1[] = "hello-";
    const char part2[] = "cmx";
    std::array<iovec, 2> iovs{
        iovec{const_cast<char*>(part1), sizeof(part1) - 1},
        iovec{const_cast<char*>(part2), sizeof(part2) - 1},
    };
    ASSERT_TRUE(adapter.PutV("k1", iovs.data(), 2));
    ASSERT_TRUE(adapter.Put("k2", std::span<const char>("world", 5)));

    auto exists = adapter.Exists("k1");
    ASSERT_TRUE(exists);
    EXPECT_TRUE(*exists);

    std::array<char, 9> buf1{};
    auto get1 = adapter.Get("k1", buf1.data(), buf1.size());
    ASSERT_TRUE(get1);
    EXPECT_EQ(*get1, 9u);
    EXPECT_EQ(std::string(buf1.data(), 9), "hello-cmx");

    auto listed = adapter.ListKeys();
    ASSERT_FALSE(listed);
    EXPECT_EQ(listed.error(), ErrorCode::NOT_SUPPORTED);

    // Put delegates directly to the driver, without a destructive pre-delete.
    ASSERT_TRUE(adapter.Put("k1", std::span<const char>("new-value", 9)));
    auto get1_after = adapter.Get("k1", buf1.data(), buf1.size());
    ASSERT_TRUE(get1_after);
    EXPECT_EQ(std::string(buf1.data(), 9), "new-value");

    EXPECT_FALSE(adapter.SupportsDelete());
    auto removed = adapter.Delete("k1");
    ASSERT_FALSE(removed);
    EXPECT_EQ(removed.error(), ErrorCode::NOT_SUPPORTED);
    ASSERT_TRUE(adapter.Get("k1", buf1.data(), buf1.size()));
    EXPECT_EQ(std::string(buf1.data(), 9), "new-value");
}

TEST(CmxObjectStorageAdapterTest, EnforcesLimitsAndIsolatesBatchErrors) {
    FakeCmxDriver::FaultConfig faults;
    faults.max_value_size = 8;
    auto driver = std::make_unique<FakeCmxDriver>(faults);
    auto* driver_ptr = driver.get();
    CmxObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());

    const std::string too_big(9, 'x');
    const std::string ok_val = "1234";
    iovec big_iov{const_cast<char*>(too_big.data()), too_big.size()};
    iovec ok_iov{const_cast<char*>(ok_val.data()), ok_val.size()};
    auto put_results = adapter.PutBatch({
        {"oversize", &big_iov, 1},
        {"ok", &ok_iov, 1},
        {"ok", &ok_iov, 1},
    });
    ASSERT_EQ(put_results.size(), 3u);
    EXPECT_EQ(put_results[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(put_results[1]);
    EXPECT_EQ(put_results[2].error(), ErrorCode::INVALID_PARAMS);

    std::array<char, 4> buf{};
    auto get_miss = adapter.GetBatch({
        {"ok", buf.data(), buf.size()},
        {"missing", buf.data(), buf.size()},
    });
    ASSERT_EQ(get_miss.size(), 2u);
    EXPECT_TRUE(get_miss[0]);
    EXPECT_EQ(get_miss[1].error(), ErrorCode::OBJECT_NOT_FOUND);

    // Short read fault must fail explicitly.
    driver_ptr->faults().force_short_read = true;
    auto short_read = adapter.Get("ok", buf.data(), buf.size());
    ASSERT_FALSE(short_read);
    EXPECT_EQ(short_read.error(), ErrorCode::FILE_READ_FAIL);
}

TEST(CmxObjectStorageAdapterTest, BackendRejectsRangeReadAndRoutesHealthProbe) {
    auto driver = std::make_unique<FakeCmxDriver>();
    auto* driver_ptr = driver.get();
    auto adapter = std::make_unique<CmxObjectStorageAdapter>(std::move(driver));

    DistributedStorageConfig dist_cfg;
    dist_cfg.fs_adapter_type = "cmx";
    FileStorageConfig file_cfg;
    DistributedStorageBackend backend(file_cfg, dist_cfg, nullptr,
                                      std::move(adapter));
    EXPECT_TRUE(backend.UsesObjectStorage());
    EXPECT_TRUE(backend.UsesCmx());
    EXPECT_TRUE(backend.UsesObjectDfsReplica());
    ASSERT_TRUE(backend.Init());

    std::string payload = "cmx-data";
    DistributedFSDescriptor desc;
    desc.object_size = payload.size();
    desc.aligned_size = payload.size();
    desc.shard_idx = -1;
    auto write_res = backend.BatchWrite(
        {{"obj1", desc, {{payload.data(), payload.size()}}}});
    ASSERT_EQ(write_res.size(), 1u);
    EXPECT_TRUE(write_res[0]);

    std::array<char, 8> read_buf{};
    DfsReadRequest range_req;
    range_req.key = "obj1";
    range_req.descriptor = desc;
    range_req.slices = {{read_buf.data(), read_buf.size()}};
    range_req.range_read = true;
    range_req.value_offset = 2;
    auto range_res = backend.BatchRead({range_req});
    ASSERT_EQ(range_res.size(), 1u);
    ASSERT_FALSE(range_res[0]);
    EXPECT_EQ(range_res[0].error(), ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(driver_ptr->get_calls(), 0u);

    EXPECT_TRUE(backend.ProbeRead());
    EXPECT_TRUE(backend.ProbeWrite());
    EXPECT_EQ(driver_ptr->health_calls(), 2u);

    driver_ptr->faults().fail_health = true;
    auto failed_probe = backend.ProbeRead();
    ASSERT_FALSE(failed_probe);
    EXPECT_EQ(failed_probe.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

TEST(CmxObjectStorageAdapterTest, MissingSdkIsExplicitlyUnsupported) {
    auto loaded = LoadCmxClientApi("/nonexistent/cmx-test-no-sdk.so");
    ASSERT_FALSE(loaded);
    EXPECT_EQ(loaded.error(), ErrorCode::NOT_SUPPORTED);
}

struct SharedFakeCmxState {
    std::mutex mutex;
    std::string key_prefix;
    std::map<ObjectKey, std::string> objects;
};

class SharedFakeCmxDriver final : public CmxDriver {
   public:
    explicit SharedFakeCmxDriver(std::shared_ptr<SharedFakeCmxState> state,
                                 std::string key_prefix)
        : state_(std::move(state)), key_prefix_(std::move(key_prefix)) {}

    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return kCmxDefaultMaxValueSize; }
    uint32_t MaxKeySize() const override { return kCmxDefaultMaxKeySize; }
    const std::string& KeyPrefix() const override { return key_prefix_; }

    CmxIoResults BatchPut(std::span<const CmxIoRequest> requests) override {
        std::lock_guard lock(state_->mutex);
        CmxIoResults results;
        results.reserve(requests.size());
        for (const auto& req : requests) {
            std::string val;
            for (const auto& s : req.slices) {
                val.append(static_cast<const char*>(s.ptr), s.size);
            }
            state_->objects[req.provider_key] = std::move(val);
            results.emplace_back();
        }
        return results;
    }

    CmxIoResults BatchGet(std::span<const CmxIoRequest> requests) override {
        std::lock_guard lock(state_->mutex);
        CmxIoResults results;
        results.reserve(requests.size());
        for (const auto& req : requests) {
            auto it = state_->objects.find(req.provider_key);
            if (it == state_->objects.end()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            if (req.size != it->second.size()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::FILE_READ_FAIL));
                continue;
            }
            size_t off = 0;
            for (const auto& s : req.slices) {
                std::memcpy(s.ptr, it->second.data() + off, s.size);
                off += s.size;
            }
            results.emplace_back();
        }
        return results;
    }

    tl::expected<bool, ErrorCode> Exists(const ObjectKey& key) override {
        std::lock_guard lock(state_->mutex);
        return state_->objects.contains(key);
    }

   private:
    std::shared_ptr<SharedFakeCmxState> state_;
    std::string key_prefix_;
};

class ScopedCmxDriverFactory {
   public:
    explicit ScopedCmxDriverFactory(CmxDriverFactory factory) {
        SetCmxDriverFactoryForTesting(std::move(factory));
    }
    ~ScopedCmxDriverFactory() { SetCmxDriverFactoryForTesting(nullptr); }
};

TEST(CmxEndToEndIntegrationTest,
     MasterAndClientCreatePutGetUpsertAndMissHealWithDeleteProtection) {
    ScopedCmxEnv env({
        "MOONCAKE_ENABLE_DFS",
        "MOONCAKE_DFS_ENABLED",
        "MOONCAKE_DFS_FS_ADAPTER",
        "MOONCAKE_DFS_ROOT_DIR",
        "MOONCAKE_CMX_CONFIG",
        "MOONCAKE_KVCS_EFC_CONFIG",
        "MOONCAKE_DFS_EVICTION_ENABLED",
        "MOONCAKE_DFS_EVICTION_HIGH_WATERMARK",
        "MOONCAKE_DFS_EVICTION_LOW_WATERMARK",
        "MOONCAKE_DFS_EVICTION_CHECK_INTERVAL",
        "MOONCAKE_DFS_SINGLE_TENANT",
    });

    const auto temp_yaml = std::filesystem::temp_directory_path() /
                           ("cmx_e2e_cfg_" + std::to_string(::getpid()) +
                            ".yaml");
    {
        std::ofstream out(temp_yaml);
        out << "key_prefix: e2e-cmx/\n"
            << "max_value_size: 1048576\n";
    }
    struct YamlGuard {
        std::filesystem::path p;
        ~YamlGuard() {
            std::error_code ec;
            std::filesystem::remove(p, ec);
        }
    } yaml_guard{temp_yaml};

    auto shared_state = std::make_shared<SharedFakeCmxState>();
    shared_state->key_prefix = "e2e-cmx/";
    ScopedCmxDriverFactory driver_factory(
        [shared_state](const CmxConfig& cfg)
            -> tl::expected<std::unique_ptr<CmxDriver>, ErrorCode> {
            return std::make_unique<SharedFakeCmxDriver>(shared_state,
                                                         cfg.key_prefix);
        });

    // Master runs with CMX enabled and no POSIX DFS root directory.
    env.Set("MOONCAKE_DFS_FS_ADAPTER", "cmx");
    env.Set("MOONCAKE_CMX_CONFIG", temp_yaml.string().c_str());
    env.Set("MOONCAKE_DFS_SINGLE_TENANT", "true");
    env.Set("MOONCAKE_DFS_EVICTION_ENABLED", "true");
    env.Set("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.9");
    env.Set("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.7");
    env.Set("MOONCAKE_DFS_EVICTION_CHECK_INTERVAL", "1");

    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_default_kv_lease_ttl(500)
                                 .set_root_fs_dir("")
                                 .build()));

    // Simulate a Client whose local DfsOptions had default/posix adapter and a
    // stale KVCS config path, relying on Master's GetStorageConfig() to switch
    // to CMX and load MOONCAKE_CMX_CONFIG.
    DfsOptions client_dfs_opts;
    client_dfs_opts.distributed_storage_config.fs_adapter_type = "posix";
    client_dfs_opts.distributed_storage_config.object_storage_config_path =
        "/nonexistent/kvcs.yaml";

    constexpr size_t kSegmentSize = 16 * 1024 * 1024;
    std::unique_ptr<void, decltype(&std::free)> segment(
        allocate_buffer_allocator_memory(kSegmentSize), &std::free);
    ASSERT_NE(segment, nullptr);
    SimpleAllocator allocator(kSegmentSize);

    const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto created = Client::Create(
        endpoint, master.metadata_url(), "tcp", std::nullopt,
        master.master_address(), nullptr, {}, "default", nullptr, "",
        client_dfs_opts);
    ASSERT_TRUE(created);
    auto client = *created;
    ASSERT_TRUE(client->IsDfsEnabled());
    ASSERT_TRUE(client->GetDfsRootIdentity().empty());
    ASSERT_TRUE(client->GetEffectiveDfsConfig().has_value());
    EXPECT_EQ(
        client->GetEffectiveDfsConfig()->distributed_storage_config.fs_adapter_type,
        "cmx");
    EXPECT_EQ(client->GetEffectiveDfsConfig()
                  ->distributed_storage_config.object_storage_config_path,
              temp_yaml.string());

    ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
    ASSERT_TRUE(client->RegisterLocalMemory(allocator.getBase(), kSegmentSize,
                                            "cpu:0", false, false));

    auto fs_cfg = client->BuildFileStorageConfig();
    fs_cfg.local_buffer_size = 1024 * 1024;
    fs_cfg.unified_buffer_size = 4 * 1024 * 1024;
    fs_cfg.read_chunk_size = 256 * 1024;
    fs_cfg.write_chunk_size = 256 * 1024;
    auto storage = std::make_shared<FileStorage>(fs_cfg, client, endpoint);
    ASSERT_TRUE(storage->Init());
    EXPECT_TRUE(storage->IsDfsBackendReady());

    // 1. Put (L3 + L4) and Get.
    const std::string key1 = "cmx-e2e-key1";
    const std::string val1(512, 'A');
    auto* put_buf1 = allocator.allocate(val1.size());
    ASSERT_NE(put_buf1, nullptr);
    std::memcpy(put_buf1, val1.data(), val1.size());
    ReplicateConfig rep_dual;
    rep_dual.replica_num = 1;
    rep_dual.dfs_replica_num = 1;
    std::vector<Slice> put_slices1{{put_buf1, val1.size()}};
    ASSERT_TRUE(client->Put(key1, put_slices1, rep_dual));
    allocator.deallocate(put_buf1, val1.size());

    {
        std::lock_guard lock(shared_state->mutex);
        EXPECT_TRUE(shared_state->objects.contains(
            EncodeCmxKey(key1, "e2e-cmx/")));
    }

    // Pure L4 (memory_replica_num=0, dfs_replica_num=1) Put & Get.
    const std::string key2 = "cmx-e2e-key2";
    const std::string val2(512, 'B');
    auto* put_buf2 = allocator.allocate(val2.size());
    ASSERT_NE(put_buf2, nullptr);
    std::memcpy(put_buf2, val2.data(), val2.size());
    ReplicateConfig rep_l4_only;
    rep_l4_only.replica_num = 0;
    rep_l4_only.dfs_replica_num = 1;
    std::vector<Slice> put_slices2{{put_buf2, val2.size()}};
    ASSERT_TRUE(client->Put(key2, put_slices2, rep_l4_only));
    allocator.deallocate(put_buf2, val2.size());

    std::string read_val2(val2.size(), '\0');
    auto* get_buf2 = allocator.allocate(val2.size());
    ASSERT_NE(get_buf2, nullptr);
    std::vector<Slice> get_slices2{{get_buf2, val2.size()}};
    ASSERT_TRUE(client->Get(key2, get_slices2));
    std::memcpy(read_val2.data(), get_buf2, val2.size());
    allocator.deallocate(get_buf2, val2.size());
    EXPECT_EQ(read_val2, val2);

    // 2. Wait for the read lease granted by Get() to expire, then Upsert updates
    // both Master metadata and CMX payload.
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    const std::string val2_new(512, 'C');
    auto* upsert_buf = allocator.allocate(val2_new.size());
    ASSERT_NE(upsert_buf, nullptr);
    std::memcpy(upsert_buf, val2_new.data(), val2_new.size());
    std::vector<Slice> upsert_slices{{upsert_buf, val2_new.size()}};
    ASSERT_TRUE(client->Upsert(key2, upsert_slices, rep_l4_only));
    allocator.deallocate(upsert_buf, val2_new.size());

    auto* get_buf2_new = allocator.allocate(val2_new.size());
    ASSERT_NE(get_buf2_new, nullptr);
    std::vector<Slice> get_slices2_new{{get_buf2_new, val2_new.size()}};
    ASSERT_TRUE(client->Get(key2, get_slices2_new));
    std::memcpy(read_val2.data(), get_buf2_new, val2_new.size());
    allocator.deallocate(get_buf2_new, val2_new.size());
    EXPECT_EQ(read_val2, val2_new);

    // 3. Unsupported deletion preserves both metadata and CMX objects.
    const std::string key_batch = "cmx-e2e-batch-rm";
    auto* batch_rm_buf = allocator.allocate(val1.size());
    ASSERT_NE(batch_rm_buf, nullptr);
    std::memcpy(batch_rm_buf, val1.data(), val1.size());
    std::vector<Slice> batch_rm_slices{{batch_rm_buf, val1.size()}};
    ASSERT_TRUE(client->Put(key_batch, batch_rm_slices, rep_l4_only));
    allocator.deallocate(batch_rm_buf, val1.size());

    auto removed = client->Remove(key1, true);
    ASSERT_FALSE(removed);
    EXPECT_EQ(removed.error(), ErrorCode::NOT_SUPPORTED);
    EXPECT_TRUE(client->Query(key1));
    auto batch_rm_res = client->BatchRemove({key_batch}, true);
    ASSERT_EQ(batch_rm_res.size(), 1u);
    ASSERT_FALSE(batch_rm_res[0]);
    EXPECT_EQ(batch_rm_res[0].error(), ErrorCode::NOT_SUPPORTED);
    EXPECT_TRUE(client->Query(key_batch));
    {
        std::lock_guard lock(shared_state->mutex);
        EXPECT_TRUE(shared_state->objects.contains(EncodeCmxKey(key1, "e2e-cmx/")));
        EXPECT_TRUE(shared_state->objects.contains(EncodeCmxKey(key_batch, "e2e-cmx/")));
    }

    // 4. Miss self-healing: erase underlying CMX object out-of-band, then Get
    // observes OBJECT_NOT_FOUND and reconciles stale DFS replica on Master.
    {
        std::lock_guard lock(shared_state->mutex);
        shared_state->objects.erase(EncodeCmxKey(key2, "e2e-cmx/"));
    }
    auto* miss_buf = allocator.allocate(val2_new.size());
    ASSERT_NE(miss_buf, nullptr);
    std::vector<Slice> miss_slices{{miss_buf, val2_new.size()}};
    auto miss_res = client->Get(key2, miss_slices);
    allocator.deallocate(miss_buf, val2_new.size());
    ASSERT_FALSE(miss_res);
    EXPECT_EQ(miss_res.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_FALSE(client->Query(key2));

    storage.reset();
    EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
    EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
}

TEST(CmxEndToEndIntegrationTest,
     ClientCreateHandlesKvcsAndRejectsInvalidObjectDfsConfig) {
    ScopedCmxEnv env_guard({
        "MOONCAKE_ENABLE_DFS",
        "MOONCAKE_DFS_ENABLED",
        "MOONCAKE_DFS_FS_ADAPTER",
        "MOONCAKE_DFS_SINGLE_TENANT",
        "MOONCAKE_DFS_ALIGNMENT",
        "MOONCAKE_CMX_CONFIG",
        "MOONCAKE_KVCS_EFC_CONFIG",
    });

    // 1. KVCS object DFS passes Client::Create even with alignment=0 fallback.
    {
        env_guard.Set("MOONCAKE_DFS_FS_ADAPTER", "kvcs-lowlevel");
        env_guard.Set("MOONCAKE_DFS_SINGLE_TENANT", "true");
        env_guard.Set("MOONCAKE_DFS_ALIGNMENT", "0");
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_root_fs_dir("")
                                     .build()));
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created =
            Client::Create(endpoint, master.metadata_url(), "tcp", std::nullopt,
                           master.master_address());
        ASSERT_TRUE(created);
        auto client = *created;
        ASSERT_TRUE(client->IsDfsEnabled());
        ASSERT_TRUE(client->GetEffectiveDfsConfig().has_value());
        EXPECT_EQ(client->GetEffectiveDfsConfig()
                      ->distributed_storage_config.fs_adapter_type,
                  "kvcs-lowlevel");
        EXPECT_EQ(client->GetEffectiveDfsConfig()
                      ->distributed_storage_config.alignment,
                  kDefaultDfsAlignment);
    }

    // 2. Client::Create rejects single_tenant=false for CMX object DFS.
    {
        env_guard.Set("MOONCAKE_DFS_FS_ADAPTER", "cmx");
        env_guard.Set("MOONCAKE_DFS_SINGLE_TENANT", "false");
        env_guard.Set("MOONCAKE_DFS_ALIGNMENT", "4096");
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_root_fs_dir("")
                                     .build()));
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto rejected =
            Client::Create(endpoint, master.metadata_url(), "tcp", std::nullopt,
                           master.master_address());
        EXPECT_FALSE(rejected);
    }

    // 3. Client configured with POSIX descriptor_root_dir rejects CMX object DFS.
    {
        env_guard.Set("MOONCAKE_DFS_FS_ADAPTER", "cmx");
        env_guard.Set("MOONCAKE_DFS_SINGLE_TENANT", "true");
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_root_fs_dir("")
                                     .build()));
        DfsOptions mount_mapped_opts;
        mount_mapped_opts.descriptor_root_dir = "/mnt/master-dfs";
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto rejected = Client::Create(
            endpoint, master.metadata_url(), "tcp", std::nullopt,
            master.master_address(), nullptr, {}, "default", nullptr, "",
            mount_mapped_opts);
        EXPECT_FALSE(rejected);
    }
}

struct MockRegisteredRegion {
    uint64_t address = 0;
    uint64_t length = 0;
};

struct MockCmxClientState {
    std::mutex mutex;
    uint32_t abi_version = kCmxClientAbiVersionV1;
    bool open_called = false;
    bool closed = false;
    uint64_t client_handle = 0x1001;
    std::optional<std::thread::id> data_owner_tid;
    std::optional<std::thread::id> meta_owner_tid;
    std::string opened_config_path;
    std::string opened_bucket;
    std::string opened_instance_key;
    std::string opened_worker_id;
    int32_t opened_ordinal = -99;

    uint32_t client_state = CMX_CLIENT_READY;
    bool force_quarantine_on_put = false;
    bool hang_next_put_until_cancelled = false;
    bool quarantine_on_close = false;
    bool sync_io_error_on_load = false;
    bool immutable_mode = false;
    bool fail_save_while_ready = false;
    bool fail_unregister_permanently = false;
    int32_t fail_next_poll_rc = CMX_OK;
    size_t operation_capacity = 64;
    uint32_t load_submit_delay_ms = 0;
    size_t unregister_busy_remaining = 0;
    size_t close_busy_remaining = 0;
    uint64_t next_mem_handle = 10;
    uint64_t next_op_id = 1;

    size_t register_calls = 0;
    size_t unregister_calls = 0;
    size_t close_calls = 0;
    size_t load_calls = 0;
    size_t save_calls = 0;
    size_t cancel_calls = 0;
    size_t poll_calls = 0;
    size_t busy_returns = 0;
    size_t query_calls = 0;
    size_t dram_alloc_calls = 0;
    size_t dram_free_calls = 0;
    size_t peak_active_ops = 0;
    bool detected_buffer_overlap = false;
    bool saw_zero_timeout = false;
    bool delay_completion_until_poll = false;
    struct PendingIo {
        bool save;
        std::string key;
        uint64_t address;
        size_t length;
    };
    std::unordered_map<uint64_t, PendingIo> pending_io;
    size_t empty_polls_remaining = 0;
    std::vector<uint64_t> delivered_ops;

    std::unordered_map<uint64_t, MockRegisteredRegion> regions;
    std::unordered_map<uint64_t, std::pair<uint64_t, uint64_t>> active_ranges;
    std::vector<void*> dram_buffers;
    std::map<std::string, std::string> objects;
    std::vector<CmxKvbCompletionC> completions;
    std::vector<uint64_t> inflight_ops;

    static std::string KvbKeyString(const CmxKvbIdC& kvb) {
        return std::string(reinterpret_cast<const char*>(kvb.dkey), 16) +
               std::string(reinterpret_cast<const char*>(kvb.akey), 16);
    }

    bool CheckDataOwnerLocked() {
        const auto tid = std::this_thread::get_id();
        if (!data_owner_tid.has_value()) {
            data_owner_tid = tid;
            return true;
        }
        return *data_owner_tid == tid;
    }

    bool CheckMetaOwnerLocked() {
        const auto tid = std::this_thread::get_id();
        if (!meta_owner_tid.has_value()) {
            meta_owner_tid = tid;
            return true;
        }
        return *meta_owner_tid == tid;
    }
};

std::pair<CmxClientApi, CmxMemoryOps> MakeMockCmxApiAndMemory(
    std::shared_ptr<MockCmxClientState> state) {
    CmxClientApi api;
    api.abi_version = state->abi_version;
    api.client_open = [state](const char* path, const char* bucket,
                              const CmxWorkerContextC* worker,
                              uint64_t* out_client) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (!state->CheckDataOwnerLocked() || !path || !bucket || !worker ||
            !out_client || worker->reserved != 0) {
            return CMX_E_INVALID_ARGUMENT;
        }
        state->open_called = true;
        state->opened_config_path = path;
        state->opened_bucket = bucket;
        state->opened_instance_key = worker->instance_key ? worker->instance_key : "";
        state->opened_worker_id = worker->worker_id ? worker->worker_id : "";
        state->opened_ordinal = worker->visible_device_ordinal;
        *out_client = state->client_handle;
        return CMX_OK;
    };

    auto do_register = [state](uint64_t client, uint64_t address,
                               uint64_t length,
                               uint64_t* out_mem) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (!state->CheckDataOwnerLocked()) return CMX_E_INTERNAL;
        if (client != state->client_handle || address == 0 || length == 0 ||
            !out_mem) {
            return CMX_E_INVALID_ARGUMENT;
        }
        const uint64_t h = state->next_mem_handle++;
        state->regions.emplace(h, MockRegisteredRegion{address, length});
        *out_mem = h;
        return CMX_OK;
    };
    api.mem_register_dram_v1 = [state, do_register](uint64_t client,
                                                    const CmxMemRegionC* region,
                                                    uint64_t* out_mem) -> int32_t {
        if (!region || region->address % 4096 != 0 ||
            region->length % 4096 != 0) {
            return CMX_E_INVALID_ARGUMENT;
        }
        {
            std::lock_guard lock(state->mutex);
            ++state->register_calls;
        }
        return do_register(client, region->address, region->length, out_mem);
    };
    api.mem_unregister = [state](uint64_t client, uint64_t memory) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (!state->CheckDataOwnerLocked()) return CMX_E_INTERNAL;
        if (client != state->client_handle) return CMX_E_STALE_HANDLE;
        ++state->unregister_calls;
        if (state->fail_unregister_permanently) return CMX_E_BUSY;
        if (state->unregister_busy_remaining > 0) {
            --state->unregister_busy_remaining;
            return CMX_E_BUSY;
        }
        return state->regions.erase(memory) == 1 ? CMX_OK : CMX_E_INVALID_ARGUMENT;
    };
    api.kvb_query = [state](uint64_t client, const CmxKvbIdC* kvbs,
                            uint32_t nr, uint32_t timeout_ms,
                            CmxKvbQueryResultC* out) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (!state->CheckMetaOwnerLocked()) return CMX_E_INTERNAL;
        if (timeout_ms == 0) state->saw_zero_timeout = true;
        if (client != state->client_handle || !kvbs || nr == 0 ||
            timeout_ms == 0 || !out) {
            return CMX_E_INVALID_ARGUMENT;
        }
        ++state->query_calls;
        if (state->immutable_mode) return CMX_E_UNSUPPORTED;
        for (uint32_t i = 0; i < nr; ++i) {
            const auto it =
                state->objects.find(MockCmxClientState::KvbKeyString(kvbs[i]));
            if (it == state->objects.end()) {
                out[i] = {CMX_KVB_MISSING, 0, 0};
            } else {
                out[i] = {CMX_KVB_COMMITTED, 0, it->second.size()};
            }
        }
        return CMX_OK;
    };

    api.kvb_query_known_layout = [state](
        uint64_t client, const CmxKvbIdC* kvbs, const uint32_t* lengths,
        uint32_t nr, uint32_t timeout_ms, CmxKvbQueryResultC* out,
        uint64_t* receipt) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (timeout_ms == 0) state->saw_zero_timeout = true;
        if (!state->CheckMetaOwnerLocked() || !state->immutable_mode ||
            client != state->client_handle || !kvbs || !lengths || nr == 0 ||
            timeout_ms == 0 || !out || receipt != nullptr) {
            return CMX_E_INVALID_ARGUMENT;
        }
        ++state->query_calls;
        for (uint32_t i = 0; i < nr; ++i) {
            const auto found = state->objects.find(
                MockCmxClientState::KvbKeyString(kvbs[i]));
            out[i] = found != state->objects.end() &&
                             found->second.size() == lengths[i]
                         ? CmxKvbQueryResultC{CMX_KVB_COMMITTED, 0, lengths[i]}
                         : CmxKvbQueryResultC{CMX_KVB_MISSING, 0, 0};
        }
        return CMX_OK;
    };

    auto track_active_range = [state](uint64_t op_id, uint64_t start,
                                      uint64_t length) {
        const uint64_t end = start + length;
        for (const auto& [existing_op, range] : state->active_ranges) {
            (void)existing_op;
            if (start < range.second && range.first < end) {
                state->detected_buffer_overlap = true;
            }
        }
        state->active_ranges.emplace(op_id, std::make_pair(start, end));
        state->peak_active_ops =
            std::max(state->peak_active_ops, state->active_ranges.size());
    };

    auto do_save = [state, track_active_range](uint64_t client,
                                               const CmxKvbIoDescC* descs,
                                               uint32_t nr, uint32_t timeout_ms,
                                               uint64_t* out_op) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (!state->CheckDataOwnerLocked()) return CMX_E_INTERNAL;
        if (timeout_ms == 0) state->saw_zero_timeout = true;
        if (client != state->client_handle || !descs || nr != 1 ||
            timeout_ms == 0 || !out_op) {
            return CMX_E_INVALID_ARGUMENT;
        }
        if (state->completions.size() + state->inflight_ops.size() >=
            state->operation_capacity) {
            ++state->busy_returns;
            *out_op = 0;
            return CMX_E_BUSY;
        }
        auto reg = state->regions.find(descs[0].memory);
        if (reg == state->regions.end() ||
            descs[0].memory_offset + descs[0].length > reg->second.length) {
            return CMX_E_INVALID_ARGUMENT;
        }
        ++state->save_calls;
        if (state->fail_save_while_ready) return CMX_E_IO;
        const uint64_t op_id = state->next_op_id++;
        *out_op = op_id;
        track_active_range(op_id, reg->second.address + descs[0].memory_offset,
                           descs[0].length);
        if (state->force_quarantine_on_put) {
            state->client_state = CMX_CLIENT_QUARANTINED;
            state->completions.push_back({op_id, CMX_E_CLIENT_QUARANTINED, 0});
            return CMX_OK;
        }
        if (state->hang_next_put_until_cancelled) {
            state->inflight_ops.push_back(op_id);
            return CMX_OK;
        }
        const auto key = MockCmxClientState::KvbKeyString(descs[0].kvb);
        if (state->delay_completion_until_poll) {
            state->pending_io.emplace(
                op_id,
                MockCmxClientState::PendingIo{
                    true, key, reg->second.address + descs[0].memory_offset,
                    static_cast<size_t>(descs[0].length)});
        } else {
            const auto* ptr = reinterpret_cast<const char*>(
                reg->second.address + descs[0].memory_offset);
            state->objects[key] = std::string(ptr, descs[0].length);
        }
        state->completions.push_back({op_id, CMX_OK, 0});
        return CMX_OK;
    };
    api.kvb_save_v1 = do_save;

    auto do_load = [state, track_active_range](uint64_t client,
                                               const CmxKvbIoDescC* descs,
                                               uint32_t nr, uint32_t timeout_ms,
                                               uint64_t* out_op) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (!state->CheckDataOwnerLocked()) return CMX_E_INTERNAL;
        if (timeout_ms == 0) state->saw_zero_timeout = true;
        if (client != state->client_handle || !descs || !nr ||
            timeout_ms == 0 || !out_op) {
            return CMX_E_INVALID_ARGUMENT;
        }
        if (state->load_submit_delay_ms > 0) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(state->load_submit_delay_ms));
        }
        if (state->completions.size() + state->inflight_ops.size() >=
            state->operation_capacity) {
            ++state->busy_returns;
            *out_op = 0;
            return CMX_E_BUSY;
        }
        auto reg = state->regions.find(descs[0].memory);
        if (reg == state->regions.end() ||
            descs[0].memory_offset + descs[0].length > reg->second.length) {
            return CMX_E_INVALID_ARGUMENT;
        }
        ++state->load_calls;
        if (nr > 1) {
            const auto op = state->next_op_id++;
            *out_op = op;
            int32_t result = CMX_OK;
            for (uint32_t i = 0; i < nr; ++i) {
                const auto& d = descs[i];
                auto obj = state->objects.find(MockCmxClientState::KvbKeyString(d.kvb));
                if (d.memory != descs[0].memory ||
                    d.memory_offset + d.length > reg->second.length ||
                    obj == state->objects.end() || obj->second.size() != d.length) {
                    result = CMX_E_IO;
                    break;
                }
                std::memcpy(reinterpret_cast<void*>(reg->second.address + d.memory_offset),
                            obj->second.data(), d.length);
            }
            // Deliberately deliver groups in reverse order.
            state->completions.insert(state->completions.begin(), {op, result, 0});
            return CMX_OK;
        }
        auto it =
            state->objects.find(MockCmxClientState::KvbKeyString(descs[0].kvb));
        if (state->sync_io_error_on_load &&
            (it == state->objects.end() || it->second.size() != descs[0].length)) {
            return CMX_E_IO;
        }
        const uint64_t op_id = state->next_op_id++;
        *out_op = op_id;
        track_active_range(op_id, reg->second.address + descs[0].memory_offset,
                           descs[0].length);
        if (state->delay_completion_until_poll) {
            if (it == state->objects.end() ||
                it->second.size() != descs[0].length) {
                state->completions.push_back({op_id, CMX_E_IO, 0});
            } else {
                state->pending_io.emplace(
                    op_id,
                    MockCmxClientState::PendingIo{
                        false, MockCmxClientState::KvbKeyString(descs[0].kvb),
                        reg->second.address + descs[0].memory_offset,
                        static_cast<size_t>(descs[0].length)});
                state->completions.push_back({op_id, CMX_OK, 0});
            }
            return CMX_OK;
        }
        if (it == state->objects.end() ||
            it->second.size() != descs[0].length) {
            state->completions.push_back({op_id, CMX_E_IO, 0});
            return CMX_OK;
        }
        auto* dst = reinterpret_cast<char*>(
            reg->second.address + descs[0].memory_offset);
        std::memcpy(dst, it->second.data(), descs[0].length);
        state->completions.push_back({op_id, CMX_OK, 0});
        return CMX_OK;
    };
    api.kvb_load_v1 = do_load;
    api.client_poll = [state](uint64_t client, CmxKvbCompletionC* out,
                              uint32_t capacity,
                              uint32_t* out_nr) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (!state->CheckDataOwnerLocked()) return CMX_E_INTERNAL;
        ++state->poll_calls;
        if (client != state->client_handle || !out || capacity == 0 || !out_nr) {
            return CMX_E_INVALID_ARGUMENT;
        }
        if (state->fail_next_poll_rc != CMX_OK) {
            const int32_t rc = state->fail_next_poll_rc;
            state->fail_next_poll_rc = CMX_OK;
            return rc;
        }
        if (state->empty_polls_remaining > 0) {
            --state->empty_polls_remaining;
            *out_nr = 0;
            return CMX_OK;
        }
        const uint32_t take = std::min<uint32_t>(
            capacity, static_cast<uint32_t>(state->completions.size()));
        for (uint32_t i = 0; i < take; ++i) {
            // Delayed mode exercises terminals delivered out of submission
            // order.
            const size_t index = state->delay_completion_until_poll
                                     ? state->completions.size() - 1
                                     : 0;
            out[i] = state->completions[index];
            state->completions.erase(state->completions.begin() + index);
            if (auto pending = state->pending_io.find(out[i].op_id);
                pending != state->pending_io.end()) {
                const auto& io = pending->second;
                if (out[i].result == CMX_OK) {
                    auto* address = reinterpret_cast<char*>(io.address);
                    if (io.save) {
                        state->objects[io.key] =
                            std::string(address, io.length);
                    } else {
                        const auto& payload = state->objects.at(io.key);
                        std::memcpy(address, payload.data(), io.length);
                    }
                }
                state->pending_io.erase(pending);
            }
            state->active_ranges.erase(out[i].op_id);
            state->delivered_ops.push_back(out[i].op_id);
        }
        *out_nr = take;
        return CMX_OK;
    };
    api.kvb_cancel = [state](uint64_t client, uint64_t op_id) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (!state->CheckDataOwnerLocked()) return CMX_E_INTERNAL;
        if (client != state->client_handle) return CMX_E_STALE_HANDLE;
        ++state->cancel_calls;
        auto it = std::find(state->inflight_ops.begin(),
                            state->inflight_ops.end(), op_id);
        if (it != state->inflight_ops.end()) {
            state->inflight_ops.erase(it);
            state->completions.push_back({op_id, CMX_E_CANCELLED, 0});
        }
        return CMX_OK;
    };
    api.client_status = [state](uint64_t client, uint32_t* out_state) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (client != state->client_handle || !out_state) {
            return CMX_E_INVALID_ARGUMENT;
        }
        *out_state = state->client_state;
        return CMX_OK;
    };
    api.client_close = [state](uint64_t client, uint32_t timeout_ms) -> int32_t {
        std::lock_guard lock(state->mutex);
        if (!state->CheckDataOwnerLocked()) return CMX_E_INTERNAL;
        if (timeout_ms == 0) state->saw_zero_timeout = true;
        if (client != state->client_handle || timeout_ms == 0) {
            return CMX_E_INVALID_ARGUMENT;
        }
        ++state->close_calls;
        if (state->quarantine_on_close) {
            state->client_state = CMX_CLIENT_QUARANTINED;
            return CMX_E_CLIENT_QUARANTINED;
        }
        if (state->close_busy_remaining > 0) {
            --state->close_busy_remaining;
            return CMX_E_BUSY;
        }
        state->closed = true;
        state->client_state = CMX_CLIENT_CLOSED;
        return CMX_OK;
    };

    CmxMemoryOps mem_ops;
    mem_ops.alloc_dram = [state](size_t bytes) -> tl::expected<void*, ErrorCode> {
        std::lock_guard lock(state->mutex);
        ++state->dram_alloc_calls;
        void* ptr = nullptr;
        if (::posix_memalign(&ptr, 4096, bytes) != 0 || !ptr) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        state->dram_buffers.push_back(ptr);
        return ptr;
    };
    mem_ops.free_dram = [state](void* ptr) {
        if (!ptr) return;
        {
            std::lock_guard lock(state->mutex);
            EXPECT_TRUE(state->closed);
            ++state->dram_free_calls;
        }
        std::free(ptr);
    };
    return {std::move(api), std::move(mem_ops)};
}

CmxConfig MakeTestClientV1Config() {
    CmxConfig cfg;
    cfg.deployment_config_path = "/etc/cmx/deployment.yaml";
    cfg.bucket_name = "kv-bucket-a";
    cfg.instance_key = "compute-0-gpu-0";
    cfg.worker_id = "worker-0";
    cfg.staging_buffer_bytes = 4096;
    cfg.io_depth = 2;
    cfg.operation_timeout_ms = 500;
    cfg.close_timeout_ms = 500;
    cfg.poll_interval_us = 10;
    return cfg;
}

TEST(CmxObjectStorageAdapterTest, DefaultLimitsAcceptSglangLongKey) {
    auto driver = std::make_unique<FakeCmxDriver>();
    CmxObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::string key = "deepseek-ai-DeepSeek-V4-Flash_" +
        std::string(64, 'a') + "_dsv4ls_v1_cp8_0123456789abcdef_cp0_pp0_deepseek_v4_c4";
    EXPECT_TRUE(adapter.Put(key, std::span<const char>("data", 4)));
}

TEST(CmxClientSdkDriverTest, ProbeDetectsRemoteFailureWhileClientRemainsReady) {
    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto created = CreateCmxClientDriverWithApiForTesting(MakeTestClientV1Config(), api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    EXPECT_EQ(state->opened_ordinal, -1);
    state->fail_save_while_ready = true;
    EXPECT_FALSE(driver->CheckHealth());
    EXPECT_EQ(state->client_state, CMX_CLIENT_READY);
    state->fail_save_while_ready = false;
    EXPECT_TRUE(driver->CheckHealth());
}

TEST(CmxClientSdkDriverTest, ImmutableMissingObjectIsReconciled) {
    ScopedCmxEnv env({"CMX_V4_OBJECT_FORMAT"});
    env.Set("CMX_V4_OBJECT_FORMAT", "immutable-kv-v1");
    auto state = std::make_shared<MockCmxClientState>();
    state->immutable_mode = true;
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto config = MakeTestClientV1Config();
    auto created = CreateCmxClientDriverWithApiForTesting(config, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    std::string buffer(32, '\0');
    std::vector<CmxIoRequest> gets{{"missing-immutable", {{buffer.data(), buffer.size()}}, buffer.size()}};
    auto result = driver->BatchGet(gets);
    ASSERT_EQ(result.size(), 1u);
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(CmxConfigTest, SchedulingDefaultsAndBounds) {
    auto cfg = MakeTestClientV1Config();
    EXPECT_FALSE(cfg.enable_direct_dram_io);
    EXPECT_FALSE(cfg.enable_fg_priority);
    EXPECT_EQ(cfg.chunks_per_dispatch, 1u);
    EXPECT_EQ(cfg.submit_batch_size, 1u);
    EXPECT_EQ(cfg.max_inflight_batches, 0u);
    EXPECT_FALSE(cfg.enable_shared_window);
    EXPECT_EQ(cfg.max_active_batchgets, 4u);
    ASSERT_TRUE(cfg.Validate());
    for (auto member : {&CmxConfig::max_active_batchgets,
                        &CmxConfig::chunks_per_dispatch,
                        &CmxConfig::max_consecutive_fg_chunks,
                        &CmxConfig::submit_batch_size}) {
        auto invalid = cfg;
        invalid.*member = 0;
        EXPECT_FALSE(invalid.Validate());
    }
}

TEST(CmxClientSdkDriverTest, DirectSaveFirstSharesPoolAndPreservesAdmission) {
    constexpr size_t capacity = 1024 * 1024;
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, 4096, capacity), 0);
    std::shared_ptr<void> backing(raw, std::free);
    auto usage = std::make_shared<DfsBufferUsageTracker>(capacity);
    usage->ConfigureAdmission(capacity / 4, capacity / 4, capacity / 2);
    auto pool = ClientBufferAllocator::create(raw, capacity, "", nullptr,
                                               backing, usage);
    auto state = std::make_shared<MockCmxClientState>();
    state->delay_completion_until_poll = true;
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.enable_direct_dram_io = true;
    cfg.staging_buffer_bytes = 8192;
    std::vector<uint64_t> addresses;
    const auto save = api.kvb_save_v1;
    api.kvb_save_v1 = [&](uint64_t client, const CmxKvbIoDescC* descs,
                          uint32_t n, uint32_t timeout, uint64_t* op) {
        EXPECT_EQ(n, 1u);
        addresses.push_back(state->regions.at(descs->memory).address + descs->memory_offset);
        return save(client, descs, n, timeout, op);
    };
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    auto write = pool->allocate_aligned(4096, 4096, DfsBufferUsageKind::kWrite);
    auto pf = pool->allocate_aligned(4096, 4096, DfsBufferUsageKind::kPrefetch);
    ASSERT_TRUE(write);
    ASSERT_TRUE(pf);
    auto* src = static_cast<char*>(write->ptr());
    auto* dst = static_cast<char*>(pf->ptr());
    std::memcpy(src, "abcd", 4);
    std::memcpy(dst, "other", 5);
    const auto before = usage->Snapshot();
    ASSERT_GT(before.write_bytes, 0u);
    {
        std::vector<std::shared_ptr<BufferHandle>> leases{
            std::make_shared<BufferHandle>(std::move(*write))};
        cmx::WriteScope scope(pool, leases);
        // Only the first object is contiguous and has a write lease. The
        // second is inside the pool but not the leased allocation.
        std::vector<CmxIoRequest> puts{
            {"direct", {{src, 2}, {src + 2, 2}}, 4},
            {"unowned", {{dst, 5}}, 5},
            {"gap", {{src, 1}, {src + 3, 1}}, 2}};
        for (const auto& r : driver->BatchPut(puts)) ASSERT_TRUE(r);
        ASSERT_EQ(addresses.size(), 3u);
        EXPECT_EQ(addresses[0], reinterpret_cast<uintptr_t>(src));
        EXPECT_NE(addresses[1], reinterpret_cast<uintptr_t>(dst));
        EXPECT_NE(addresses[2], reinterpret_cast<uintptr_t>(src));
        EXPECT_EQ(usage->Snapshot().write_bytes, before.write_bytes);
        EXPECT_EQ(usage->Snapshot().prefetch_bytes, before.prefetch_bytes);
        EXPECT_FALSE(pool->allocate_aligned(capacity, 4096, DfsBufferUsageKind::kWrite));
        EXPECT_FALSE(pool->allocate_aligned(capacity / 2, 4096, DfsBufferUsageKind::kPrefetch));
    }
    EXPECT_EQ(usage->Snapshot().write_bytes, 0u);
    EXPECT_EQ(state->register_calls, 2u);
    std::vector<std::shared_ptr<BufferHandle>> views{
        std::make_shared<BufferHandle>(std::move(*pf))};
    cmx::UnifiedIoTarget target{pool, reinterpret_cast<uintptr_t>(raw), capacity, views};
    cmx::ReadClassScope read(true, &target);
    std::vector<CmxIoRequest> gets{{"direct", {{dst, 4}}, 4}};
    ASSERT_TRUE(driver->BatchGet(gets)[0]);
    EXPECT_EQ(std::string(dst, 4), "abcd");
    EXPECT_EQ(state->register_calls, 2u);
    driver->Shutdown();
    EXPECT_EQ(state->unregister_calls, 2u);
}

TEST(CmxClientSdkDriverTest, DirectSavePollFailureRetainsWriteSlot) {
    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.enable_direct_dram_io = true;
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    std::weak_ptr<BufferHandle> slot;
    {
        void* raw = nullptr;
        ASSERT_EQ(::posix_memalign(&raw, 4096, 65536), 0);
        std::shared_ptr<void> backing(raw, std::free);
        auto pool = ClientBufferAllocator::create(raw, 65536, "", nullptr, backing);
        auto allocation = pool->allocate_aligned(4096, 4096, DfsBufferUsageKind::kWrite);
        ASSERT_TRUE(allocation);
        auto handle = std::make_shared<BufferHandle>(std::move(*allocation));
        slot = handle;
        cmx::WriteScope scope(pool, {&handle, 1});
        state->hang_next_put_until_cancelled = true;
        state->fail_next_poll_rc = CMX_E_INTERNAL;
        std::vector<CmxIoRequest> puts{{"save-poll-error", {{handle->ptr(), 1}}, 1}};
        EXPECT_FALSE(driver->BatchPut(puts)[0]);
    }
    driver->Shutdown();
    EXPECT_FALSE(slot.expired());
}

TEST(CmxClientSdkDriverTest, SharedWindowRefillsBeforeDrainingAndRetriesBusy) {
    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.enable_direct_dram_io = cfg.enable_shared_window = true;
    cfg.submit_batch_size = 2;
    cfg.max_inflight_batches = 2;
    cfg.max_active_batchgets = 1;
    auto poll = api.client_poll;
    api.client_poll = [poll](uint64_t client, CmxKvbCompletionC* out,
                             uint32_t, uint32_t* count) {
        return poll(client, out, 1, count);
    };
    std::vector<size_t> pending;
    bool injected = false;
    auto load = api.kvb_load_v1;
    api.kvb_load_v1 = [&](uint64_t client, const CmxKvbIoDescC* descs,
                          uint32_t n, uint32_t ms, uint64_t* op) -> int32_t {
        pending.push_back(state->completions.size());
        if (n == 1 && !injected) {
            injected = true;
            return CMX_E_BUSY;
        }
        return load(client, descs, n, ms, op);
    };
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, 4096, 4096), 0);
    std::shared_ptr<void> pool(raw, std::free);
    auto* data = static_cast<char*>(raw);
    std::vector<std::shared_ptr<BufferHandle>> views{
        std::make_shared<BufferHandle>(raw, 4096, [pool] {})};
    cmx::UnifiedIoTarget target{pool, reinterpret_cast<uintptr_t>(raw), 4096, views};
    cmx::ReadClassScope scope(false, &target);
    std::vector<CmxIoRequest> reads;
    for (size_t i = 0; i < 6; ++i) {
        data[i] = 'a' + i;
        reads.push_back({"shared-" + std::to_string(i), {{data + i, 1}}, 1});
    }
    for (auto& r : driver->BatchPut(reads)) ASSERT_TRUE(r);
    std::memset(data, '?', 6);
    for (auto& r : driver->BatchGet(reads)) ASSERT_TRUE(r);
    EXPECT_EQ(pending, (std::vector<size_t>{0, 1, 1}));
    EXPECT_EQ(std::string(data, 6), "abcdef");
    reads[1].provider_key = "missing";
    std::memset(data, '?', 6);
    auto results = driver->BatchGet(reads);
    EXPECT_TRUE(injected);
    ASSERT_FALSE(results[1]);
    EXPECT_EQ(results[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(std::string(data, 6), "a?cdef");
}

TEST(CmxClientSdkDriverTest, SharedTimeoutCancelsAndDrainsBeforeWrite) {
    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.enable_direct_dram_io = cfg.enable_shared_window = true;
    cfg.operation_timeout_ms = 50;
    bool drained = false;
    auto poll = api.client_poll;
    api.client_poll = [&](uint64_t client, CmxKvbCompletionC* out,
                          uint32_t cap, uint32_t* count) -> int32_t {
        if (state->load_calls && !state->cancel_calls) {
            *count = 0;
            return CMX_OK;
        }
        const auto rc = poll(client, out, cap, count);
        if (state->cancel_calls && *count) drained = true;
        return rc;
    };
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, 4096, 4096), 0);
    std::shared_ptr<void> pool(raw, std::free);
    std::vector<std::shared_ptr<BufferHandle>> views{
        std::make_shared<BufferHandle>(raw, 4096, [pool] {})};
    cmx::UnifiedIoTarget target{pool, reinterpret_cast<uintptr_t>(raw), 4096, views};
    cmx::ReadClassScope scope(false, &target);
    std::vector<CmxIoRequest> requests{{"timeout", {{raw, 1}}, 1}};
    auto results = driver->BatchGet(requests);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(state->cancel_calls, 1u);
    EXPECT_TRUE(drained);
    *static_cast<char*>(raw) = 'X';
    EXPECT_TRUE(driver->BatchPut(requests)[0]);
}

TEST(CmxClientSdkDriverTest, SharedWindowRoutesConcurrentPrefetchAndForeground) {
    auto state = std::make_shared<MockCmxClientState>();
    state->delay_completion_until_poll = true;
    auto [api, mem] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.enable_direct_dram_io = cfg.enable_shared_window = true;
    cfg.enable_fg_priority = true;
    cfg.operation_timeout_ms = 2000;
    std::promise<void> submitted;
    auto ready = submitted.get_future();
    bool notified = false, overlapped = false;
    auto poll = api.client_poll;
    api.client_poll = [&](uint64_t client, CmxKvbCompletionC* out,
                          uint32_t cap, uint32_t* count) -> int32_t {
        if (state->load_calls == 1 && state->cancel_calls == 0) {
            if (!notified) {
                notified = true;
                submitted.set_value();
            }
            *count = 0;
            return CMX_OK;
        }
        if (state->completions.size() == 2) overlapped = true;
        return poll(client, out, cap, count);
    };
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    void* raw = nullptr;
    ASSERT_EQ(::posix_memalign(&raw, 4096, 8192), 0);
    std::shared_ptr<void> pool(raw, std::free);
    auto* data = static_cast<char*>(raw);
    data[0] = 'A';
    data[4096] = 'B';
    std::vector<CmxIoRequest> writes{{"pf", {{data, 1}}, 1},
                                     {"fg", {{data + 4096, 1}}, 1}};
    for (auto& r : driver->BatchPut(writes)) ASSERT_TRUE(r);
    data[0] = data[4096] = '?';
    auto read = [&](size_t i) {
        std::vector<std::shared_ptr<BufferHandle>> views{
            std::make_shared<BufferHandle>(data + i * 4096, 4096, [pool] {})};
        cmx::UnifiedIoTarget target{pool, reinterpret_cast<uintptr_t>(raw), 8192, views};
        cmx::ReadClassScope scope(i == 0, &target);
        return driver->BatchGet(std::span<const CmxIoRequest>(&writes[i], 1));
    };
    auto pf = std::async(std::launch::async, read, 0);
    ASSERT_EQ(ready.wait_for(std::chrono::seconds(1)), std::future_status::ready);
    auto fg = read(1);
    auto result = pf.get();
    ASSERT_TRUE(result[0]);
    ASSERT_TRUE(fg[0]);
    EXPECT_TRUE(overlapped);
    EXPECT_EQ(data[0], 'A');
    EXPECT_EQ(data[4096], 'B');
}

TEST(CmxClientSdkDriverTest, UnifiedDramLoadUsesPoolAndPreservesFixedWindows) {
    for (bool enabled : {false, true}) {
        SCOPED_TRACE(enabled);
        auto state = std::make_shared<MockCmxClientState>();
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        auto cfg = MakeTestClientV1Config();
        cfg.enable_direct_dram_io = enabled;
        cfg.staging_buffer_bytes = 4 * 4096;
        cfg.submit_batch_size = 2;
        cfg.max_inflight_batches = 2;
        void* raw = nullptr;
        ASSERT_EQ(::posix_memalign(&raw, 4096, 5 * 4096), 0);
        std::shared_ptr<void> pool(raw, std::free);
        std::vector<std::shared_ptr<BufferHandle>> views{
            std::make_shared<BufferHandle>(raw, 5 * 4096, [pool] {})};
        cmx::UnifiedIoTarget target{pool, reinterpret_cast<uintptr_t>(raw),
                                      5 * 4096, views};
        std::vector<uint64_t> addresses;
        const auto load = api.kvb_load_v1;
        api.kvb_load_v1 = [&](uint64_t client, const CmxKvbIoDescC* descs,
                              uint32_t n, uint32_t timeout, uint64_t* op) {
            for (uint32_t i = 0; i < n; ++i) {
                const auto& d = descs[i];
                addresses.push_back(state->regions.at(d.memory).address + d.memory_offset);
            }
            return load(client, descs, n, timeout, op);
        };
        auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        ASSERT_TRUE(driver->Init());
        auto* data = static_cast<char*>(raw);
        std::vector<CmxIoRequest> reads;
        for (size_t i = 0; i < 5; ++i) {
            data[i * 4096] = 'A' + i;
            reads.push_back({"direct-" + std::to_string(i), {{data + i * 4096, 1}}, 1});
        }
        for (const auto& r : driver->BatchPut(reads)) ASSERT_TRUE(r);
        for (bool pf : {true, false}) {
            cmx::ReadClassScope scope(pf, &target);
            addresses.clear();
            std::memset(data, '?', target.bytes);
            auto before = state->load_calls;
            for (const auto& r : driver->BatchGet(reads)) ASSERT_TRUE(r);
            EXPECT_EQ(state->load_calls - before, 3u);
            ASSERT_EQ(addresses.size(), 5u);
            for (size_t i = 0; i < 5; ++i) {
                EXPECT_EQ(addresses[i] == target.base + i * 4096, enabled);
                EXPECT_EQ(data[i * 4096], 'A' + i);
                EXPECT_EQ(data[i * 4096 + 1], '?');
            }
        }
        if (enabled) {
            cmx::ReadClassScope scope(true, &target);
            const auto key = reads[1].provider_key;
            reads[1].provider_key = "missing-direct";
            std::memset(data, '?', target.bytes);
            const auto results = driver->BatchGet(reads);
            ASSERT_EQ(results.size(), reads.size());
            EXPECT_FALSE(results[1]);  // Failed destinations are not consumable.
            for (size_t i : {0, 2, 3, 4}) {
                ASSERT_TRUE(results[i]);
                EXPECT_EQ(data[i * 4096], 'A' + i);
            }
            reads[1].provider_key = key;
        }
        EXPECT_EQ(state->register_calls, enabled ? 2u : 1u);
        // Outside L4 even an address in the registered range must be staged.
        addresses.clear();
        for (const auto& r : driver->BatchGet(reads)) ASSERT_TRUE(r);
        ASSERT_FALSE(addresses.empty());
        EXPECT_NE(addresses.front(), target.base);
        driver->Shutdown();
        EXPECT_EQ(state->unregister_calls, enabled ? 2u : 1u);
    }
}

TEST(CmxClientSdkDriverTest, DirectWindowsIgnoreStagingAndRefusalReplans) {
    // Three 4 KiB objects and one 8 KiB object. A staged plan can fit
    // only one small object at a time and must reject the large one.
    for (bool refuse : {false, true}) {
        SCOPED_TRACE(refuse);
        auto state = std::make_shared<MockCmxClientState>();
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        const auto reg = api.mem_register_dram_v1;
        constexpr size_t capacity = 64 * 1024;
        api.mem_register_dram_v1 = [=](uint64_t client, const CmxMemRegionC* region,
                                       uint64_t* handle) -> int32_t {
            if (refuse && region->length == capacity) return CMX_E_UNSUPPORTED;
            return reg(client, region, handle);
        };
        auto cfg = MakeTestClientV1Config();
        cfg.enable_direct_dram_io = true;
        cfg.io_depth = 2;
        cfg.submit_batch_size = 2;
        cfg.max_inflight_batches = 2;
        cfg.staging_buffer_bytes = 4096;
        auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        ASSERT_TRUE(driver->Init());
        EXPECT_EQ(driver->MaxValueSize(), cfg.max_value_size);
        void* raw = nullptr;
        ASSERT_EQ(::posix_memalign(&raw, 4096, capacity), 0);
        std::shared_ptr<void> backing(raw, std::free);
        auto pool = ClientBufferAllocator::create(raw, capacity, "", nullptr, backing);
        std::vector<std::shared_ptr<BufferHandle>> views{
            std::make_shared<BufferHandle>(raw, capacity, [backing] {})};
        auto* base = static_cast<char*>(raw);
        std::vector<CmxIoRequest> requests;
        for (size_t i = 0; i < 4; ++i) {
            const size_t length = i == 1 ? 8192 : 4096;
            auto* ptr = base + i * 8192;
            std::memset(ptr, 'a' + i, length);
            requests.push_back({"size-" + std::to_string(i), {{ptr, length}}, length});
        }
        {
            cmx::WriteScope write(pool, views);
            auto before = state->poll_calls;
            auto results = driver->BatchPut(requests);
            ASSERT_EQ(results.size(), 4u);
            for (size_t i = 0; i < 4; ++i)
                EXPECT_EQ(bool(results[i]), !refuse || i != 1);
            EXPECT_EQ(state->poll_calls - before, refuse ? 3u : 2u);
        }
        std::memset(raw, '?', capacity);
        cmx::UnifiedIoTarget target{pool, reinterpret_cast<uintptr_t>(raw), capacity, views};
        cmx::ReadClassScope read(true, &target);
        auto before = state->poll_calls;
        const auto loads = state->load_calls;
        auto results = driver->BatchGet(requests);
        ASSERT_EQ(results.size(), 4u);
        EXPECT_EQ(state->poll_calls - before, refuse ? 3u : 1u);
        EXPECT_EQ(state->load_calls - loads, refuse ? 3u : 2u);
        for (size_t i = 0; i < 4; ++i) {
            const bool rejected = refuse && i == 1;
            EXPECT_EQ(bool(results[i]), !rejected);
            if (rejected) {
                ASSERT_FALSE(results[i]);
                EXPECT_EQ(results[i].error(), ErrorCode::INVALID_PARAMS);
            }
            EXPECT_EQ(std::string(base + i * 8192, requests[i].size),
                      std::string(requests[i].size, rejected ? '?' : 'a' + i));
        }
        if (!refuse) {
            // Direct / staged / direct: one unowned destination must not
            // force its oversized neighbor through the small staging pool.
            std::string outside(4096, '?');
            requests[2].slices.front().ptr = outside.data();
            std::memset(raw, '?', capacity);
            before = state->poll_calls;
            for (const auto& r : driver->BatchGet(requests)) ASSERT_TRUE(r);
            EXPECT_EQ(state->poll_calls - before, 3u);
            EXPECT_EQ(outside, std::string(4096, 'c'));
            EXPECT_EQ(base[8192], 'b');
            EXPECT_EQ(base[16384], '?');
            EXPECT_EQ(base[24576], 'd');
        }
    }
}

TEST(CmxClientSdkDriverTest, UnifiedRegistrationRefusalFallsBackToStaging) {
    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    const auto reg = api.mem_register_dram_v1;
    unsigned attempts = 0;
    api.mem_register_dram_v1 = [&](uint64_t client, const CmxMemRegionC* region,
                                   uint64_t* handle) -> int32_t {
        if (++attempts > 1) return CMX_E_UNSUPPORTED;
        return reg(client, region, handle);
    };
    auto cfg = MakeTestClientV1Config();
    cfg.enable_direct_dram_io = true;
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    void* ptr = nullptr;
    ASSERT_EQ(::posix_memalign(&ptr, 4096, 4096), 0);
    std::shared_ptr<void> pool(ptr, std::free);
    std::vector<std::shared_ptr<BufferHandle>> views{
        std::make_shared<BufferHandle>(ptr, 4096, [pool] {})};
    cmx::UnifiedIoTarget target{pool, reinterpret_cast<uintptr_t>(ptr), 4096, views};
    cmx::ReadClassScope scope(true, &target);
    auto* data = static_cast<char*>(ptr);
    std::vector<CmxIoRequest> reads{{"fallback", {{data, 1}}, 1}};
    *data = 'X';
    ASSERT_TRUE(driver->BatchPut(reads)[0]);
    for (int i = 0; i < 2; ++i) {
        *data = '?';
        ASSERT_TRUE(driver->BatchGet(reads)[0]);
        EXPECT_EQ(*data, 'X');
    }
    EXPECT_EQ(attempts, 2u);
    EXPECT_FALSE(target.Contains(data + 4095, 2));
    EXPECT_TRUE(target.Contains(data + 4095, 1));
}

TEST(CmxClientSdkDriverTest, FailedDirectPollPinsViewAfterShutdown) {
    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.enable_shared_window = true;
    cfg.enable_direct_dram_io = true;
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    std::weak_ptr<void> slot;
    {
        void* ptr = nullptr;
        ASSERT_EQ(::posix_memalign(&ptr, 4096, 4096), 0);
        std::shared_ptr<void> pool(ptr, std::free);
        std::vector<std::shared_ptr<BufferHandle>> views{
            std::make_shared<BufferHandle>(ptr, 4096, [pool] {})};
        slot = views.front();
        cmx::UnifiedIoTarget target{pool, reinterpret_cast<uintptr_t>(ptr), 4096, views};
        cmx::ReadClassScope scope(false, &target);
        std::vector<CmxIoRequest> reads{{"poll-error", {{ptr, 1}}, 1}};
        state->fail_next_poll_rc = CMX_E_INTERNAL;
        EXPECT_FALSE(driver->BatchGet(reads)[0]);
    }
    driver->Shutdown();
    EXPECT_FALSE(slot.expired());
    EXPECT_FALSE(driver->CheckHealth());
}

TEST(CmxClientSdkDriverTest, FixedLoadWindowAndBoundedSingleRetries) {
    for (uint32_t window : {0u, 1u, 2u, 8u}) {
        SCOPED_TRACE(window);
        auto state = std::make_shared<MockCmxClientState>();
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        auto cfg = MakeTestClientV1Config();
        cfg.io_depth = 2;
        cfg.staging_buffer_bytes = 6 * 4096;
        cfg.submit_batch_size = 3;
        cfg.max_inflight_batches = window;
        auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        ASSERT_TRUE(driver->Init());
        std::string data = "abcdefg";
        std::vector<CmxIoRequest> requests;
        for (size_t i = 0; i < data.size(); ++i) {
            requests.push_back({"win-" + std::to_string(i), {{&data[i], 1}}, 1});
        }
        const auto put_start = state->poll_calls;
        for (const auto& r : driver->BatchPut(requests)) ASSERT_TRUE(r);
        EXPECT_EQ(state->poll_calls - put_start, 4u);
        const auto start = state->poll_calls;
        const auto loads = state->load_calls;
        std::fill(data.begin(), data.end(), '?');
        for (const auto& r : driver->BatchGet(requests)) ASSERT_TRUE(r);
        EXPECT_EQ(data, "abcdefg");
        EXPECT_EQ(state->load_calls - loads, window ? 3u : 4u);
        EXPECT_EQ(state->poll_calls - start, !window ? 4u : window == 1 ? 3u : 2u);

        // Both groups fail. Unbounded retry would issue six single LOADs.
        state->operation_capacity = window == 1 ? 1 : 2;
        requests[1].provider_key = "missing-one";
        requests[4].provider_key = "missing-two";
        std::fill(data.begin(), data.end(), '?');
        const auto results = driver->BatchGet(requests);
        ASSERT_EQ(results.size(), data.size());
        for (size_t i = 0; i < results.size(); ++i)
            EXPECT_EQ(static_cast<bool>(results[i]), i != 1 && i != 4);
        EXPECT_EQ(data, "a?cd?fg");
        EXPECT_EQ(state->busy_returns, 0u);
    }
}

TEST(CmxClientSdkDriverTest, GroupedReadTailAndMissingMember) {
    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.io_depth = 4;
    cfg.staging_buffer_bytes = 4 * 4096;
    cfg.submit_batch_size = 2;
    cfg.chunks_per_dispatch = 2;
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    std::string data = "abcde";
    std::vector<CmxIoRequest> requests;
    for (size_t i = 0; i < data.size(); ++i) {
        requests.push_back({"group-" + std::to_string(i), {{&data[i], 1}}, 1});
    }
    for (const auto& r : driver->BatchPut(requests)) ASSERT_TRUE(r);
    cmx::ReadClassScope scope(true);
    std::fill(data.begin(), data.end(), '?');
    const auto before = state->load_calls;
    for (const auto& r : driver->BatchGet(requests)) ASSERT_TRUE(r);
    EXPECT_EQ(state->load_calls - before, 3u);
    EXPECT_EQ(data, "abcde");
    requests[1].provider_key = "missing";
    std::fill(data.begin(), data.end(), '?');
    state->operation_capacity = 1;
    auto results = driver->BatchGet(requests);
    ASSERT_EQ(results.size(), 5u);
    EXPECT_FALSE(results[1]);
    for (size_t i : {0, 2, 3, 4}) EXPECT_TRUE(results[i]);
    EXPECT_EQ(data, "a?cde");
    EXPECT_GT(state->busy_returns, 0u);
}

TEST(CmxClientSdkDriverTest, MixedLengthDramReadsAlignSlotsAndAccountForPadding) {
    ScopedCmxEnv env({"CMX_V4_OBJECT_FORMAT"});
    env.Set("CMX_V4_OBJECT_FORMAT", "immutable-kv-v1");
    auto state = std::make_shared<MockCmxClientState>();
    state->immutable_mode = true;
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.staging_buffer_bytes = 12288;
    cfg.io_depth = 3;
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    std::vector<std::string> values{std::string(1800, 'A'),
                                   std::string(4097, 'B'),
                                   std::string(4096, 'C')};
    std::vector<CmxIoRequest> writes;
    std::vector<CmxIoRequest> reads;
    auto restored = values;
    for (size_t i = 0; i < values.size(); ++i) {
        const auto key = "aligned-" + std::to_string(i);
        writes.push_back(
            {key, {{values[i].data(), values[i].size()}}, values[i].size()});
        restored[i].assign(values[i].size(), '\0');
        reads.push_back(
            {key, {{restored[i].data(), restored[i].size()}}, restored[i].size()});
    }
    for (const auto& result : driver->BatchPut(writes)) ASSERT_TRUE(result);
    for (const auto& result : driver->BatchGet(reads)) EXPECT_TRUE(result);
    EXPECT_EQ(restored, values);
}

TEST(CmxClientSdkDriverTest, CmxClientCAbiLayoutMatchesV1Contract) {
    EXPECT_EQ(sizeof(CmxWorkerContextC), 24u);
    EXPECT_EQ(sizeof(CmxMemRegionC), 16u);
    EXPECT_EQ(sizeof(CmxKvbIdC), 32u);
    EXPECT_EQ(sizeof(CmxKvbQueryResultC), 16u);
    EXPECT_EQ(sizeof(CmxKvbIoDescC), 72u);
    EXPECT_EQ(sizeof(CmxKvbCompletionC), 16u);
}

TEST(CmxClientSdkDriverTest, ConfigLoadsClientV1FieldsAndValidatesBounds) {
    ScopedCmxEnv env({
        "MOONCAKE_CMX_SDK_LIBRARY",
        "MOONCAKE_CMX_DEPLOYMENT_CONFIG",
        "MOONCAKE_CMX_BUCKET_NAME",
        "MOONCAKE_CMX_INSTANCE_KEY",
        "MOONCAKE_CMX_WORKER_ID",
        "MOONCAKE_CMX_STAGING_BUFFER_BYTES",
        "MOONCAKE_CMX_CLOSE_TIMEOUT_MS",
        "MOONCAKE_CMX_POLL_INTERVAL_US",
    });

    const auto yaml_path = std::filesystem::temp_directory_path() /
                           ("cmx_v1_cfg_" + std::to_string(::getpid()) + ".yaml");
    {
        std::ofstream out(yaml_path);
        out << "sdk_library_path: /opt/cmx/libcmx_sdk.so\n"
            << "deployment_config_path: /etc/cmx/deploy.yaml\n"
            << "bucket_name: sglang-bucket\n"
            << "instance_key: node0-gpu0\n"
            << "worker_id: rank0\n"
            << "staging_buffer_bytes: 8192\n"
            << "close_timeout_ms: 2500\n"
            << "poll_interval_us: 25\n";
    }
    struct Guard {
        std::filesystem::path p;
        ~Guard() {
            std::error_code ec;
            std::filesystem::remove(p, ec);
        }
    } guard{yaml_path};

    auto loaded = LoadCmxConfig(yaml_path.string());
    ASSERT_TRUE(loaded);
    EXPECT_EQ(loaded->sdk_library_path, "/opt/cmx/libcmx_sdk.so");
    EXPECT_EQ(loaded->deployment_config_path, "/etc/cmx/deploy.yaml");
    EXPECT_EQ(loaded->bucket_name, "sglang-bucket");
    EXPECT_EQ(loaded->instance_key, "node0-gpu0");
    EXPECT_EQ(loaded->worker_id, "rank0");
    EXPECT_EQ(loaded->staging_buffer_bytes, 8192u);
    EXPECT_EQ(loaded->close_timeout_ms, 2500u);
    EXPECT_EQ(loaded->poll_interval_us, 25u);

    CmxConfig bad = *loaded;
    EXPECT_TRUE(bad.Validate());

    bad = *loaded;
    bad.staging_buffer_bytes = 5000;
    EXPECT_FALSE(bad.Validate());

    bad = *loaded;
    bad.close_timeout_ms = 0;
    EXPECT_FALSE(bad.Validate());

    bad = *loaded;
    bad.poll_interval_us = 0;
    EXPECT_FALSE(bad.Validate());
}

TEST(CmxClientSdkDriverTest,
     V1DramRoundTripEnforcesOwnerThreadsAndMissDisambiguation) {
    ScopedCmxEnv rank_env(
        {"LOCAL_RANK", "RANK", "CUDA_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES"});
    rank_env.Set("LOCAL_RANK", "3");
    rank_env.Set("RANK", "11");
    rank_env.Set("CUDA_VISIBLE_DEVICES", "3");

    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.instance_key = "compute-0-gpu-{visible_device}";
    cfg.worker_id = "rank-{rank}-pid-{pid}";
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());
    EXPECT_EQ(state->opened_instance_key, "compute-0-gpu-3");
    EXPECT_EQ(state->opened_worker_id,
              "rank-11-pid-" + std::to_string(::getpid()));

    // Execute across two separate caller threads to prove internal owner
    // threads serialize SDK calls cleanly onto fixed OS threads.
    std::string p1(1800, 'X');
    std::string p2(1800, 'Y');
    std::string p3(1800, 'Z');
    std::thread writer([&] {
        std::vector<CmxIoRequest> puts{
            {"k1", {{p1.data(), p1.size()}}, p1.size()},
            {"k2", {{p2.data(), p2.size()}}, p2.size()},
            {"k3", {{p3.data(), p3.size()}}, p3.size()},
        };
        auto put_res = driver->BatchPut(puts);
        ASSERT_EQ(put_res.size(), 3u);
        EXPECT_TRUE(put_res[0]);
        EXPECT_TRUE(put_res[1]);
        EXPECT_TRUE(put_res[2]);
    });
    writer.join();

    std::string g1(1800, '\0');
    std::string g2(1800, '\0');
    std::string g3(1800, '\0');
    std::string g_miss(16, '\0');
    std::vector<CmxIoRequest> gets{
        {"k1", {{g1.data(), g1.size()}}, g1.size()},
        {"k2", {{g2.data(), g2.size()}}, g2.size()},
        {"k3", {{g3.data(), g3.size()}}, g3.size()},
        {"missing", {{g_miss.data(), g_miss.size()}}, g_miss.size()},
    };
    auto get_res = driver->BatchGet(gets);
    ASSERT_EQ(get_res.size(), 4u);
    EXPECT_TRUE(get_res[0]);
    EXPECT_TRUE(get_res[1]);
    EXPECT_TRUE(get_res[2]);
    ASSERT_FALSE(get_res[3]);
    EXPECT_EQ(get_res[3].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(g1, p1);
    EXPECT_EQ(g2, p2);
    EXPECT_EQ(g3, p3);

    auto exists = driver->Exists("k1");
    ASSERT_TRUE(exists);
    EXPECT_TRUE(*exists);
    auto not_exists = driver->Exists("missing");
    ASSERT_TRUE(not_exists);
    EXPECT_FALSE(*not_exists);
    EXPECT_TRUE(driver->CheckHealth());

    driver->Shutdown();
    EXPECT_TRUE(state->closed);
    EXPECT_EQ(state->dram_free_calls, 1u);
    EXPECT_GE(state->save_calls, 3u);
    EXPECT_GE(state->load_calls, 3u);
    EXPECT_GE(state->query_calls, 2u);
}

TEST(CmxClientSdkDriverTest, V1DramPathRetriesBusyAndReusesRegisteredStaging) {
    ScopedCmxEnv env({"CMX_V4_OBJECT_FORMAT"});
    env.Set("CMX_V4_OBJECT_FORMAT", "immutable-kv-v1");
    auto state = std::make_shared<MockCmxClientState>();
    state->immutable_mode = true;
    state->operation_capacity = 1;
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.io_depth = 3;
    cfg.staging_buffer_bytes = 12288;
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());

    std::string val = "dram-payload-one";
    std::string val2 = "dram-payload-two";
    std::vector<CmxIoRequest> put_reqs{
        {"hk1", {{val.data(), val.size()}}, val.size()},
        {"hk2", {{val2.data(), val2.size()}}, val2.size()}};
    auto put_res = driver->BatchPut(put_reqs);
    ASSERT_EQ(put_res.size(), 2u);
    EXPECT_TRUE(put_res[0]);
    EXPECT_TRUE(put_res[1]);

    std::string out(val.size(), '\0');
    std::string out2(val2.size(), '\0');
    std::vector<CmxIoRequest> get_reqs{
        {"hk1", {{out.data(), out.size()}}, out.size()},
        {"hk2", {{out2.data(), out2.size()}}, out2.size()}};
    auto get_res = driver->BatchGet(get_reqs);
    ASSERT_EQ(get_res.size(), 2u);
    EXPECT_TRUE(get_res[0]);
    EXPECT_TRUE(get_res[1]);
    EXPECT_EQ(out, val);
    EXPECT_EQ(out2, val2);

    EXPECT_GE(state->busy_returns, 2u);
    EXPECT_GE(state->poll_calls, 2u);
    EXPECT_EQ(state->load_calls, 2u);
    EXPECT_EQ(state->dram_alloc_calls, 1u);
    EXPECT_FALSE(state->detected_buffer_overlap);
    EXPECT_FALSE(state->saw_zero_timeout);

    driver->Shutdown();
    EXPECT_EQ(state->dram_free_calls, 1u);

    // Pipelined operation_capacity=2 with io_depth=4: consumes terminal
    // completions on BUSY and retries remaining requests without overlap.
    {
        auto pipe_state = std::make_shared<MockCmxClientState>();
        pipe_state->operation_capacity = 2;
        auto [pipe_api, pipe_mem] = MakeMockCmxApiAndMemory(pipe_state);
        auto pipe_cfg = MakeTestClientV1Config();
        pipe_cfg.io_depth = 4;
        pipe_cfg.staging_buffer_bytes = 16384;
        auto pipe_created =
            CreateCmxClientDriverWithApiForTesting(pipe_cfg, pipe_api, pipe_mem);
        ASSERT_TRUE(pipe_created);
        auto pipe_driver = std::move(*pipe_created);
        ASSERT_TRUE(pipe_driver->Init());

        std::vector<std::string> vals{"p0", "p1", "p2", "p3"};
        std::vector<CmxIoRequest> puts;
        for (size_t i = 0; i < vals.size(); ++i) {
            puts.push_back({"pk-" + std::to_string(i),
                            {{vals[i].data(), vals[i].size()}},
                            vals[i].size()});
        }
        for (const auto& res : pipe_driver->BatchPut(puts)) {
            EXPECT_TRUE(res);
        }
        EXPECT_LE(pipe_state->peak_active_ops, 2u);
        EXPECT_GE(pipe_state->busy_returns, 1u);
        EXPECT_FALSE(pipe_state->detected_buffer_overlap);
        EXPECT_FALSE(pipe_state->saw_zero_timeout);
        pipe_driver->Shutdown();
        EXPECT_EQ(pipe_state->dram_free_calls, 1u);
    }
}

TEST(CmxClientSdkDriverTest,
     DelayedSdkAccessKeepsEachDramSliceUntilPollConsumesItsTerminal) {
    auto state = std::make_shared<MockCmxClientState>();
    state->operation_capacity = 2;
    state->delay_completion_until_poll = true;
    state->empty_polls_remaining = 2;
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.io_depth = 4;
    cfg.staging_buffer_bytes = 16384;
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());

    std::vector<std::string> payloads{"async-save-0", "async-save-1",
                                      "async-save-2", "async-save-3"};
    std::vector<CmxIoRequest> puts;
    for (size_t i = 0; i < payloads.size(); ++i) {
        puts.push_back({"async-" + std::to_string(i),
                        {{payloads[i].data(), payloads[i].size()}},
                        payloads[i].size()});
    }
    for (const auto& result : driver->BatchPut(puts)) EXPECT_TRUE(result);
    ASSERT_TRUE(state->active_ranges.empty());
    ASSERT_EQ(state->dram_buffers.size(), 1u);
    // Make a premature LOAD copy observe poison rather than the SAVE payload.
    std::memset(state->dram_buffers.front(), 0xa5, cfg.staging_buffer_bytes);

    std::vector<std::string> outputs(payloads.size());
    std::vector<CmxIoRequest> gets;
    for (size_t i = 0; i < payloads.size(); ++i) {
        outputs[i].resize(payloads[i].size());
        gets.push_back({"async-" + std::to_string(i),
                        {{outputs[i].data(), outputs[i].size()}},
                        outputs[i].size()});
    }
    for (const auto& result : driver->BatchGet(gets)) EXPECT_TRUE(result);
    EXPECT_EQ(outputs, payloads);
    ASSERT_EQ(state->delivered_ops.size(), 8u);
    EXPECT_GT(state->delivered_ops[0], state->delivered_ops[1]);
    EXPECT_TRUE(state->pending_io.empty());
    EXPECT_TRUE(state->active_ranges.empty());
    EXPECT_GE(state->busy_returns, 2u);
    EXPECT_FALSE(state->detected_buffer_overlap);

    driver->Shutdown();
    EXPECT_EQ(state->dram_free_calls, 1u);
}

TEST(CmxClientSdkDriverTest, DeploymentConfigLimitsBoundEffectiveIoDepth) {
    const auto deploy_path =
        std::filesystem::temp_directory_path() /
        ("cmx_deploy_ok_" + std::to_string(::getpid()) + ".json");
    {
        std::ofstream out(deploy_path);
        out << R"({
  "schema_version": 1,
  "namespace": {
    "mode": "single_namespace",
    "bucket_name": "kv-bucket-a",
    "pool_uuid": "00000000-0000-4000-8000-000000000001"
  },
  "common": {
    "cluster_manager_endpoint": "127.0.0.1:11001",
    "meta_endpoint": "127.0.0.1:32418",
    "route_insecure": true,
    "queue_depth": 8,
    "operation_capacity": 4,
    "max_descriptors": 1024,
    "max_restore_tasks": 2
  },
  "instances": {
    "compute-0-gpu-0": {
      "match": { "worker_id": "worker-0" },
      "sdk": {
        "rdma_device": "mlx5_0",
        "rdma_pci_bdf": "0000:2a:00.0",
        "rdma_port": 1,
        "provider_id": 101
      }
    }
  }
})";
    }
    struct Guard {
        std::filesystem::path p;
        ~Guard() {
            std::error_code ec;
            std::filesystem::remove(p, ec);
        }
    } guard{deploy_path};

    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.deployment_config_path = deploy_path.string();
    cfg.io_depth = 16;
    cfg.staging_buffer_bytes = 64 * 1024;
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());

    std::vector<std::string> vals(6, std::string(64, 'D'));
    std::vector<std::string> outs(6, std::string(64, '\0'));
    std::vector<CmxIoRequest> puts;
    std::vector<CmxIoRequest> gets;
    for (size_t i = 0; i < 6; ++i) {
        const std::string key = "bound-" + std::to_string(i);
        puts.push_back({key, {{vals[i].data(), vals[i].size()}}, vals[i].size()});
        gets.push_back({key, {{outs[i].data(), outs[i].size()}}, outs[i].size()});
    }
    for (const auto& r : driver->BatchPut(puts)) EXPECT_TRUE(r);
    for (const auto& r : driver->BatchGet(gets)) EXPECT_TRUE(r);
    EXPECT_EQ(outs, vals);
    EXPECT_LE(state->peak_active_ops, 2u);
    EXPECT_FALSE(state->detected_buffer_overlap);
    driver->Shutdown();

    // Legacy route_insecure_lab field and zero capacity limits are rejected.
    for (const std::string& bad_json : {
             std::string(
                 R"({"schema_version":1,"common":{"route_insecure_lab":true,"queue_depth":4,"operation_capacity":4,"max_restore_tasks":4}})"),
             std::string(
                 R"({"schema_version":1,"common":{"route_insecure":true,"queue_depth":4,"operation_capacity":4,"max_restore_tasks":0}})"),
         }) {
        const auto bad_path =
            std::filesystem::temp_directory_path() /
            ("cmx_deploy_bad_" + std::to_string(::getpid()) + ".json");
        {
            std::ofstream out(bad_path);
            out << bad_json;
        }
        Guard bad_guard{bad_path};
        auto bad_state = std::make_shared<MockCmxClientState>();
        auto [bad_api, bad_mem] = MakeMockCmxApiAndMemory(bad_state);
        auto bad_cfg = MakeTestClientV1Config();
        bad_cfg.deployment_config_path = bad_path.string();
        auto bad_driver =
            CreateCmxClientDriverWithApiForTesting(bad_cfg, bad_api, bad_mem);
        ASSERT_TRUE(bad_driver);
        auto init_res = (*bad_driver)->Init();
        ASSERT_FALSE(init_res);
        EXPECT_EQ(init_res.error(), ErrorCode::INVALID_PARAMS);
        EXPECT_FALSE(bad_state->open_called);
    }
}

TEST(CmxClientSdkDriverTest, RejectsUnalignedDramAllocation) {
    auto state = std::make_shared<MockCmxClientState>();
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    void* raw_base = nullptr;
    mem_ops.alloc_dram = [state, &raw_base](
                             size_t bytes) -> tl::expected<void*, ErrorCode> {
        std::lock_guard lock(state->mutex);
        ++state->dram_alloc_calls;
        if (::posix_memalign(&raw_base, 4096, bytes + 4096) != 0 ||
            !raw_base) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        return static_cast<uint8_t*>(raw_base) + 64;
    };
    mem_ops.free_dram = [state, &raw_base](void* ptr) {
        if (!ptr) return;
        {
            std::lock_guard lock(state->mutex);
            EXPECT_TRUE(state->closed);
            ++state->dram_free_calls;
        }
        std::free(raw_base);
        raw_base = nullptr;
    };
    auto created = CreateCmxClientDriverWithApiForTesting(
        MakeTestClientV1Config(), api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    auto init_res = driver->Init();
    ASSERT_FALSE(init_res);
    EXPECT_EQ(init_res.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(state->register_calls, 0u);
    EXPECT_TRUE(state->closed);
    EXPECT_EQ(state->dram_free_calls, 1u);
}

TEST(CmxClientSdkDriverTest, SharedDeadlineAccountsForSlowLoadSubmit) {
    auto state = std::make_shared<MockCmxClientState>();
    state->load_submit_delay_ms = 35;
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto cfg = MakeTestClientV1Config();
    cfg.io_depth = 3;
    cfg.staging_buffer_bytes = 12288;
    cfg.operation_timeout_ms = 60;
    auto created = CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
    ASSERT_TRUE(created);
    auto driver = std::move(*created);
    ASSERT_TRUE(driver->Init());

    std::string payload = "shared-deadline";
    std::vector<CmxIoRequest> puts{
        {"sd0", {{payload.data(), payload.size()}}, payload.size()},
        {"sd1", {{payload.data(), payload.size()}}, payload.size()},
        {"sd2", {{payload.data(), payload.size()}}, payload.size()},
    };
    for (const auto& r : driver->BatchPut(puts)) ASSERT_TRUE(r);

    std::string o0(payload.size(), '\0');
    std::string o1(payload.size(), '\0');
    std::string o2(payload.size(), '\0');
    std::vector<CmxIoRequest> gets{
        {"sd0", {{o0.data(), o0.size()}}, o0.size()},
        {"sd1", {{o1.data(), o1.size()}}, o1.size()},
        {"sd2", {{o2.data(), o2.size()}}, o2.size()},
    };
    auto res = driver->BatchGet(gets);
    ASSERT_EQ(res.size(), 3u);
    EXPECT_TRUE(res[0]);
    ASSERT_FALSE(res[2]);
    EXPECT_EQ(res[2].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_FALSE(state->saw_zero_timeout);
    driver->Shutdown();
    EXPECT_EQ(state->dram_free_calls, 1u);
}

TEST(CmxClientSdkDriverTest,
     ShutdownRetriesBusyOnUnregisterAndCloseAndRetainsOnFailure) {
    {
        auto state = std::make_shared<MockCmxClientState>();
        state->unregister_busy_remaining = 2;
        state->close_busy_remaining = 1;
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        auto cfg = MakeTestClientV1Config();
        cfg.close_timeout_ms = 200;
        auto created =
            CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        ASSERT_TRUE(driver->Init());
        driver->Shutdown();
        EXPECT_TRUE(state->closed);
        EXPECT_EQ(state->unregister_calls, 3u);
        EXPECT_EQ(state->close_calls, 2u);
        EXPECT_EQ(state->dram_free_calls, 1u);
        EXPECT_FALSE(state->saw_zero_timeout);
    }
    {
        auto state = std::make_shared<MockCmxClientState>();
        state->fail_unregister_permanently = true;
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        auto cfg = MakeTestClientV1Config();
        cfg.close_timeout_ms = 30;
        auto created =
            CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        ASSERT_TRUE(driver->Init());
        driver->Shutdown();
        EXPECT_GE(state->unregister_calls, 2u);
        EXPECT_EQ(state->dram_free_calls, 0u);
        EXPECT_FALSE(state->saw_zero_timeout);
    }
}

TEST(CmxClientSdkDriverTest, RejectsUnsupportedAbiBeforeOpeningClient) {
    auto state = std::make_shared<MockCmxClientState>();
    state->abi_version = 2;
    auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
    auto created = CreateCmxClientDriverWithApiForTesting(
        MakeTestClientV1Config(), api, mem_ops);
    ASSERT_FALSE(created);
    EXPECT_EQ(created.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(state->open_called);
    EXPECT_EQ(state->dram_alloc_calls, 0u);
}

TEST(CmxClientSdkDriverTest, TimeoutCancelsInflightAndQuarantineRetainsMemory) {
    // Even after successful unregister, a failed close must retain allocations.
    {
        auto state = std::make_shared<MockCmxClientState>();
        state->quarantine_on_close = true;
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        auto created = CreateCmxClientDriverWithApiForTesting(
            MakeTestClientV1Config(), api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        ASSERT_TRUE(driver->Init());
        driver->Shutdown();
        EXPECT_EQ(state->dram_free_calls, 0u);
    }
    // 1. Timeout issues kvb_cancel and waits for terminal completion.
    {
        auto state = std::make_shared<MockCmxClientState>();
        state->hang_next_put_until_cancelled = true;
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        auto cfg = MakeTestClientV1Config();
        cfg.operation_timeout_ms = 30;
        cfg.close_timeout_ms = 200;
        auto created =
            CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        ASSERT_TRUE(driver->Init());

        std::string val = "slow-put";
        std::vector<CmxIoRequest> tk_puts{
            {"tk", {{val.data(), val.size()}}, val.size()}};
        auto res = driver->BatchPut(tk_puts);
        ASSERT_EQ(res.size(), 1u);
        ASSERT_FALSE(res[0]);
        EXPECT_EQ(res[0].error(), ErrorCode::RPC_TIMEOUT);
        EXPECT_EQ(state->cancel_calls, 1u);
        driver->Shutdown();
        EXPECT_EQ(state->dram_free_calls, 1u);
    }

    // 2. Quarantine retains DRAM allocation and marks driver unhealthy.
    {
        auto state = std::make_shared<MockCmxClientState>();
        state->force_quarantine_on_put = true;
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        auto cfg = MakeTestClientV1Config();
        auto created =
            CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        ASSERT_TRUE(driver->Init());

        std::string val = "quarantine-put";
        std::vector<CmxIoRequest> qk_puts{
            {"qk", {{val.data(), val.size()}}, val.size()}};
        auto res = driver->BatchPut(qk_puts);
        ASSERT_EQ(res.size(), 1u);
        ASSERT_FALSE(res[0]);
        EXPECT_EQ(res[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
        EXPECT_FALSE(driver->CheckHealth());

        std::vector<CmxIoRequest> qk2_puts{
            {"qk2", {{val.data(), val.size()}}, val.size()}};
        auto second = driver->BatchPut(qk2_puts);
        ASSERT_EQ(second.size(), 1u);
        EXPECT_EQ(second[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);

        driver->Shutdown();
        EXPECT_EQ(state->dram_free_calls, 0u);
    }

    // 3. Non-quarantine poll error with inflight ops quarantines client and
    // retains DRAM; MaxValueSize() is bounded by staging_buffer_bytes; sync
    // CMX_E_IO on missing object disambiguates to OBJECT_NOT_FOUND.
    {
        auto state = std::make_shared<MockCmxClientState>();
        state->hang_next_put_until_cancelled = true;
        state->fail_next_poll_rc = CMX_E_INTERNAL;
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        auto cfg = MakeTestClientV1Config();
        cfg.staging_buffer_bytes = 8192;
        auto created =
            CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        EXPECT_EQ(driver->MaxValueSize(), 8192u);
        ASSERT_TRUE(driver->Init());

        std::string val = "poll-err-put";
        std::vector<CmxIoRequest> puts{
            {"pk", {{val.data(), val.size()}}, val.size()}};
        auto res = driver->BatchPut(puts);
        ASSERT_EQ(res.size(), 1u);
        ASSERT_FALSE(res[0]);
        EXPECT_EQ(res[0].error(), ErrorCode::INTERNAL_ERROR);
        EXPECT_FALSE(driver->CheckHealth());
        driver->Shutdown();
        EXPECT_EQ(state->dram_free_calls, 0u);
    }
    {
        auto state = std::make_shared<MockCmxClientState>();
        state->sync_io_error_on_load = true;
        auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
        auto cfg = MakeTestClientV1Config();
        auto created =
            CreateCmxClientDriverWithApiForTesting(cfg, api, mem_ops);
        ASSERT_TRUE(created);
        auto driver = std::move(*created);
        ASSERT_TRUE(driver->Init());

        std::string out(16, '\0');
        std::vector<CmxIoRequest> gets{
            {"missing-sync", {{out.data(), out.size()}}, out.size()}};
        auto res = driver->BatchGet(gets);
        ASSERT_EQ(res.size(), 1u);
        ASSERT_FALSE(res[0]);
        EXPECT_EQ(res[0].error(), ErrorCode::OBJECT_NOT_FOUND);
        EXPECT_EQ(state->query_calls, 1u);
        driver->Shutdown();
    }
}

TEST(CmxClientSdkDriverTest, MasterAndClientEndToEndWithCmxClientSdkDriver) {
    ScopedCmxEnv env({
        "CMX_V4_OBJECT_FORMAT",
        "MOONCAKE_ENABLE_DFS",
        "MOONCAKE_DFS_ENABLED",
        "MOONCAKE_DFS_FS_ADAPTER",
        "MOONCAKE_DFS_ROOT_DIR",
        "MOONCAKE_CMX_CONFIG",
        "MOONCAKE_DFS_SINGLE_TENANT",
        "MOONCAKE_DFS_EVICTION_ENABLED",
    });

    const auto cfg_path = std::filesystem::temp_directory_path() /
                          ("cmx_client_e2e_" + std::to_string(::getpid()) +
                           ".yaml");
    {
        std::ofstream out(cfg_path);
        out << "key_prefix: sdk-e2e/\n"
            << "deployment_config_path: /etc/cmx/deploy.yaml\n"
            << "bucket_name: sglang-bucket\n"
            << "instance_key: node0-gpu0\n"
            << "staging_buffer_bytes: 16384\n";
    }
    struct Guard {
        std::filesystem::path p;
        ~Guard() {
            std::error_code ec;
            std::filesystem::remove(p, ec);
        }
    } guard{cfg_path};

    env.Set("CMX_V4_OBJECT_FORMAT", "immutable-kv-v1");
    auto state = std::make_shared<MockCmxClientState>();
    state->immutable_mode = true;
    ScopedCmxDriverFactory factory(
        [state](const CmxConfig& cfg)
            -> tl::expected<std::unique_ptr<CmxDriver>, ErrorCode> {
            auto [api, mem_ops] = MakeMockCmxApiAndMemory(state);
            return CreateCmxClientDriverWithApiForTesting(cfg, std::move(api),
                                                          std::move(mem_ops));
        });

    env.Set("MOONCAKE_DFS_FS_ADAPTER", "cmx");
    env.Set("MOONCAKE_CMX_CONFIG", cfg_path.string().c_str());
    env.Set("MOONCAKE_DFS_SINGLE_TENANT", "true");
    env.Set("MOONCAKE_DFS_EVICTION_ENABLED", "false");

    {
        auto cfg_loaded = LoadCmxConfig(cfg_path.string());
        ASSERT_TRUE(cfg_loaded);
    }

    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_default_kv_lease_ttl(500)
                                 .set_root_fs_dir("")
                                 .build()));

    EXPECT_FALSE(state->open_called);
    EXPECT_EQ(state->dram_alloc_calls, 0u);

    constexpr size_t kSegmentSize = 16 * 1024 * 1024;
    std::unique_ptr<void, decltype(&std::free)> segment(
        allocate_buffer_allocator_memory(kSegmentSize), &std::free);
    ASSERT_NE(segment, nullptr);
    SimpleAllocator allocator(kSegmentSize);

    const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto created =
        Client::Create(endpoint, master.metadata_url(), "tcp", std::nullopt,
                       master.master_address());
    ASSERT_TRUE(created);
    auto client = std::move(*created);
    created.reset();
    ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
    ASSERT_TRUE(client->RegisterLocalMemory(allocator.getBase(), kSegmentSize,
                                            "cpu:0", false, false));

    auto fs_cfg = client->BuildFileStorageConfig();
    fs_cfg.local_buffer_size = 1024 * 1024;
    fs_cfg.unified_buffer_size = 4 * 1024 * 1024;
    fs_cfg.read_chunk_size = 256 * 1024;
    fs_cfg.write_chunk_size = 256 * 1024;
    auto storage = std::make_shared<FileStorage>(fs_cfg, client, endpoint);
    ASSERT_TRUE(storage->Init());

    const std::string key = "cmx-sdk-e2e-k1";
    const std::string payload(512, 'M');
    auto* put_buf = allocator.allocate(payload.size());
    ASSERT_NE(put_buf, nullptr);
    std::memcpy(put_buf, payload.data(), payload.size());
    ReplicateConfig rep_l4;
    rep_l4.replica_num = 0;
    rep_l4.dfs_replica_num = 1;
    std::vector<Slice> put_slices{{put_buf, payload.size()}};
    ASSERT_TRUE(client->Put(key, put_slices, rep_l4));
    allocator.deallocate(put_buf, payload.size());

    auto* get_buf = allocator.allocate(payload.size());
    ASSERT_NE(get_buf, nullptr);
    std::vector<Slice> get_slices{{get_buf, payload.size()}};
    ASSERT_TRUE(client->Get(key, get_slices));
    EXPECT_EQ(std::string(static_cast<const char*>(get_buf), payload.size()),
              payload);
    allocator.deallocate(get_buf, payload.size());

    // Unsupported physical delete must not remove the Master's live record.
    ASSERT_TRUE(client->Query(key));
    auto removed = client->Remove(key, true);
    ASSERT_FALSE(removed);
    EXPECT_EQ(removed.error(), ErrorCode::NOT_SUPPORTED);
    EXPECT_TRUE(client->Query(key));

    // Erase object behind Client's back and verify Get -> OBJECT_NOT_FOUND
    // reconciles Master metadata through CmxClientSdkDriver + kvb_query.
    {
        std::lock_guard lock(state->mutex);
        state->objects.clear();
    }
    auto* miss_buf = allocator.allocate(payload.size());
    ASSERT_NE(miss_buf, nullptr);
    std::vector<Slice> miss_slices{{miss_buf, payload.size()}};
    auto miss = client->Get(key, miss_slices);
    allocator.deallocate(miss_buf, payload.size());
    ASSERT_FALSE(miss);
    EXPECT_EQ(miss.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_FALSE(client->QueryReadOnly(key));

    EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
    EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    storage.reset();
    client.reset();
    EXPECT_TRUE(state->closed);
    EXPECT_TRUE(state->open_called);
    EXPECT_EQ(state->opened_bucket, "sglang-bucket");
    EXPECT_EQ(state->opened_instance_key, "node0-gpu0");
}

}  // namespace
}  // namespace mooncake
