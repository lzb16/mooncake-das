#include "storage/distributed/cmx/cmx_sdk_driver.h"
#include "client_buffer.h"

#include <dlfcn.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <future>
#include <limits>
#include <list>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <glog/logging.h>
#include <yaml-cpp/yaml.h>

#include "storage/distributed/cmx/cmx_driver.h"
#include "storage/distributed/cmx/cmx_io_perf.h"
#include "storage/distributed/cmx/cmx_read_policy.h"

namespace mooncake {
namespace {

std::mutex& TestDriverFactoryMutex() {
    static std::mutex mutex;
    return mutex;
}

CmxDriverFactory& TestDriverFactorySlot() {
    static CmxDriverFactory factory;
    return factory;
}

std::mutex& DsoCacheMutex() {
    static std::mutex mutex;
    return mutex;
}

std::unordered_map<std::string, void*>& DsoCache() {
    static auto* cache = new std::unordered_map<std::string, void*>();
    return *cache;
}

// Process-resident DSO loader: never calls dlclose() on CMX runtime libs.
void* OpenResidentSharedLibrary(const std::string& path, int flags) {
    if (path.empty()) return nullptr;
    std::lock_guard lock(DsoCacheMutex());
    auto& cache = DsoCache();
    if (auto it = cache.find(path); it != cache.end()) {
        return it->second;
    }
    void* handle = ::dlopen(path.c_str(), flags);
    if (handle != nullptr) {
        cache.emplace(path, handle);
    }
    return handle;
}

template <typename Fn>
Fn ResolveRequiredSymbol(void* handle, const char* name) {
    return reinterpret_cast<Fn>(::dlsym(handle, name));
}

using cmx::ReadClass;

class DedicatedWorkerThread {
    struct Task {
        std::function<void()> run;
        ReadClass kind = ReadClass::Other;
        cmx_perf::Chunk* stats = nullptr;
        bool admission = false;
    };
   public:
    DedicatedWorkerThread() = default;
    ~DedicatedWorkerThread() { Stop(); }

    DedicatedWorkerThread(const DedicatedWorkerThread&) = delete;
    DedicatedWorkerThread& operator=(const DedicatedWorkerThread&) = delete;

    void Start() {
        std::lock_guard lock(mutex_);
        if (running_) return;
        stop_ = false;
        running_ = true;
        thread_ = std::thread([this] { RunLoop(); });
    }

    template <typename Fn>
    auto Dispatch(Fn&& fn) -> decltype(fn()) {
        using ReturnT = decltype(fn());
        auto promise = std::make_shared<std::promise<ReturnT>>();
        auto future = promise->get_future();
        auto task_fn =
            std::make_shared<std::decay_t<Fn>>(std::forward<Fn>(fn));
        {
            std::lock_guard lock(mutex_);
            if (!running_ || stop_) {
                if constexpr (std::is_void_v<ReturnT>) {
                    return;
                } else {
                    return ReturnT{};
                }
            }
            queue_.push_back(Task{[promise, task_fn]() mutable {
                try {
                    if constexpr (std::is_void_v<ReturnT>) {
                        (*task_fn)();
                        promise->set_value();
                    } else {
                        promise->set_value((*task_fn)());
                    }
                } catch (...) {
                    promise->set_exception(std::current_exception());
                }
            }});
        }
        cv_.notify_one();
        return future.get();
    }

    template <typename Fn, typename Fallback>
    auto DispatchOr(Fn&& fn, Fallback fallback,
                    cmx_perf::Chunk* stats = nullptr,
                    ReadClass kind = ReadClass::Other) -> decltype(fn()) {
        using ReturnT = decltype(fn());
        auto promise = std::make_shared<std::promise<ReturnT>>();
        auto future = promise->get_future();
        auto task_fn =
            std::make_shared<std::decay_t<Fn>>(std::forward<Fn>(fn));
        {
            std::lock_guard lock(mutex_);
            if (!running_ || stop_) {
                return static_cast<ReturnT>(fallback);
            }
            if (stats) {
                stats->ahead = queue_.size();
                stats->queued = cmx_perf::Now();
            }
            queue_.push_back(Task{[promise, task_fn]() mutable {
                try {
                    promise->set_value((*task_fn)());
                } catch (...) {
                    promise->set_exception(std::current_exception());
                }
            }, kind, stats});
        }
        cv_.notify_one();
        return future.get();
    }

    // Admission and barriers share a FIFO. Only the Owner executes callbacks.
    bool PostRead(std::function<void()> admit) {
        {
            std::lock_guard lock(mutex_);
            if (!running_ || stop_) return false;
            queue_.push_back({std::move(admit), ReadClass::Other, nullptr, true});
        }
        cv_.notify_one();
        return true;
    }

    // Configured before Start. While active, the pump owns client_poll.
    std::function<bool()> active;
    std::function<void()> pump;

    void WaitForRead(std::chrono::steady_clock::time_point until) {
        std::unique_lock lock(mutex_);
        cv_.wait_until(lock, until, [&] {
            return !queue_.empty() && queue_.front().admission;
        });
    }

    void SetPriorityLimit(uint32_t limit) {
        std::lock_guard lock(mutex_);
        policy_ = cmx::ReadPolicy(limit);
    }

    bool ShouldYield() {
        std::lock_guard lock(mutex_);
        return stop_ || std::any_of(queue_.begin(), queue_.end(), [](const Task& t) {
            return t.kind != ReadClass::Prefetch;
        });
    }

    void Stop() {
        std::thread to_join;
        {
            std::lock_guard lock(mutex_);
            if (!running_) return;
            stop_ = true;
            running_ = false;
            to_join = std::move(thread_);
        }
        cv_.notify_all();
        if (to_join.joinable()) {
            to_join.join();
        }
    }

   private:
    void RunLoop() {
        size_t admissions = 0;
        while (true) {
            std::function<void()> task;
            {
                std::unique_lock lock(mutex_);
                if (active && active() && (queue_.empty() || !queue_.front().admission ||
                                           admissions >= 8)) {
                    admissions = 0;
                    lock.unlock();
                    pump();
                    continue;
                }
                cv_.wait(lock, [this] { return stop_ || !queue_.empty(); });
                if (stop_ && queue_.empty()) {
                    return;
                }
                auto next = policy_.Select(queue_.begin(), queue_.end());
                if (next != queue_.begin() && next->kind == ReadClass::Foreground &&
                    next->stats) next->stats->promoted = true;
                admissions = next->admission ? admissions + 1 : 0;
                task = std::move(next->run);
                queue_.erase(next);
            }
            task();
        }
    }

    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<Task> queue_;
    cmx::ReadPolicy policy_;
    std::thread thread_;
    bool running_ = false;
    bool stop_ = false;
};

void ReplaceAll(std::string& target, std::string_view needle,
                std::string_view replacement) {
    size_t pos = 0;
    while ((pos = target.find(needle, pos)) != std::string::npos) {
        target.replace(pos, needle.size(), replacement);
        pos += replacement.size();
    }
}

std::string ExpandRankPlaceholders(std::string value) {
    if (value.find('{') == std::string::npos) {
        return value;
    }
    const char* local_rank_env = std::getenv("LOCAL_RANK");
    const std::string local_rank =
        (local_rank_env && local_rank_env[0] != '\0') ? local_rank_env : "0";
    const char* rank_env = std::getenv("RANK");
    const std::string rank =
        (rank_env && rank_env[0] != '\0') ? rank_env : local_rank;
    const std::string pid = std::to_string(::getpid());

    ReplaceAll(value, "{local_rank}", local_rank);
    ReplaceAll(value, "{rank}", rank);
    ReplaceAll(value, "{pid}", pid);
    // SGLang can isolate each spawned worker with CUDA_VISIBLE_DEVICES while
    // LOCAL_RANK is unset. Keep the SDK instance tied to that physical device.
    const char* visible = std::getenv("HIP_VISIBLE_DEVICES");
    if (!visible || visible[0] == '\0') {
        visible = std::getenv("CUDA_VISIBLE_DEVICES");
    }
    if (visible && visible[0] != '\0' &&
        std::string_view(visible).find(',') == std::string_view::npos) {
        ReplaceAll(value, "{visible_device}", visible);
    }
    return value;
}

CmxKvbIdC MakeCmxKvbId(std::string_view provider_key) {
    CmxKvbIdC kvb{};
    auto digest = DeriveCmxAkey16(provider_key);
    const bool all_zero =
        std::all_of(digest.begin(), digest.end(),
                    [](uint8_t b) { return b == 0; });
    if (all_zero) {
        digest[0] = 1;
    }
    std::memcpy(kvb.dkey, digest.data(), sizeof(kvb.dkey));
    std::memcpy(kvb.akey, digest.data(), sizeof(kvb.akey));
    return kvb;
}

ErrorCode MapCmxResult(int32_t rc, bool is_put, bool is_get) {
    switch (rc) {
        case CMX_OK:
            return ErrorCode::OK;
        case CMX_E_INVALID_ARGUMENT:
        case CMX_E_ABI_MISMATCH:
            return ErrorCode::INVALID_PARAMS;
        case CMX_E_UNSUPPORTED:
            return ErrorCode::NOT_SUPPORTED;
        case CMX_E_BUSY:
            return ErrorCode::NO_AVAILABLE_HANDLE;
        case CMX_E_TIMEOUT:
        case CMX_E_CANCELLED:
            return ErrorCode::RPC_TIMEOUT;
        case CMX_E_NOT_READY:
        case CMX_E_STALE_HANDLE:
        case CMX_E_CLIENT_QUARANTINED:
            return ErrorCode::DFS_SERVICE_UNAVAILABLE;
        case CMX_E_IO:
        case CMX_E_INDETERMINATE:
            if (is_put) return ErrorCode::FILE_WRITE_FAIL;
            if (is_get) return ErrorCode::FILE_READ_FAIL;
            return ErrorCode::RPC_FAIL;
        case CMX_E_INTERNAL:
        default:
            return ErrorCode::INTERNAL_ERROR;
    }
}

uint32_t BoundedTimeoutMs(uint64_t timeout_ms) {
    if (timeout_ms == 0) return 1;
    if (timeout_ms > std::numeric_limits<uint32_t>::max()) {
        return std::numeric_limits<uint32_t>::max();
    }
    return static_cast<uint32_t>(timeout_ms);
}

uint32_t RemainingTimeoutMs(
    std::chrono::steady_clock::time_point deadline) {
    const auto remaining = deadline - std::chrono::steady_clock::now();
    if (remaining <= std::chrono::steady_clock::duration::zero()) return 0;
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        remaining)
                        .count();
    return BoundedTimeoutMs(static_cast<uint64_t>(std::max<int64_t>(1, ms)));
}

void SleepBounded(std::chrono::steady_clock::time_point deadline,
                  uint32_t poll_interval_us) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return;
    const auto remaining = deadline - now;
    const auto interval = std::chrono::microseconds(poll_interval_us);
    std::this_thread::sleep_for(
        remaining < interval
            ? std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                  remaining)
            : std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                  interval));
    if (auto* c = cmx_perf::current) {
        ++c->sleeps;
        c->slept += std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - now).count();
    }
}

tl::expected<uint32_t, ErrorCode> ResolveDeploymentIoDepthLimit(
    const std::string& path, uint32_t configured_io_depth,
    uint32_t& submit_size) {
    std::error_code ec;
    if (!std::filesystem::is_regular_file(path, ec)) {
        return configured_io_depth;
    }
    try {
        const YAML::Node root = YAML::LoadFile(path);
        if (!root || !root.IsMap()) {
            LOG(ERROR) << "Invalid CMX deployment config '" << path
                       << "': expected top-level object";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        uint32_t sdk_limit = std::numeric_limits<uint32_t>::max();
        if (const YAML::Node common = root["common"]; common) {
            if (!common.IsMap()) {
                LOG(ERROR) << "Invalid CMX deployment config '" << path
                           << "': 'common' must be an object";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (common["route_insecure_lab"] &&
                !common["route_insecure_lab"].IsNull()) {
                LOG(ERROR) << "Unsupported legacy field 'route_insecure_lab' "
                              "in CMX deployment config '"
                           << path
                           << "'; schema v1 requires 'route_insecure: true' "
                              "(CPU+DRAM lab) or 'route_tls'";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (submit_size > 1 && common["max_descriptors"]) {
                const auto limit = common["max_descriptors"].as<uint32_t>();
                if (!limit) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                submit_size = std::min(submit_size, limit);
            }
            for (const char* key :
                 {"queue_depth", "operation_capacity", "max_restore_tasks"}) {
                const YAML::Node node = common[key];
                if (!node || node.IsNull()) continue;
                const int64_t val = node.as<int64_t>();
                if (val <= 0 ||
                    val > static_cast<int64_t>(
                              std::numeric_limits<uint32_t>::max())) {
                    LOG(ERROR) << "Invalid CMX deployment limit '" << key
                               << "'=" << val << " in '" << path << "'";
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                sdk_limit =
                    std::min(sdk_limit, static_cast<uint32_t>(val));
            }
        }
        const uint32_t effective = std::min(configured_io_depth, sdk_limit);
        if (effective < configured_io_depth) {
            LOG(WARNING) << "Clamping CMX io_depth from "
                         << configured_io_depth << " to " << effective
                         << " to fit deployment limits (queue_depth / "
                            "operation_capacity / max_restore_tasks)";
        }
        return effective;
    } catch (const std::exception& error) {
        LOG(ERROR) << "Failed to parse CMX deployment config '" << path
                   << "': " << error.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
}

bool ValidateClientApi(const CmxClientApi& api) {
    if (api.abi_version != kCmxClientAbiVersionV1) {
        return false;
    }
    if (!api.client_open || !api.mem_unregister || !api.kvb_query ||
        !api.client_poll || !api.kvb_cancel || !api.client_status ||
        !api.client_close) {
        return false;
    }
    return static_cast<bool>(api.mem_register_dram_v1) &&
           static_cast<bool>(api.kvb_load_v1) &&
           static_cast<bool>(api.kvb_save_v1);
}

bool ValidateMemoryOps(const CmxMemoryOps& ops) {
    return static_cast<bool>(ops.alloc_dram) &&
           static_cast<bool>(ops.free_dram);
}

class CmxClientSdkDriver final : public CmxDriver {
   public:
    CmxClientSdkDriver(CmxConfig config, CmxClientApi api, CmxMemoryOps mem_ops)
        : config_(std::move(config)),
          api_(std::move(api)),
          mem_ops_(std::move(mem_ops)) {}

    ~CmxClientSdkDriver() override { Shutdown(); }

    tl::expected<void, ErrorCode> Init() override {
        std::lock_guard lock(lifecycle_mutex_);
        if (initialized_.load(std::memory_order_acquire)) {
            return {};
        }
        if (quarantined_.load(std::memory_order_acquire)) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (!config_.Validate() || !ValidateClientApi(api_) ||
            !ValidateMemoryOps(mem_ops_)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (config_.deployment_config_path.empty() ||
            config_.bucket_name.empty() || config_.instance_key.empty()) {
            LOG(ERROR) << "CMX Client driver requires deployment_config_path, "
                          "bucket_name, and instance_key";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        const char* format = std::getenv("CMX_V4_OBJECT_FORMAT");
        immutable_kv_ = format && std::string_view(format) == "immutable-kv-v1";
        if (immutable_kv_ && !api_.kvb_query_known_layout) {
            LOG(ERROR) << "Immutable CMX requires cmx_kvb_query_known_layout";
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }

        if (config_.enable_shared_window && config_.enable_direct_dram_io) {
            data_owner_.active = [this] { return !reads_.empty(); };
            data_owner_.pump = [this] { PumpReads(); };
        }
        data_owner_.Start();
        meta_owner_.Start();

        auto init_res = data_owner_.Dispatch(
            [this]() -> tl::expected<void, ErrorCode> {
                return InitializeOnDataOwner();
            });
        if (!init_res) {
            data_owner_.Stop();
            meta_owner_.Stop();
            return init_res;
        }
        initialized_.store(true, std::memory_order_release);
        return {};
    }

    void Shutdown() override {
        std::lock_guard lock(lifecycle_mutex_);
        const bool was_initialized =
            initialized_.exchange(false, std::memory_order_acq_rel);
        // Drain metadata owner first so no concurrent kvb_query can observe
        // client_ while CleanupDataResourcesOnDataOwner() closes it.
        meta_owner_.Stop();
        if (was_initialized || client_.load(std::memory_order_acquire) != 0 ||
            staging_ptr_ != nullptr) {
            data_owner_.Dispatch([this] { CleanupDataResourcesOnDataOwner(); });
        }
        data_owner_.Stop();
    }

    tl::expected<void, ErrorCode> CheckHealth() override {
        const uint64_t client = client_.load(std::memory_order_acquire);
        if (!initialized_.load(std::memory_order_acquire) ||
            quarantined_.load(std::memory_order_acquire) || client == 0) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        uint32_t state = 0;
        const int32_t rc = api_.client_status(client, &state);
        if (rc != CMX_OK) {
            if (rc == CMX_E_CLIENT_QUARANTINED) {
                quarantined_.store(true, std::memory_order_release);
            }
            return tl::make_unexpected(MapCmxResult(rc, false, false));
        }
        if (state == CMX_CLIENT_QUARANTINED) {
            quarantined_.store(true, std::memory_order_release);
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (state != CMX_CLIENT_READY) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        // READY is local lifecycle state; verify the actual Target path too.
        // Reuse one content-stable object since the SDK has no Delete API.
        const std::string probe_key = config_.key_prefix + "hp";
        std::string payload(std::min<uint64_t>(MaxValueSize(), 4096), 'H');
        std::string readback(payload.size(), '\0');
        std::vector<CmxIoRequest> writes{
            {probe_key, {{payload.data(), payload.size()}}, payload.size()}};
        auto written = BatchPut(writes);
        if (!written.front()) {
            return tl::make_unexpected(written.front().error());
        }
        std::vector<CmxIoRequest> reads{
            {probe_key, {{readback.data(), readback.size()}}, readback.size()}};
        auto read = BatchGet(reads);
        if (!read.front()) return tl::make_unexpected(read.front().error());
        if (readback != payload) {
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        return {};
    }

    uint64_t MaxValueSize() const override {
        if (config_.enable_direct_dram_io) return config_.max_value_size;
        return std::min(config_.max_value_size, config_.staging_buffer_bytes);
    }
    uint32_t MaxKeySize() const override { return config_.max_key_size; }
    const std::string& KeyPrefix() const override { return config_.key_prefix; }

    CmxIoResults BatchPut(std::span<const CmxIoRequest> requests) override {
        CmxIoResults results(requests.size(),
                             tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        if (requests.empty()) return results;
        if (!initialized_.load(std::memory_order_acquire) ||
            quarantined_.load(std::memory_order_acquire)) {
            return CmxIoResults(
                requests.size(),
                tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE));
        }

        std::vector<ChunkItem> items;
        items.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto& req = requests[i];
            if (!IsValidIoRequest(req)) {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            items.push_back({i});
        }
        if (items.empty()) return results;

        const auto started = perf_id_ ? cmx_perf::Now() : 0;
        const auto batch = perf_id_ ? cmx_perf::NextId() : 0;
        const auto context = cmx_perf::Context{0, 0, "put"};
        cmx_perf::Totals totals;
        Leases leases;
        const auto* source = config_.enable_direct_dram_io
                                 ? cmx::unified_source : nullptr;
        auto chunks = PlanChunks(requests, items, results, source, leases,
                                 effective_io_depth_, true);
        DispatchChunks(batch, context, totals, requests, results, chunks,
                       effective_io_depth_, ReadClass::Other, [&](const auto& chunk) {
                           ExecutePutChunkOnDataOwner(
                               requests, chunk, results, source, leases);
                       });
        if (perf_id_) {
            LogBatch(batch, context, started, requests.size(), chunks.size(), totals);
        }
        return results;
    }

    CmxIoResults BatchGet(std::span<const CmxIoRequest> requests) override {
        CmxIoResults results(requests.size(),
                             tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        if (requests.empty()) return results;
        if (!initialized_.load(std::memory_order_acquire) ||
            quarantined_.load(std::memory_order_acquire)) {
            return CmxIoResults(
                requests.size(),
                tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE));
        }

        std::vector<ChunkItem> items;
        items.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto& req = requests[i];
            if (!IsValidIoRequest(req)) {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            items.push_back({i});
        }
        if (items.empty()) return results;

        std::vector<size_t> io_failed_indices;
        const auto started = perf_id_ ? cmx_perf::Now() : 0;
        const auto batch = perf_id_ ? cmx_perf::NextId() : 0;
        const auto context = cmx_perf::caller;
        cmx_perf::Totals totals;
        // Capture before crossing threads. DispatchChunks joins every task;
        // the L4 read scope owns all view references until BatchGet returns.
        const auto* target = config_.enable_direct_dram_io
                                 ? cmx::unified_target : nullptr;
        Leases leases;
        bool shared = false;
        auto chunks = PlanChunks(requests, items, results, target, leases,
                                 read_objects_, false, &shared);
        if (shared) {
            return SharedGet(requests, std::move(items), std::move(results),
                             std::move(leases), *target, started, batch, context);
        }
        DispatchChunks(batch, context, totals, requests, results, chunks,
                       read_objects_, cmx::read_class, [&](const auto& chunk) {
                           ExecuteGetChunkOnDataOwner(
                               requests, chunk, results, io_failed_indices, target, leases);
                       });

        if (!io_failed_indices.empty() &&
            !quarantined_.load(std::memory_order_acquire)) {
            DisambiguateGetFailures(requests, io_failed_indices, results);
        }
        if (perf_id_) {
            LogBatch(batch, context, started, requests.size(), chunks.size(), totals);
        }
        return results;
    }

    tl::expected<bool, ErrorCode> Exists(
        const ObjectKey& provider_key) override {
        if (!initialized_.load(std::memory_order_acquire) ||
            quarantined_.load(std::memory_order_acquire) ||
            client_.load(std::memory_order_acquire) == 0) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (!IsCmxKeyStringSafe(provider_key, config_.max_key_size)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        // Immutable presence queries require an authoritative object length.
        // Mooncake uses Master metadata for key-only existence checks.
        if (immutable_kv_) return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        const CmxKvbIdC kvb = MakeCmxKvbId(provider_key);
        CmxKvbQueryResultC qr{};
        const int32_t rc = meta_owner_.DispatchOr(
            [&]() -> int32_t {
                const uint64_t client = client_.load(std::memory_order_acquire);
                if (client == 0 ||
                    !initialized_.load(std::memory_order_acquire)) {
                    return CMX_E_NOT_READY;
                }
                return api_.kvb_query(
                    client, &kvb, 1,
                    BoundedTimeoutMs(config_.operation_timeout_ms), &qr);
            },
            CMX_E_NOT_READY);
        if (rc != CMX_OK) {
            if (rc == CMX_E_CLIENT_QUARANTINED) {
                quarantined_.store(true, std::memory_order_release);
            }
            return tl::make_unexpected(MapCmxResult(rc, false, false));
        }
        if (qr.status == CMX_KVB_COMMITTED) return true;
        if (qr.status == CMX_KVB_MISSING) return false;
        const int32_t item_rc =
            qr.stable_error_code == 0
                ? CMX_E_INTERNAL
                : -static_cast<int32_t>(qr.stable_error_code);
        return tl::make_unexpected(MapCmxResult(item_rc, false, false));
    }

   private:
    using Leases = std::vector<std::shared_ptr<BufferHandle>>;
    enum class Split { End, Window, Capacity, Path };
    struct ChunkItem {
        size_t req_index = 0;
        uint64_t staging_offset = 0;
        bool direct_eligible = false;
        Split split = Split::End;
    };

    // Only the Owner touches the request list and operation map. The caller
    // synchronously joins the promise, so its request span remains valid.
    using Clock = std::chrono::steady_clock;
    struct SharedRead {
        std::span<const CmxIoRequest> requests;
        std::vector<ChunkItem> items;
        CmxIoResults results;
        std::unique_ptr<Leases> leases;
        std::vector<size_t> failed;
        std::deque<size_t> retry;
        ReadClass kind;
        uint64_t id = 0;
        Clock::time_point deadline, drain;
        size_t next = 0, outstanding = 0;
        bool cancelling = false;
        cmx_perf::Chunk stats;
        std::promise<void> done;

        bool Ready() const {
            return !cancelling && (next < items.size() || !retry.empty());
        }
        void Fail(ErrorCode error) {
            for (const auto& i : items)
                if (!results[i.req_index]) results[i.req_index] = tl::make_unexpected(error);
        }
        void FinishGroup(size_t first, size_t count, int32_t rc) {
            if (cancelling) return;
            if (rc == CMX_E_IO && count > 1) {
                ++stats.fallbacks;
                for (size_t i = first; i < first + count; ++i) retry.push_back(i);
                return;
            }
            for (size_t i = first; i < first + count; ++i) {
                const auto idx = items[i].req_index;
                if (rc == CMX_OK) {
                    results[idx] = {};
                    ++stats.direct_objects;
                    stats.direct_bytes += requests[idx].size;
                } else {
                    if (rc == CMX_E_IO) failed.push_back(idx);
                    results[idx] = tl::make_unexpected(MapCmxResult(rc, false, true));
                }
            }
        }
    };
    struct WindowOp {
        SharedRead* read;
        size_t first, count;
        uint64_t bytes;
    };
    using Reads = std::list<std::shared_ptr<SharedRead>>;
    Reads reads_;
    std::unordered_map<uint64_t, WindowOp> window_;
    std::vector<CmxKvbIoDescC> descriptors_;
    std::array<CmxKvbCompletionC, 64> terminals_{};
    uint32_t fg_streak_ = 0;
    bool busy_ = false;
    struct WindowStats {
        uint64_t start = 0, last = 0, area = 0, peak = 0, active_peak = 0;
        uint64_t bytes = 0, peak_bytes = 0, refill = 0, cross = 0;
        uint64_t polls = 0, empty = 0, poll_ns = 0, sleep_ns = 0;
        uint64_t cpu_start = 0;
        std::deque<uint64_t> returned_slots;
    } ws_;

    CmxIoResults SharedGet(std::span<const CmxIoRequest> requests,
                           std::vector<ChunkItem> items, CmxIoResults results,
                           Leases leases, const cmx::UnifiedIoTarget& target,
                           uint64_t started, uint64_t batch, cmx_perf::Context context) {
        auto r = std::make_shared<SharedRead>();
        r->requests = requests;
        r->items = std::move(items);
        r->results = std::move(results);
        r->leases = std::make_unique<Leases>(std::move(leases));
        r->kind = cmx::read_class;
        r->deadline = Clock::now() + std::chrono::milliseconds(config_.operation_timeout_ms);
        r->stats.queued = perf_id_ ? cmx_perf::Now() : 0;
        r->stats.ops = r->items.size();
        r->stats.depth = read_ops_;
        r->stats.previous = r->stats.queued;
        r->id = batch;
        auto future = r->done.get_future();
        if (!data_owner_.PostRead([this, r, &target] {
                if (initialized_.load() && !quarantined_.load() &&
                    unified_handle_ && MatchesPool(target)) {
                    try {
                        reads_.push_back(r);
                        return;
                    } catch (...) {
                        r->done.set_exception(std::current_exception());
                        return;
                    }
                }
                r->Fail(ErrorCode::DFS_SERVICE_UNAVAILABLE);
                r->done.set_value();
            })) {
            r->Fail(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        } else {
            future.get();
        }
        if (!r->failed.empty() && !quarantined_.load() && !r->cancelling)
            DisambiguateGetFailures(requests, r->failed, r->results);
        if (perf_id_) {
            auto& c = r->stats;
            c.end = c.resumed = cmx_perf::Now();
            c.start = c.first_submit ? c.first_submit : c.end;
            for (size_t i = 0; i < requests.size(); ++i) {
                c.bytes += requests[i].size;
                if (!r->results[i]) ++c.errors;
            }
            cmx_perf::Totals totals;
            totals.Add(c);
            totals.chunks = 0;
            LogBatch(batch, context, started, requests.size(), 0, totals);
        }
        return std::move(r->results);
    }

    // One list preserves arrival order when priority is off. The first
    // runnable member of each class is the head of its logical queue.
    Reads::iterator PickRead() {
        auto fg = reads_.end(), pf = reads_.end();
        size_t active = 0;
        for (auto it = reads_.begin(); it != reads_.end(); ++it) {
            const auto& r = **it;
            if (r.outstanding) ++active;
            if (!r.Ready()) continue;
            auto& head = r.kind == ReadClass::Foreground ? fg : pf;
            if (head == reads_.end()) head = it;
        }
        if (perf_id_) ws_.active_peak = std::max<uint64_t>(ws_.active_peak, active);
        auto chosen = fg;
        if (!config_.enable_fg_priority) {
            chosen = std::find_if(reads_.begin(), reads_.end(),
                                  [](const auto& r) { return r->Ready(); });
        } else if (fg == reads_.end() || (pf != reads_.end() &&
                   fg_streak_ >= config_.max_consecutive_fg_chunks)) {
            chosen = pf;
        }
        // At saturation leave returning slots free until the selected request
        // can enter. This also admits an FG behind a full set of PF readers.
        if (chosen != reads_.end() && !(**chosen).outstanding &&
            active >= config_.max_active_batchgets) return reads_.end();
        return chosen;
    }

    void WindowTick() {
        if (!perf_id_) return;
        const auto now = cmx_perf::Now();
        if (!ws_.start) {
            ws_.start = now;
            ws_.cpu_start = cmx_perf::CpuNow();
        }
        ws_.area += (now - ws_.last) * window_.size();
        ws_.last = now;
        ws_.peak = std::max<uint64_t>(ws_.peak, window_.size());
    }

    void SubmitRead(Reads::iterator it) {
        auto& r = **it;
        const bool retry = !r.retry.empty();
        const auto first = retry ? r.retry.front() : r.next;
        const auto n = retry ? size_t{1} :
            std::min<size_t>(submit_size_, r.items.size() - first);
        descriptors_.resize(n);
        uint64_t bytes = 0;
        for (size_t i = 0; i < n; ++i) {
            const auto& req = r.requests[r.items[first + i].req_index];
            descriptors_[i] = {MakeCmxKvbId(req.provider_key), unified_handle_,
                reinterpret_cast<uintptr_t>(req.slices.front().ptr) - unified_pool_->base,
                0, req.size, req.size};
            bytes += req.size;
        }
        const auto ms = RemainingTimeoutMs(r.deadline);
        if (!ms) return;
        uint64_t id = 0;
        auto& stats = r.stats;
        const auto begin = perf_id_ ? cmx_perf::Now() : 0;
        const auto rc = api_.kvb_load_v1(client_.load(), descriptors_.data(),
                                         static_cast<uint32_t>(n), ms, &id);
        if (perf_id_) {
            if (!stats.attempts++) stats.first_submit = begin;
            stats.last_submit = cmx_perf::Now();
            stats.submit += stats.last_submit - begin;
        }
        if (rc == CMX_E_BUSY) {
            reads_.splice(reads_.end(), reads_, it);
            ++stats.busy;
            busy_ = true;  // Poll before retrying; do not consume the cursor.
            return;
        }
        if (retry) r.retry.pop_front();
        else r.next += n;
        reads_.splice(reads_.end(), reads_, it);
        if (rc == CMX_E_CLIENT_QUARANTINED || (rc == CMX_OK && !id)) {
            quarantined_.store(true);
        } else if (rc != CMX_OK) {
            r.FinishGroup(first, n, rc);
        } else {
            WindowTick();
            if (!window_.emplace(id, WindowOp{&r, first, n, bytes}).second) {
                quarantined_.store(true);
                return;
            }
            ++r.outstanding;
            if (r.kind == ReadClass::Prefetch) fg_streak_ = 0;
            else if (fg_streak_ < config_.max_consecutive_fg_chunks) ++fg_streak_;
            if (perf_id_) {
                stats.Submitted(stats.last_submit, n);
                ws_.bytes += bytes;
                ws_.peak_bytes = std::max(ws_.peak_bytes, ws_.bytes);
                if (!ws_.returned_slots.empty()) {
                    ++ws_.refill;
                    if (ws_.returned_slots.front() != r.id) ++ws_.cross;
                    ws_.returned_slots.pop_front();
                }
            }
        }
    }

    void AbortWindow() {
        quarantined_.store(true, std::memory_order_release);
        window_.clear();
        ws_ = {};
        for (auto& r : reads_) {
            // Unknown DMA: keep every participating allocation until process
            // exit, including an accepted op whose map insertion threw.
            (void)r->leases.release();
            r->Fail(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            r->done.set_value();
        }
        reads_.clear();
        busy_ = false;
        LOG(ERROR) << "CMX shared LOAD window quarantined; retaining arena views";
    }

    void ExpireReads() {
        const auto now = Clock::now();
        for (auto& r : reads_) {
            if (r->cancelling) {
                if (r->outstanding && now >= r->drain) quarantined_.store(true);
                continue;
            }
            if (now < r->deadline && initialized_.load()) continue;
            r->cancelling = true;
            r->drain = now + std::chrono::milliseconds(config_.close_timeout_ms);
            r->Fail(now >= r->deadline ? ErrorCode::RPC_TIMEOUT
                                       : ErrorCode::DFS_SERVICE_UNAVAILABLE);
            for (const auto& [id, op] : window_) {
                if (op.read == r.get() &&
                    api_.kvb_cancel(client_.load(), id) == CMX_E_CLIENT_QUARANTINED) {
                    quarantined_.store(true);
                    return;
                }
            }
        }
    }

    void RetireReads() {
        for (auto it = reads_.begin(); it != reads_.end();) {
            auto& r = **it;
            if (r.outstanding || r.Ready()) {
                ++it;
                continue;
            }
            r.done.set_value();  // Last access to caller-owned state.
            it = reads_.erase(it);
        }
    }

    bool PollWindow() {
        uint32_t count = 0;
        const auto begin = perf_id_ ? cmx_perf::Now() : 0;
        const auto rc = api_.client_poll(client_.load(), terminals_.data(),
                                         terminals_.size(), &count);
        if (perf_id_) {
            ws_.poll_ns += cmx_perf::Now() - begin;
            ++ws_.polls;
            if (!count) ++ws_.empty;
        }
        if (rc != CMX_OK || count > terminals_.size()) {
            quarantined_.store(true);
            return false;
        }
        for (uint32_t i = 0; i < count; ++i) {
            const auto& done = terminals_[i];
            auto it = window_.find(done.op_id);
            if (it == window_.end() || done.result == CMX_E_CLIENT_QUARANTINED) {
                quarantined_.store(true);
                return false;
            }
            WindowTick();
            const auto op = it->second;
            window_.erase(it);
            auto& r = *op.read;
            --r.outstanding;
            if (perf_id_) {
                ws_.bytes -= op.bytes;
                ws_.returned_slots.push_back(r.id);
                r.stats.Completed(ws_.last, op.count);
            }
            if (Clock::now() >= r.deadline && !r.cancelling) {
                for (size_t n = op.first; n < op.first + op.count; ++n)
                    r.results[r.items[n].req_index] = tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
            } else {
                r.FinishGroup(op.first, op.count, done.result);
            }
        }
        return count != 0;
    }

    // One bounded turn, then check the FIFO again. No callback is run with
    // the worker queue locked. Legacy tasks never poll a shared operation.
    void PumpReads() noexcept {
        try {
            WindowTick();
            if (!quarantined_.load()) ExpireReads();
            if (quarantined_.load()) return AbortWindow();
            RetireReads();
            auto next = PickRead();
            if (!busy_ && next != reads_.end() && window_.size() < read_ops_) {
                SubmitRead(next);
                if (quarantined_.load()) return AbortWindow();
                return;
            }
            if (!reads_.empty()) {
                const bool advanced = PollWindow();
                if (quarantined_.load()) return AbortWindow();
                busy_ = false;
                ExpireReads();
                if (quarantined_.load()) return AbortWindow();
                RetireReads();
                if (!advanced && !reads_.empty()) {
                    auto until = Clock::now() + std::chrono::microseconds(config_.poll_interval_us);
                    for (const auto& r : reads_)
                        until = std::min(until, r->cancelling ? r->drain : r->deadline);
                    const auto before = perf_id_ ? cmx_perf::Now() : 0;
                    data_owner_.WaitForRead(until);
                    if (perf_id_) ws_.sleep_ns += cmx_perf::Now() - before;
                }
            }
            if (reads_.empty()) {
                if (perf_id_) {
                    WindowTick();
                    LOG(INFO) << "CMX_PERF_WINDOW pid=" << getpid() << " driver=" << perf_id_
                              << " duration_ns=" << ws_.last - ws_.start
                              << " cpu_ns=" << cmx_perf::CpuNow() - ws_.cpu_start
                              << " depth=" << read_ops_
                              << " area_ns=" << ws_.area << " peak=" << ws_.peak
                              << " active_peak=" << ws_.active_peak
                              << " peak_bytes=" << ws_.peak_bytes
                              << " refills=" << ws_.refill << " cross=" << ws_.cross
                              << " polls=" << ws_.polls << " empty=" << ws_.empty
                              << " poll_ns=" << ws_.poll_ns << " sleep_ns=" << ws_.sleep_ns;
                    ws_ = {};
                }
                busy_ = false;
                fg_streak_ = 0;
            }
        } catch (...) {
            AbortWindow();
        }
    }

    bool IsValidIoRequest(const CmxIoRequest& req) const {
        if (!IsCmxKeyStringSafe(req.provider_key, config_.max_key_size) ||
            req.size == 0 || req.size > MaxValueSize() || req.slices.empty()) {
            return false;
        }
        uint64_t total = 0;
        for (const auto& s : req.slices) {
            if (s.ptr == nullptr || s.size == 0 ||
                s.size > req.size - total) {
                return false;
            }
            total += s.size;
        }
        return total == req.size;
    }

    // Only the first eligible batch needs an Owner round trip. Never hold
    // pool_mutex_ while dispatching: registration and teardown also take it.
    bool EnsureDirectPool(const cmx::UnifiedIoTarget& target) {
        {
            std::lock_guard lock(pool_mutex_);
            if (unified_pool_) return MatchesPool(target);
            if (rejected_pool_.lock() == target.pool) return false;
        }
        return data_owner_.DispatchOr([&] {
            const auto client = client_.load();
            if (!client || !initialized_.load() || quarantined_.load()) return false;
            std::lock_guard lock(pool_mutex_);
            return PrepareDirectPool(client, target);
        }, false);
    }

    std::vector<std::vector<ChunkItem>> PlanChunks(
        std::span<const CmxIoRequest> requests, std::vector<ChunkItem>& items,
        CmxIoResults& results, const cmx::UnifiedIoTarget* target, Leases& leases,
        uint64_t max_items, bool write, bool* shared = nullptr) {
        bool registered = false;
        if (target) {
            MarkOwnedRanges(*target, requests, items, leases, write);
            if (std::any_of(items.begin(), items.end(), [](const ChunkItem& i) {
                    return i.direct_eligible;
                })) registered = EnsureDirectPool(*target);
        }
        // Mixed requests retain the legacy ordering and staging plan.
        if (shared && registered && config_.enable_shared_window &&
            cmx::read_class != ReadClass::Other &&
            std::all_of(items.begin(), items.end(), [](const auto& item) {
                return item.direct_eligible;
            })) {
            *shared = true;
            return {};
        }
        // Preserve input order. A registration refusal makes the entire plan
        // staged before any offsets are assigned, never after submission.
        std::vector<std::vector<ChunkItem>> chunks;
        uint64_t used = 0;
        const auto capacity = config_.staging_buffer_bytes;
        for (auto item : items) {
            item.direct_eligible = registered && item.direct_eligible;
            const auto size = requests[item.req_index].size;
            if (!item.direct_eligible && size > capacity) {
                results[item.req_index] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            Split split = Split::End;
            const uint64_t padding = (4096 - used % 4096) % 4096;
            if (!chunks.empty()) {
                const auto& current = chunks.back();
                if (current.size() >= max_items) {
                    split = Split::Window;
                } else if (current.front().direct_eligible != item.direct_eligible) {
                    split = Split::Path;
                } else if (!item.direct_eligible &&
                           (padding > capacity - used || size > capacity - used - padding)) {
                    split = Split::Capacity;
                }
            }
            if (chunks.empty() || split != Split::End) {
                if (!chunks.empty()) chunks.back().back().split = split;
                chunks.emplace_back();
                used = 0;
            } else if (!item.direct_eligible) {
                used += padding;
            }
            if (!item.direct_eligible) {
                item.staging_offset = used;
                used += size;
            }
            chunks.back().push_back(item);
        }
        return chunks;
    }

    template <typename Fn>
    void DispatchChunks(uint64_t batch, cmx_perf::Context context,
                        cmx_perf::Totals& totals, std::span<const CmxIoRequest> requests,
                        CmxIoResults& results,
                        const std::vector<std::vector<ChunkItem>>& chunks,
                        uint64_t object_budget, ReadClass kind, Fn&& run) {
        const size_t quantum = kind == ReadClass::Prefetch
                                   ? config_.chunks_per_dispatch : 1;
        size_t next = 0;
        while (next < chunks.size()) {
            const size_t first = next;
            const size_t limit = std::min(quantum, chunks.size() - first);
            std::vector<cmx_perf::Chunk> stats(perf_id_ ? limit : 0);
            // DispatchOr waits for completion before the caller reads next/stats.
            const bool ok = data_owner_.DispatchOr([&] {
                auto execute = [&](size_t i) {
                    auto* c = perf_id_ ? &stats[i - first] : nullptr;
                    if (c) {
                        c->dispatch = i == first;
                        c->ops = chunks[i].size();
                        c->depth = object_budget;
                        c->more = i + 1 < chunks.size();
                    }
                    cmx_perf::OwnerScope scope(c);
                    run(chunks[i]);
                };
                const bool yielded = cmx::RunRound(next, limit, execute, [&] {
                    return config_.enable_fg_priority && data_owner_.ShouldYield();
                });
                if (yielded && perf_id_) stats[next - first - 1].yielded = true;
                return true;
            }, false, perf_id_ ? stats.data() : nullptr, kind);
            if (!ok) {
                for (; next < chunks.size(); ++next) {
                    for (const auto& item : chunks[next]) {
                        results[item.req_index] = tl::make_unexpected(
                            ErrorCode::DFS_SERVICE_UNAVAILABLE);
                    }
                }
                return;
            }
            if (!perf_id_) continue;
            const auto resumed = cmx_perf::Now();
            for (size_t i = first; i < next; ++i) {
                auto& c = stats[i - first];
                if (!c.dispatch) c.queued = c.start;
                c.resumed = i + 1 == next ? resumed : c.end;
                RecordChunk(batch, context, totals, requests, results, chunks[i], c);
            }
        }
    }

    void RecordChunk(uint64_t batch, cmx_perf::Context context,
                     cmx_perf::Totals& totals, std::span<const CmxIoRequest> requests,
                     const CmxIoResults& results, const std::vector<ChunkItem>& chunk,
                     cmx_perf::Chunk& c) {
        c.window_splits = chunk.back().split == Split::Window;
        c.capacity_splits = chunk.back().split == Split::Capacity;
        c.path_splits = chunk.back().split == Split::Path;
        for (const auto& item : chunk) {
            if (!results[item.req_index]) ++c.errors;
            c.bytes += requests[item.req_index].size;
            if (!item.direct_eligible)
                c.span = item.staging_offset + requests[item.req_index].size;
        }
        totals.Add(c);
        if (cmx_perf::Level() == 2) {
            cmx_perf::Totals t;
            t.Add(c);
            LOG(INFO) << "CMX_PERF_CHUNK pid=" << getpid() << " driver=" << perf_id_
                      << " batch=" << batch << " type=" << context.type
                      << " trace=" << context.trace << " restore=" << context.restore
                      << " dispatch_id=" << totals.dispatches
                      << " index=" << totals.chunks << " queued=" << c.queued
                      << " start=" << c.start << " end=" << c.end
                      << " span=" << c.span << " more=" << c.more
                      << " submit_first=" << c.first_submit
                      << " submit_last=" << c.last_submit
                      << " first=" << c.first << " half=" << c.half
                      << " p90=" << c.p90 << " last=" << c.last << t;
        }
    }

    void LogBatch(uint64_t batch, cmx_perf::Context context, uint64_t started,
                  size_t requests, size_t planned, const cmx_perf::Totals& t) const {
        const auto elapsed = cmx_perf::Now() - started;
        LOG(INFO) << "CMX_PERF_BATCH pid=" << getpid() << " driver=" << perf_id_
                  << " batch=" << batch << " type=" << context.type
                  << " trace=" << context.trace << " restore=" << context.restore
                  << " caller=" << cmx_perf::Tid() << " owner=" << owner_tid_
                  << " depth=" << effective_io_depth_ << " requests=" << requests
                  << " adapter_ns=" << context.adapter_ns << " objects=" << context.objects
                  << " shared=" << (planned == 0 && t.ops != 0)
                  << " planned=" << planned << " total_ns=" << elapsed << t;
    }

    tl::expected<void, ErrorCode> InitializeOnDataOwner() {
        submit_size_ = config_.submit_batch_size;
        auto effective_depth = ResolveDeploymentIoDepthLimit(
            config_.deployment_config_path, config_.io_depth, submit_size_);
        if (!effective_depth) {
            return tl::make_unexpected(effective_depth.error());
        }
        effective_io_depth_ = *effective_depth;
        // Legacy chunks count objects. Opt-in windows count public LOAD ops;
        // the descriptor width was already capped by common.max_descriptors.
        read_ops_ = effective_io_depth_;
        read_objects_ = effective_io_depth_;
        if (config_.max_inflight_batches) {
            read_ops_ = std::min(config_.max_inflight_batches, effective_io_depth_);
            // Widen before multiplying two uint32_t limits.
            read_objects_ = uint64_t{submit_size_} * read_ops_;
        } else {
            submit_size_ = std::min(submit_size_, effective_io_depth_);
        }
        data_owner_.SetPriorityLimit(config_.enable_fg_priority
                                         ? config_.max_consecutive_fg_chunks : 0);
        LOG(INFO) << "CMX enable_fg_priority=" << config_.enable_fg_priority
                  << " max_consecutive_fg_chunks=" << config_.max_consecutive_fg_chunks
                  << " chunks_per_dispatch=" << config_.chunks_per_dispatch
                  << " submit_batch_size=" << submit_size_
                  << " max_inflight_batches=" << config_.max_inflight_batches
                  << " enable_shared_window=" << config_.enable_shared_window
                  << " max_active_batchgets=" << config_.max_active_batchgets
                  << " read_op_limit=" << read_ops_
                  << " read_object_limit=" << read_objects_
                  << " enable_direct_dram_io=" << config_.enable_direct_dram_io;

        const std::string resolved_instance_key =
            ExpandRankPlaceholders(config_.instance_key);
        const std::string resolved_worker_id =
            config_.worker_id.empty()
                ? ("mooncake-" + std::to_string(::getpid()))
                : ExpandRankPlaceholders(config_.worker_id);
        CmxWorkerContextC worker_ctx{};
        worker_ctx.instance_key = resolved_instance_key.c_str();
        worker_ctx.worker_id = resolved_worker_id.c_str();
        worker_ctx.visible_device_ordinal = -1;
        worker_ctx.reserved = 0;

        uint64_t opened_client = 0;
        const int32_t open_rc =
            api_.client_open(config_.deployment_config_path.c_str(),
                             config_.bucket_name.c_str(), &worker_ctx,
                             &opened_client);
        if (open_rc != CMX_OK || opened_client == 0) {
            if (open_rc == CMX_E_CLIENT_QUARANTINED) {
                quarantined_.store(true, std::memory_order_release);
            }
            return tl::make_unexpected(
                open_rc == CMX_OK ? ErrorCode::INTERNAL_ERROR
                                  : MapCmxResult(open_rc, false, false));
        }
        client_.store(opened_client, std::memory_order_release);

        auto staging = mem_ops_.alloc_dram(
            static_cast<size_t>(config_.staging_buffer_bytes));
        if (!staging) {
            CleanupDataResourcesOnDataOwner();
            return tl::make_unexpected(staging.error());
        }
        staging_ptr_ = *staging;
        if (staging_ptr_ == nullptr ||
            reinterpret_cast<uintptr_t>(staging_ptr_) % 4096 != 0) {
            CleanupDataResourcesOnDataOwner();
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        uint64_t staging_handle = 0;
        CmxMemRegionC region{};
        region.address = reinterpret_cast<uint64_t>(staging_ptr_);
        region.length = config_.staging_buffer_bytes;
        const int32_t reg_rc = api_.mem_register_dram_v1(
            opened_client, &region, &staging_handle);
        if (reg_rc != CMX_OK || staging_handle == 0) {
            if (reg_rc == CMX_E_CLIENT_QUARANTINED) {
                quarantined_.store(true, std::memory_order_release);
            }
            CleanupDataResourcesOnDataOwner();
            return tl::make_unexpected(
                reg_rc == CMX_OK ? ErrorCode::INTERNAL_ERROR
                                 : MapCmxResult(reg_rc, false, false));
        }
        staging_handle_ = staging_handle;
        if (perf_id_) {
            owner_tid_ = cmx_perf::Tid();
            LOG(INFO) << "CMX_PERF_INIT pid=" << getpid() << " driver=" << perf_id_
                      << " owner=" << owner_tid_ << " configured=" << config_.io_depth
                      << " depth=" << effective_io_depth_
                      << " staging=" << config_.staging_buffer_bytes
                      << " poll_us=" << config_.poll_interval_us;
        }
        return {};
    }

    void CleanupDataResourcesOnDataOwner() {
        const uint64_t client = client_.load(std::memory_order_acquire);
        const auto close_deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(config_.close_timeout_ms);

        auto poll_for_cleanup = [&]() -> bool {
            std::vector<CmxKvbCompletionC> completions(64);
            uint32_t count = 0;
            const int32_t poll_rc = api_.client_poll(
                client, completions.data(),
                static_cast<uint32_t>(completions.size()), &count);
            if (poll_rc != CMX_OK || count > completions.size()) {
                quarantined_.store(true, std::memory_order_release);
                LOG(ERROR) << "cmx_client_poll during cleanup failed (rc="
                           << poll_rc << ", count=" << count
                           << "); quarantining client";
                return false;
            }
            for (uint32_t i = 0; i < count; ++i) {
                if (completions[i].result == CMX_E_CLIENT_QUARANTINED) {
                    quarantined_.store(true, std::memory_order_release);
                    return false;
                }
            }
            if (count == 0) {
                SleepBounded(close_deadline, config_.poll_interval_us);
            }
            return true;
        };

        auto unregister = [&](uint64_t& handle) {
            if (!handle || !client || quarantined_.load()) return;
            int32_t rc = api_.mem_unregister(client, handle);
            while (rc == CMX_E_BUSY &&
                   !quarantined_.load(std::memory_order_acquire) &&
                   std::chrono::steady_clock::now() < close_deadline) {
                if (!poll_for_cleanup()) {
                    rc = CMX_E_CLIENT_QUARANTINED;
                    break;
                }
                if (std::chrono::steady_clock::now() >= close_deadline) break;
                rc = api_.mem_unregister(client, handle);
            }
            if (rc == CMX_OK) {
                handle = 0;
            } else {
                quarantined_.store(true, std::memory_order_release);
                LOG(ERROR) << "cmx_mem_unregister failed (rc=" << rc
                           << "); retaining registered buffer until process exit";
            }
        };
        unregister(unified_handle_);
        unregister(staging_handle_);

        if (client != 0) {
            uint32_t close_ms =
                std::max<uint32_t>(1, RemainingTimeoutMs(close_deadline));
            int32_t close_rc = api_.client_close(client, close_ms);
            while (close_rc == CMX_E_BUSY &&
                   !quarantined_.load(std::memory_order_acquire) &&
                   std::chrono::steady_clock::now() < close_deadline) {
                if (!poll_for_cleanup()) {
                    close_rc = CMX_E_CLIENT_QUARANTINED;
                    break;
                }
                const uint32_t rem_ms = RemainingTimeoutMs(close_deadline);
                if (rem_ms == 0) break;
                close_rc = api_.client_close(client, rem_ms);
            }
            if (close_rc == CMX_OK) {
                client_.store(0, std::memory_order_release);
            } else {
                quarantined_.store(true, std::memory_order_release);
                LOG(ERROR) << "cmx_client_close failed (rc=" << close_rc
                           << "); retaining client handle and registered "
                              "buffers until process exit";
            }
        }
        {
            std::lock_guard lock(pool_mutex_);
            if (unified_handle_) {
                // Mirror staging quarantine: registration may still reference DRAM.
                LOG(ERROR) << "CMX retaining unified pool until process exit";
                (void)unified_pool_.release();
                unified_handle_ = 0;
            }
            unified_pool_.reset();
            rejected_pool_.reset();
        }
        if (!quarantined_.load(std::memory_order_acquire) &&
            client_.load(std::memory_order_acquire) == 0) {
            if (staging_ptr_ && staging_handle_ == 0) {
                mem_ops_.free_dram(staging_ptr_);
                staging_ptr_ = nullptr;
            }
        }
    }

    // Chunks outlive all polls (including busy retry and cancellation drain).
    using Group = std::span<const ChunkItem>;
    using Inflight = std::unordered_map<uint64_t, Group>;
    using Terminal = std::function<void(Group, int32_t)>;

    enum class PollStepOutcome { kAdvanced, kEmpty, kError };

    PollStepOutcome PollStep(
        Inflight& inflight,
        std::vector<CmxKvbCompletionC>& completions,
        bool timed_out_phase,
        const Terminal& on_terminal) {
        uint32_t count = 0;
        auto* perf = cmx_perf::current;
        const auto poll_begin = perf ? cmx_perf::Now() : 0;
        const int32_t rc = api_.client_poll(
            client_.load(std::memory_order_acquire), completions.data(),
            static_cast<uint32_t>(completions.size()), &count);
        if (perf) {
            ++perf->polls;
            perf->poll_time += cmx_perf::Now() - poll_begin;
            if (rc == CMX_OK && count == 0) ++perf->empty;
        }
        if (rc != CMX_OK || count > completions.size()) {
            const int32_t err_rc = rc != CMX_OK ? rc : CMX_E_INTERNAL;
            // Any poll failure with active in-flight ops leaves DMA completion
            // state unknown, so quarantine to protect staging buffers from
            // reuse or deallocation.
            if (!inflight.empty() || err_rc == CMX_E_CLIENT_QUARANTINED) {
                quarantined_.store(true, std::memory_order_release);
                LOG(ERROR) << "cmx_client_poll failed (rc=" << rc
                           << ", count=" << count << ") with " << inflight.size()
                           << " inflight CMX operations; client quarantined";
            }
            for (const auto& [op_id, group] : inflight) {
                (void)op_id;
                on_terminal(group,
                            timed_out_phase &&
                                    err_rc != CMX_E_CLIENT_QUARANTINED
                                ? CMX_E_TIMEOUT
                                : err_rc);
            }
            inflight.clear();
            return PollStepOutcome::kError;
        }
        size_t consumed_tracked = 0;
        for (uint32_t i = 0; i < count; ++i) {
            const auto& comp = completions[i];
            if (comp.result == CMX_E_CLIENT_QUARANTINED) {
                quarantined_.store(true, std::memory_order_release);
            }
            auto it = inflight.find(comp.op_id);
            if (it == inflight.end()) continue;
            const Group group = it->second;
            inflight.erase(it);
            if (perf) perf->Completed(cmx_perf::Now(), group.size());
            on_terminal(group, comp.result);
            ++consumed_tracked;
        }
        return consumed_tracked > 0 ? PollStepOutcome::kAdvanced
                                    : PollStepOutcome::kEmpty;
    }

    bool PollUntilSettled(
        Inflight& inflight,
        std::chrono::steady_clock::time_point deadline,
        const Terminal& on_terminal) {
        const size_t poll_cap =
            std::max<size_t>(16, std::min<size_t>(inflight.size() * 2, 1024));
        std::vector<CmxKvbCompletionC> completions(poll_cap);

        while (!inflight.empty() &&
               std::chrono::steady_clock::now() < deadline) {
            const auto outcome = PollStep(inflight,
                                          completions, false, on_terminal);
            if (outcome == PollStepOutcome::kError) {
                return false;
            }
            if (!inflight.empty() && outcome == PollStepOutcome::kEmpty) {
                SleepBounded(deadline, config_.poll_interval_us);
            }
        }

        if (inflight.empty()) {
            return !quarantined_.load(std::memory_order_acquire);
        }

        // Cancel all remaining timed-out ops and wait for physical DMA drain.
        const uint64_t client = client_.load(std::memory_order_acquire);
        for (const auto& [op_id, group] : inflight) {
            (void)group;
            const int32_t cancel_rc = api_.kvb_cancel(client, op_id);
            if (cancel_rc == CMX_E_CLIENT_QUARANTINED) {
                quarantined_.store(true, std::memory_order_release);
            }
        }
        const auto drain_deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(config_.close_timeout_ms);
        while (!inflight.empty() &&
               std::chrono::steady_clock::now() < drain_deadline) {
            const auto outcome = PollStep(inflight,
                                          completions, true, on_terminal);
            if (outcome == PollStepOutcome::kError) {
                return !quarantined_.load(std::memory_order_acquire);
            }
            if (!inflight.empty() && outcome == PollStepOutcome::kEmpty) {
                SleepBounded(drain_deadline, config_.poll_interval_us);
            }
        }

        if (!inflight.empty()) {
            quarantined_.store(true, std::memory_order_release);
            for (const auto& [op_id, group] : inflight) {
                (void)op_id;
                on_terminal(group, CMX_E_CLIENT_QUARANTINED);
            }
            inflight.clear();
            LOG(ERROR) << "Timed out waiting for cancelled CMX operations to "
                          "drain; client quarantined";
            return false;
        }
        return !quarantined_.load(std::memory_order_acquire);
    }

    template <typename SubmitFn>
    int32_t SubmitWithBusyRetry(
        SubmitFn&& submit_fn,
        Inflight& inflight,
        std::chrono::steady_clock::time_point deadline,
        const Terminal& on_terminal,
        uint64_t* out_op_id, size_t descriptors = 1) {
        const size_t poll_cap =
            std::max<size_t>(16, std::min<size_t>(effective_io_depth_ * 2, 1024));
        std::vector<CmxKvbCompletionC> completions(poll_cap);

        while (!quarantined_.load(std::memory_order_acquire)) {
            const uint32_t rem_ms = RemainingTimeoutMs(deadline);
            if (rem_ms == 0) {
                return CMX_E_TIMEOUT;
            }
            *out_op_id = 0;
            auto* perf = cmx_perf::current;
            const auto begin = perf ? cmx_perf::Now() : 0;
            const int32_t rc = submit_fn(rem_ms, out_op_id);
            if (perf) {
                if (perf->attempts == 0) perf->first_submit = begin;
                ++perf->attempts;
                perf->last_submit = cmx_perf::Now();
                perf->submit += perf->last_submit - begin;
                if (rc == CMX_E_BUSY) ++perf->busy;
                if (rc == CMX_OK && *out_op_id)
                    perf->Submitted(perf->last_submit, descriptors);
            }
            if (rc != CMX_E_BUSY) {
                return rc;
            }

            while (!quarantined_.load(std::memory_order_acquire) &&
                   std::chrono::steady_clock::now() < deadline) {
                const auto outcome = PollStep(inflight,
                                              completions, false, on_terminal);
                if (outcome == PollStepOutcome::kError) {
                    return quarantined_.load(std::memory_order_acquire)
                               ? CMX_E_CLIENT_QUARANTINED
                               : CMX_E_INTERNAL;
                }
                if (outcome == PollStepOutcome::kAdvanced) {
                    break;
                }
                SleepBounded(deadline, config_.poll_interval_us);
                if (inflight.empty()) {
                    break;
                }
            }
            if (perf) perf->busy_wait += cmx_perf::Now() - perf->last_submit;
            if (std::chrono::steady_clock::now() >= deadline) {
                return CMX_E_TIMEOUT;
            }
        }
        return CMX_E_CLIENT_QUARANTINED;
    }

    // A registered pool is not a lease on all of its bytes. Validate each
    // range against an actual live allocation, including after adapter filtering.
    static void MarkOwnedRanges(const cmx::UnifiedIoTarget& target,
                                std::span<const CmxIoRequest> requests,
                                std::vector<ChunkItem>& items,
                                Leases& leases, bool write) {
        leases.assign(target.views.begin(), target.views.end());
        std::vector<std::pair<uintptr_t, size_t>> ranges;
        ranges.reserve(leases.size());
        for (const auto& view : leases) {
            if (view && target.Contains(view->ptr(), view->size())) {
                ranges.emplace_back(reinterpret_cast<uintptr_t>(view->ptr()),
                                    view->size());
            }
        }
        std::sort(ranges.begin(), ranges.end());
        for (auto& item : items) {
            const auto& req = requests[item.req_index];
            const auto* ptr = req.slices.front().ptr;
            if (!target.Contains(ptr, req.size)) continue;
            const auto start = reinterpret_cast<uintptr_t>(ptr);
            auto it = std::upper_bound(ranges.begin(), ranges.end(), start,
                [](uintptr_t addr, const auto& range) { return addr < range.first; });
            if (it == ranges.begin()) continue;
            --it;
            if (req.size > it->second || start - it->first > it->second - req.size)
                continue;
            // D2H packs multiple slices consecutively in the same write
            // allocation. Never merge across gaps or distinct allocations.
            if (!write && req.slices.size() != 1) continue;
            size_t offset = 0;
            for (const auto& slice : req.slices) {
                if (reinterpret_cast<uintptr_t>(slice.ptr) != start + offset) break;
                offset += slice.size;
            }
            item.direct_eligible = offset == req.size;
        }
    }

    // Preserve the same quarantine guarantee on exceptional exits, e.g.
    // failure to allocate an inflight record after an accepted submit.
    struct DirectGuard {
        CmxClientSdkDriver& driver;
        Leases& leases;
        bool armed;
        ~DirectGuard() {
            if (!armed) return;
            driver.quarantined_.store(true, std::memory_order_release);
            driver.unified_pool_->quarantined_views.swap(leases);
            LOG(ERROR) << "CMX quarantined: retaining direct I/O arena views";
        }
    };

    void ExecutePutChunkOnDataOwner(std::span<const CmxIoRequest> requests,
                                    const std::vector<ChunkItem>& chunk,
                                    CmxIoResults& results,
                                    const cmx::UnifiedIoTarget* source,
                                    Leases& leases) {
        const uint64_t client = client_.load(std::memory_order_acquire);
        if (quarantined_.load(std::memory_order_acquire) || client == 0) {
            for (const auto& item : chunk) {
                results[item.req_index] =
                    tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
            return;
        }
        const bool registered = chunk.front().direct_eligible;
        // A direct plan has no staging slots. Never silently change its path.
        if (registered && (!source || !unified_handle_ || !MatchesPool(*source))) {
            for (const auto& item : chunk)
                results[item.req_index] = tl::make_unexpected(
                    ErrorCode::DFS_SERVICE_UNAVAILABLE);
            return;
        }
        DirectGuard guard{*this, leases, registered};
        Inflight inflight;
        auto* staging_base = static_cast<uint8_t*>(staging_ptr_);
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(
                                  config_.operation_timeout_ms);
        const Terminal on_terminal = [&](Group group, int32_t comp_rc) {
            const auto req_idx = group.front().req_index;
            if (comp_rc == CMX_OK) {
                if (registered && group.front().direct_eligible && cmx_perf::current) {
                    ++cmx_perf::current->direct_objects;
                    cmx_perf::current->direct_bytes += requests[req_idx].size;
                }
                results[req_idx] = {};
            } else {
                results[req_idx] =
                    tl::make_unexpected(MapCmxResult(comp_rc, true, false));
            }
        };

        for (size_t ci = 0; ci < chunk.size(); ++ci) {
            if (quarantined_.load(std::memory_order_acquire)) {
                for (size_t rem = ci; rem < chunk.size(); ++rem) {
                    results[chunk[rem].req_index] = tl::make_unexpected(
                        ErrorCode::DFS_SERVICE_UNAVAILABLE);
                }
                break;
            }
            const auto& item = chunk[ci];
            const auto& req = requests[item.req_index];
            if (std::chrono::steady_clock::now() >= deadline) {
                results[item.req_index] =
                    tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
                continue;
            }
            CmxKvbIoDescC desc{};
            desc.kvb = MakeCmxKvbId(req.provider_key);
            if (registered && item.direct_eligible) {
                desc.memory = unified_handle_;
                desc.memory_offset = reinterpret_cast<uintptr_t>(req.slices.front().ptr)
                                     - unified_pool_->base;
            } else {
                auto* perf = cmx_perf::current;
                const auto begin = perf ? cmx_perf::Now() : 0;
                uint64_t slice_off = 0;
                for (const auto& slice : req.slices) {
                    std::memcpy(staging_base + item.staging_offset + slice_off,
                                slice.ptr, slice.size);
                    slice_off += slice.size;
                }
                if (perf) {
                    perf->copy_time += cmx_perf::Now() - begin;
                    perf->copies += req.slices.size();
                    perf->copied += req.size;
                }
                desc.memory = staging_handle_;
                desc.memory_offset = item.staging_offset;
            }
            desc.object_offset = 0;
            desc.length = req.size;
            desc.kvb_length = req.size;

            uint64_t op_id = 0;
            int32_t rc = SubmitWithBusyRetry(
                [&](uint32_t rem_ms, uint64_t* out_op) {
                    return api_.kvb_save_v1(client, &desc, 1, rem_ms, out_op);
                },
                inflight, deadline, on_terminal, &op_id);
            if (rc != CMX_OK || op_id == 0) {
                if (rc == CMX_E_CLIENT_QUARANTINED || (registered && rc == CMX_OK)) {
                    quarantined_.store(true, std::memory_order_release);
                }
                results[item.req_index] = tl::make_unexpected(
                    rc == CMX_OK ? ErrorCode::INTERNAL_ERROR
                                 : MapCmxResult(rc, true, false));
                continue;
            }
            inflight.emplace(op_id, Group(&item, 1));
        }

        PollUntilSettled(inflight, deadline, on_terminal);
        if (!quarantined_.load(std::memory_order_acquire)) guard.armed = false;
    }

    bool MatchesPool(const cmx::UnifiedIoTarget& target) const {
        return unified_pool_ && unified_pool_->owner == target.pool &&
               unified_pool_->base == target.base && unified_pool_->bytes == target.bytes;
    }

    // Register at most one stable unified pool per Client on the DataOwner.
    bool PrepareDirectPool(uint64_t client, const cmx::UnifiedIoTarget& target) {
        if (target.views.empty() || !target.pool || !target.base ||
            target.base % 4096 || !target.bytes || target.bytes % 4096 ||
            target.bytes > std::numeric_limits<uintptr_t>::max() - target.base)
            return false;
        if (unified_handle_) return MatchesPool(target);
        if (rejected_pool_.lock() == target.pool) return false;
        auto pool = std::make_unique<RegisteredPool>();
        pool->owner = target.pool;
        pool->base = target.base;
        pool->bytes = target.bytes;
        CmxMemRegionC region{target.base, target.bytes};
        uint64_t handle = 0;
        const auto rc = api_.mem_register_dram_v1(client, &region, &handle);
        if (rc != CMX_OK || !handle) {
            if (rc == CMX_E_CLIENT_QUARANTINED || rc == CMX_OK) {
                quarantined_.store(true, std::memory_order_release);
                if (rc == CMX_OK) (void)pool.release();
            }
            if (rc != CMX_E_BUSY) rejected_pool_ = target.pool;
            LOG_EVERY_N(WARNING, 100) << "CMX unified registration failed rc=" << rc;
            return false;
        }
        unified_pool_ = std::move(pool);
        unified_handle_ = handle;
        LOG(INFO) << "CMX unified DRAM registered bytes=" << target.bytes;
        return true;
    }

    void ExecuteGetChunkOnDataOwner(std::span<const CmxIoRequest> requests,
                                    const std::vector<ChunkItem>& chunk,
                                    CmxIoResults& results,
                                    std::vector<size_t>& io_failed_indices,
                                    const cmx::UnifiedIoTarget* target,
                                    Leases& leases) {
        const uint64_t client = client_.load(std::memory_order_acquire);
        if (quarantined_.load(std::memory_order_acquire) || client == 0) {
            for (const auto& item : chunk) {
                results[item.req_index] =
                    tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
            return;
        }
        const bool direct = chunk.front().direct_eligible;
        // A direct plan has no staging slots. Never silently change its path.
        if (direct && (!target || !unified_handle_ || !MatchesPool(*target))) {
            for (const auto& item : chunk)
                results[item.req_index] = tl::make_unexpected(
                    ErrorCode::DFS_SERVICE_UNAVAILABLE);
            return;
        }
        DirectGuard guard{*this, leases, direct};
        Inflight inflight;
        auto* staging_base = static_cast<uint8_t*>(staging_ptr_);
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(
                                  config_.operation_timeout_ms);
        auto finish = [&](size_t req_idx, uint64_t off, int32_t comp_rc) {
            if (comp_rc != CMX_OK) {
                if (comp_rc == CMX_E_IO) io_failed_indices.push_back(req_idx);
                results[req_idx] =
                    tl::make_unexpected(MapCmxResult(comp_rc, false, true));
                return;
            }
            const auto& req = requests[req_idx];
            if (direct) {
                if (auto* perf = cmx_perf::current) {
                    ++perf->direct_objects;
                    perf->direct_bytes += req.size;
                }
                results[req_idx] = {};
                return;
            }
            uint64_t slice_off = 0;
            for (const auto& slice : req.slices) {
                auto* perf = cmx_perf::current;
                const auto begin = perf ? cmx_perf::Now() : 0;
                std::memcpy(slice.ptr, staging_base + off + slice_off,
                            slice.size);
                if (perf) {
                    perf->copy_time += cmx_perf::Now() - begin;
                    ++perf->copies;
                    perf->copied += slice.size;
                }
                slice_off += slice.size;
            }
            results[req_idx] = {};
        };

        // A failed aggregate has no per-object status. Never consume its
        // bytes. Retry only recoverable read errors after draining the round,
        // using the original deadline and disjoint staging slots.
        std::vector<Group> retry;
        const Terminal on_terminal = [&](Group group, int32_t rc) {
            if (group.size() > 1 && rc == CMX_E_IO && !quarantined_.load() &&
                std::chrono::steady_clock::now() < deadline) {
                retry.push_back(group);
                if (auto* c = cmx_perf::current) ++c->fallbacks;
                return;
            }
            for (const auto& item : group)
                finish(item.req_index, item.staging_offset, rc);
        };

        CmxKvbIoDescC single{};
        std::vector<CmxKvbIoDescC> multiple;
        const size_t width = std::min<size_t>(submit_size_, chunk.size());
        if (width > 1) multiple.resize(width);
        auto submit = [&](Group group) {
            if (quarantined_.load(std::memory_order_acquire)) {
                for (const auto& item : group)
                    results[item.req_index] = tl::make_unexpected(
                        ErrorCode::DFS_SERVICE_UNAVAILABLE);
                return;
            }
            auto* descs = group.size() == 1 ? &single : multiple.data();
            for (size_t i = 0; i < group.size(); ++i) {
                const auto& item = group[i];
                const auto& req = requests[item.req_index];
                auto& desc = descs[i];
                desc.kvb = MakeCmxKvbId(req.provider_key);
                desc.memory = direct ? unified_handle_ : staging_handle_;
                desc.memory_offset = direct
                    ? reinterpret_cast<uintptr_t>(req.slices.front().ptr) - unified_pool_->base
                    : item.staging_offset;
                desc.object_offset = 0;
                desc.length = req.size;
                desc.kvb_length = req.size;
            }
            uint64_t op_id = 0;
            const auto count = static_cast<uint32_t>(group.size());
            const int32_t rc = SubmitWithBusyRetry(
                [&](uint32_t rem_ms, uint64_t* out_op) {
                    return api_.kvb_load_v1(client, descs, count, rem_ms, out_op);
                }, inflight, deadline, on_terminal, &op_id, count);
            if (rc == CMX_OK && op_id) {
                inflight.emplace(op_id, group);
                return;
            }
            if (rc == CMX_E_CLIENT_QUARANTINED || rc == CMX_OK)
                quarantined_.store(true, std::memory_order_release);
            on_terminal(group, rc == CMX_OK ? CMX_E_INTERNAL : rc);
        };
        for (size_t i = 0; i < chunk.size(); i += width) {
            submit(Group(chunk).subspan(i, std::min(width, chunk.size() - i)));
        }
        PollUntilSettled(inflight, deadline, on_terminal);
        for (const auto group : retry) {
            // Each retried object now consumes a full operation slot. Drain
            // before reusing the budget, never resetting the chunk deadline.
            for (const auto& item : group) {
                if (inflight.size() >= read_ops_)
                    PollUntilSettled(inflight, deadline, on_terminal);
                submit(Group(&item, 1));
            }
        }
        if (!retry.empty()) PollUntilSettled(inflight, deadline, on_terminal);
        // Unknown DMA completion keeps the guard armed. A pool reference
        // alone would not stop the allocator from reusing the view slots.
        if (!quarantined_.load(std::memory_order_acquire)) guard.armed = false;
    }

    void DisambiguateGetFailures(std::span<const CmxIoRequest> requests,
                                 const std::vector<size_t>& failed_indices,
                                 CmxIoResults& results) {
        const size_t query_batch = std::max<size_t>(1, effective_io_depth_);
        for (size_t offset = 0; offset < failed_indices.size();
             offset += query_batch) {
            if (quarantined_.load(std::memory_order_acquire)) return;
            const size_t count =
                std::min(query_batch, failed_indices.size() - offset);
            std::vector<CmxKvbIdC> kvbs;
            kvbs.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                kvbs.push_back(
                    MakeCmxKvbId(requests[failed_indices[offset + i]].provider_key));
            }
            std::vector<uint32_t> lengths;
            lengths.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                lengths.push_back(static_cast<uint32_t>(
                    requests[failed_indices[offset + i]].size));
            }
            std::vector<CmxKvbQueryResultC> query_results(kvbs.size());
            const int32_t rc = meta_owner_.DispatchOr(
                [&]() -> int32_t {
                    const uint64_t client =
                        client_.load(std::memory_order_acquire);
                    if (client == 0 ||
                        !initialized_.load(std::memory_order_acquire)) {
                        return CMX_E_NOT_READY;
                    }
                    if (immutable_kv_) {
                        return api_.kvb_query_known_layout(
                            client, kvbs.data(), lengths.data(),
                            static_cast<uint32_t>(kvbs.size()),
                            BoundedTimeoutMs(config_.operation_timeout_ms),
                            query_results.data(), nullptr);
                    }
                    return api_.kvb_query(
                        client, kvbs.data(), static_cast<uint32_t>(kvbs.size()),
                        BoundedTimeoutMs(config_.operation_timeout_ms),
                        query_results.data());
                },
                CMX_E_NOT_READY);
            if (rc != CMX_OK) {
                if (rc == CMX_E_CLIENT_QUARANTINED) {
                    quarantined_.store(true, std::memory_order_release);
                }
                return;
            }
            for (size_t i = 0; i < count; ++i) {
                if (query_results[i].status == CMX_KVB_MISSING) {
                    results[failed_indices[offset + i]] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                }
            }
        }
    }

    CmxConfig config_;
    CmxClientApi api_;
    CmxMemoryOps mem_ops_;

    std::mutex lifecycle_mutex_;
    std::atomic<bool> initialized_{false};
    std::atomic<bool> quarantined_{false};
    const uint64_t perf_id_ = cmx_perf::Level() ? cmx_perf::NextId() : 0;
    long owner_tid_ = 0;
    DedicatedWorkerThread data_owner_;
    DedicatedWorkerThread meta_owner_;

    std::atomic<uint64_t> client_{0};
    void* staging_ptr_ = nullptr;
    uint64_t staging_handle_ = 0;
    // Accessed only on the DataOwner thread.
    struct RegisteredPool {
        std::shared_ptr<void> owner;
        uintptr_t base;
        size_t bytes;
        // Keep both the backing allocation and its occupied slots pinned if
        // outstanding DMA cannot be ruled out. Never allocate on quarantine.
        Leases quarantined_views;
    };
    std::mutex pool_mutex_;  // Protect publication to caller-side planners.
    std::unique_ptr<RegisteredPool> unified_pool_;
    std::weak_ptr<void> rejected_pool_;
    uint64_t unified_handle_ = 0;
    uint32_t effective_io_depth_ = 1;
    uint32_t submit_size_ = 1;
    uint32_t read_ops_ = 1;
    uint64_t read_objects_ = 1;
    bool immutable_kv_ = false;
};

}  // namespace

tl::expected<CmxClientApi, ErrorCode> LoadCmxClientApi(
    const std::string& library_path) {
    void* handle =
        OpenResidentSharedLibrary(library_path, RTLD_NOW | RTLD_LOCAL);
    if (handle == nullptr) {
        LOG(WARNING) << "CMX SDK library '" << library_path
                     << "' is unavailable: " << ::dlerror();
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    CmxClientApi api;
    auto* abi_fn =
        ResolveRequiredSymbol<uint32_t (*)()>(handle, "cmx_client_abi_version");
    if (abi_fn == nullptr) {
        LOG(ERROR) << "CMX SDK library '" << library_path
                   << "' missing symbol cmx_client_abi_version";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    api.abi_version = abi_fn();
    if (api.abi_version != kCmxClientAbiVersionV1) {
        LOG(ERROR) << "Expected CMX client ABI v1, got " << api.abi_version;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto* open_fn =
        ResolveRequiredSymbol<int32_t (*)(const char*, const char*,
                                          const CmxWorkerContextC*, uint64_t*)>(
            handle, "cmx_client_open");
    auto* unreg_fn = ResolveRequiredSymbol<int32_t (*)(uint64_t, uint64_t)>(
        handle, "cmx_mem_unregister");
    auto* query_fn =
        ResolveRequiredSymbol<int32_t (*)(uint64_t, const CmxKvbIdC*, uint32_t,
                                          uint32_t, CmxKvbQueryResultC*)>(
            handle, "cmx_kvb_query");
    auto* poll_fn =
        ResolveRequiredSymbol<int32_t (*)(uint64_t, CmxKvbCompletionC*,
                                          uint32_t, uint32_t*)>(
            handle, "cmx_client_poll");
    auto* cancel_fn = ResolveRequiredSymbol<int32_t (*)(uint64_t, uint64_t)>(
        handle, "cmx_kvb_cancel");
    auto* status_fn = ResolveRequiredSymbol<int32_t (*)(uint64_t, uint32_t*)>(
        handle, "cmx_client_status");
    auto* close_fn = ResolveRequiredSymbol<int32_t (*)(uint64_t, uint32_t)>(
        handle, "cmx_client_close");
    if (!open_fn || !unreg_fn || !query_fn || !poll_fn || !cancel_fn ||
        !status_fn || !close_fn) {
        LOG(ERROR) << "CMX SDK library '" << library_path
                   << "' is missing required core cmx_client_*/cmx_kvb_* symbols";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    api.client_open = open_fn;
    api.mem_unregister = unreg_fn;
    api.kvb_query = query_fn;
    api.kvb_query_known_layout = ResolveRequiredSymbol<int32_t (*)(
        uint64_t, const CmxKvbIdC*, const uint32_t*, uint32_t, uint32_t,
        CmxKvbQueryResultC*, uint64_t*)>(handle, "cmx_kvb_query_known_layout");
    api.client_poll = poll_fn;
    api.kvb_cancel = cancel_fn;
    api.client_status = status_fn;
    api.client_close = close_fn;

    auto* reg_dram_v1 = ResolveRequiredSymbol<int32_t (*)(
        uint64_t, const CmxMemRegionC*, uint64_t*)>(handle,
                                                    "cmx_mem_register_dram_v1");
    auto* load_v1 = ResolveRequiredSymbol<int32_t (*)(
        uint64_t, const CmxKvbIoDescC*, uint32_t, uint32_t, uint64_t*)>(
        handle, "cmx_kvb_load");
    auto* save_v1 = ResolveRequiredSymbol<int32_t (*)(
        uint64_t, const CmxKvbIoDescC*, uint32_t, uint32_t, uint64_t*)>(
        handle, "cmx_kvb_save");
    if (!reg_dram_v1 || !load_v1 || !save_v1) {
        LOG(ERROR) << "CMX SDK ABI v1 library missing DRAM registration/load/save";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    api.mem_register_dram_v1 = reg_dram_v1;
    api.kvb_load_v1 = load_v1;
    api.kvb_save_v1 = save_v1;
    return api;
}

tl::expected<CmxMemoryOps, ErrorCode> CreateDefaultCmxMemoryOps() {
    CmxMemoryOps ops;
    ops.alloc_dram = [](size_t bytes) -> tl::expected<void*, ErrorCode> {
        void* ptr = nullptr;
        if (::posix_memalign(&ptr, 4096, bytes) != 0 || ptr == nullptr) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        return ptr;
    };
    ops.free_dram = [](void* ptr) { std::free(ptr); };
    return ops;
}

tl::expected<std::unique_ptr<CmxDriver>, ErrorCode>
CreateCmxClientDriverWithApiForTesting(const CmxConfig& config,
                                       CmxClientApi api,
                                       CmxMemoryOps mem_ops) {
    if (!config.Validate() || !ValidateClientApi(api) ||
        !ValidateMemoryOps(mem_ops)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return std::make_unique<CmxClientSdkDriver>(config, std::move(api),
                                                std::move(mem_ops));
}

void SetCmxDriverFactoryForTesting(CmxDriverFactory factory) {
    std::lock_guard lock(TestDriverFactoryMutex());
    TestDriverFactorySlot() = std::move(factory);
}

tl::expected<std::unique_ptr<CmxDriver>, ErrorCode> CreateCmxSdkDriver(
    const CmxConfig& config) {
    if (!config.Validate()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    {
        std::lock_guard lock(TestDriverFactoryMutex());
        if (TestDriverFactorySlot()) {
            return TestDriverFactorySlot()(config);
        }
    }
    auto api = LoadCmxClientApi(config.sdk_library_path);
    if (!api) {
        return tl::make_unexpected(api.error());
    }
    auto mem_ops = CreateDefaultCmxMemoryOps();
    if (!mem_ops) {
        return tl::make_unexpected(mem_ops.error());
    }
    return std::make_unique<CmxClientSdkDriver>(config, std::move(*api),
                                                std::move(*mem_ops));
}

}  // namespace mooncake
