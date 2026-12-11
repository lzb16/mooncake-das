#include "storage/distributed/immutable_bucket_allocator.h"

#include "ext/dfe_loader.h"
#include "storage/distributed/bucket_entry_layout.h"
#include "storage/distributed/dfs_log_limiter.h"

#include <glog/logging.h>
#include <sys/stat.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <future>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <tuple>
#include <unordered_set>
#include <utility>

#include <ylt/struct_pb.hpp>

#include "common/shrink_buckets.h"
#include "crc32c.h"
#include "bool_parser.h"
#include "master_metric_manager.h"
#include "thread_pool.h"
#include "config/distributed_storage_config.h"
#include "storage/distributed/posix_fs_adapter.h"
#ifdef USE_3FS
#include "storage/distributed/hf3fs_adapter.h"
#endif

namespace mooncake {

namespace {

constexpr const char* kBucketFilePrefix = "bucket_";
constexpr const char* kBucketDataSuffix = ".data";
constexpr const char* kBucketMetaSuffix = ".meta";
constexpr const char* kRetiredBucketsFile = ".mooncake_dfs_retired_buckets";
constexpr auto kBucketCreationRetryDelay = std::chrono::seconds(1);
constexpr size_t kRecoveryReplicaBatchSize = 4096;
constexpr size_t kMaxRecoveryReplicaBatches = 16;
constexpr size_t kRecoveryIndexSampleBuckets = 8;
// Cap the speculative reserve for skewed samples. The index can grow beyond it.
constexpr size_t kMaxRecoveryIndexReserve = 128 * 1024 * 1024;
constexpr double kRecoveryIndexReserveHeadroom = 1.05;

int64_t CurrentTimeNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

bool IsLive(BucketEntryState state) {
    return state == BucketEntryState::PENDING ||
           state == BucketEntryState::COMMITTED;
}

bool IsKnownEntryState(int32_t state) {
    return state == static_cast<int32_t>(BucketEntryState::PENDING) ||
           state == static_cast<int32_t>(BucketEntryState::COMMITTED) ||
           state == static_cast<int32_t>(BucketEntryState::TOMBSTONE);
}

struct RecoveryRetirementManifest {
    std::vector<int64_t> bucket_ids;
    uint32_t checksum = 0;
    YLT_REFL(RecoveryRetirementManifest, bucket_ids, checksum);
};

template <typename Snapshot>
uint32_t ComputeMetadataChecksum(Snapshot snapshot) {
    // The checksum covers the serialized form with the checksum field zeroed,
    // so verification can recompute it the same way after loading.
    snapshot.checksum = 0;
    std::string payload;
    struct_pb::to_pb(snapshot, payload);
    return Crc32cValue(payload.data(), payload.size());
}

/**
 * @brief Extract the bucket id from a `bucket_<id><suffix>` file name.
 */
std::optional<int64_t> ParseBucketFileName(const std::string& name,
                                           const char* suffix) {
    const std::string prefix(kBucketFilePrefix);
    const std::string tail(suffix);
    if (name.size() <= prefix.size() + tail.size()) return std::nullopt;
    if (name.compare(0, prefix.size(), prefix) != 0) return std::nullopt;
    if (name.compare(name.size() - tail.size(), tail.size(), tail) != 0) {
        return std::nullopt;
    }

    const std::string digits =
        name.substr(prefix.size(), name.size() - prefix.size() - tail.size());
    if (digits.empty() ||
        !std::all_of(digits.begin(), digits.end(),
                     [](unsigned char c) { return std::isdigit(c) != 0; })) {
        return std::nullopt;
    }
    try {
        const long long value = std::stoll(digits);
        if (value < 0 || value > kMaxBucketId) return std::nullopt;
        return static_cast<int64_t>(value);
    } catch (const std::exception&) {
        return std::nullopt;
    }
}

}  // namespace

ImmutableBucketAllocator::PendingEviction::~PendingEviction() {
    // An unresolved transaction must not leave the bucket frozen forever.
    // Note: `owner_` must still be set when AbortEviction is entered, because
    // that is how it recognises the transaction as its own; clearing it here
    // first would make the abort a silent no-op. AbortEviction clears it.
    if (owner_ != nullptr) {
        owner_->AbortEviction(std::move(*this), /*demote=*/false);
    }
}

ImmutableBucketAllocator::PendingEviction::PendingEviction(
    PendingEviction&& other) noexcept
    : owner_(std::exchange(other.owner_, nullptr)),
      bucket_id_(std::exchange(other.bucket_id_, -1)),
      invalidation_(other.invalidation_),
      force_one_(other.force_one_),
      bucket_identity_(std::move(other.bucket_identity_)),
      candidates_(std::move(other.candidates_)) {
    other.candidates_.clear();
}

ImmutableBucketAllocator::PendingEviction&
ImmutableBucketAllocator::PendingEviction::operator=(
    PendingEviction&& other) noexcept {
    if (this != &other) {
        if (owner_ != nullptr) {
            PendingEviction discarded;
            discarded.owner_ = std::exchange(owner_, nullptr);
            discarded.bucket_id_ = bucket_id_;
            discarded.bucket_identity_ = std::move(bucket_identity_);
            discarded.candidates_ = std::move(candidates_);
            discarded.owner_->AbortEviction(std::move(discarded),
                                            /*demote=*/false);
        }
        owner_ = std::exchange(other.owner_, nullptr);
        bucket_id_ = std::exchange(other.bucket_id_, -1);
        invalidation_ = other.invalidation_;
        force_one_ = other.force_one_;
        bucket_identity_ = std::move(other.bucket_identity_);
        candidates_ = std::move(other.candidates_);
        other.candidates_.clear();
    }
    return *this;
}

ImmutableBucketAllocator::~ImmutableBucketAllocator() {
    initialized_.store(false, std::memory_order_release);
    StopBucketWorkers();

    // A clean shutdown must not leave a sealed bucket's metadata unwritten.
    // The still-active bucket is deliberately left unpersisted: its data is
    // discarded on the next start, which is the accepted trade-off for keeping
    // the hot path free of metadata I/O.
    FlushDirtyMetadata();

    std::vector<int64_t> ready_bucket_ids;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& [id, state] : buckets_) {
            if (state->evicting) {
                MasterMetricManager::instance().add_dfs_bucket_pending_deletion(
                    -1, -static_cast<int64_t>(state->append_offset));
            }
        }
        ready_bucket_ids = DetachReadyBucketsLocked();
        UpdateBucketPoolMetricsLocked();
    }
    for (const int64_t bucket_id : ready_bucket_ids) {
        DeleteBucketFiles(bucket_id);
    }
    if (fs_adapter_) fs_adapter_->Shutdown();
}

std::string ImmutableBucketAllocator::FormatBucketId(int64_t bucket_id) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "%06lld",
                                static_cast<long long>(bucket_id));
    if (n <= 0) return {};
    return std::string(buf, static_cast<size_t>(n));
}

std::string ImmutableBucketAllocator::BucketDataPath(int64_t bucket_id) const {
    return fsdir_ + "/" + kBucketFilePrefix + FormatBucketId(bucket_id) +
           kBucketDataSuffix;
}

std::string ImmutableBucketAllocator::BucketMetaPath(int64_t bucket_id) const {
    return fsdir_ + "/" + kBucketFilePrefix + FormatBucketId(bucket_id) +
           kBucketMetaSuffix;
}

std::string ImmutableBucketAllocator::ResolveFilePath(int shard_idx) const {
    if (shard_idx < 0 || fsdir_.empty()) {
        return {};
    }
    return BucketDataPath(static_cast<int64_t>(shard_idx));
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::Init(
    const DistributedStorageConfig& config) {
    return InitImpl(config, false);
}

tl::expected<void, ErrorCode>
ImmutableBucketAllocator::InitWithDeferredRecovery(
    const DistributedStorageConfig& config) {
    return InitImpl(config, true);
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::InitImpl(
    const DistributedStorageConfig& config, bool defer_recovery) {
    if (initialized_.load(std::memory_order_acquire)) return {};

    if (!config.ValidateForAllocator()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!config.ValidateForBucketAllocator() ||
        config.bucket_capacity >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    fsdir_ = config.fsdir;
    fs_adapter_type_ = config.fs_adapter_type;
    bucket_capacity_ = config.bucket_capacity;
    alignment_ = config.alignment;
    max_bucket_count_ = config.max_bucket_count;
    ready_bucket_target_ = static_cast<size_t>(config.ready_bucket_target);
    bucket_create_concurrency_ =
        static_cast<size_t>(config.bucket_create_concurrency);
    bucket_delete_concurrency_ =
        static_cast<size_t>(config.bucket_delete_concurrency);
    bucket_allocation_timeout_ms_.store(config.bucket_allocation_timeout_ms,
                                       std::memory_order_release);
    eviction_enabled_ = config.eviction_enabled;
    eviction_high_watermark_ = config.eviction_high_watermark;
    eviction_low_watermark_ = config.eviction_low_watermark;
    low_utilization_threshold_ = (config.low_utilization_threshold > 0.0 &&
                                  config.low_utilization_threshold < 1.0)
                                     ? config.low_utilization_threshold
                                     : 0.0;
    eviction_check_interval_seconds_.store(
        config.eviction_check_interval.count(), std::memory_order_release);
    provider_seal_notification_enabled_ =
        config.fs_adapter_type == "posix" &&
        mooncake::ext::DfeProvider::Instance().available() &&
        ([] {
            const char* raw =
                std::getenv("MOONCAKE_DFS_POSIX_WRITE_CONTEXT_ENABLED");
            if (raw == nullptr || *raw == '\0') return true;
            const auto parsed = TryParseBool(raw);
            return parsed.value_or(true);
        })();
    bucket_recovery_enabled_ = config.bucket_recovery_enabled;
    bucket_recovery_read_threads_ = config.bucket_recovery_read_threads;

    std::error_code ec;
    if (!std::filesystem::is_directory(fsdir_, ec) || ec) {
        LOG(ERROR) << "DFS bucket directory must already exist: " << fsdir_;
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }

    if (config.fs_adapter_type == "posix") {
        fs_adapter_ = std::make_unique<PosixFsAdapter>();
    } else if (config.fs_adapter_type == "hf3fs") {
#ifdef USE_3FS
        fs_adapter_ = std::make_unique<Hf3fsAdapter>();
#else
        LOG(ERROR) << "The hf3fs DFS adapter requires Mooncake to be built "
                      "with the USE_3FS compile-time option (-DUSE_3FS=ON)";
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
    }
    if (!fs_adapter_) {
        LOG(ERROR) << "Unsupported DFS fs adapter type "
                   << config.fs_adapter_type;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto adapter_init = fs_adapter_->Init(fsdir_);
    if (!adapter_init) {
        LOG(ERROR) << "Failed to initialize DFS fs adapter "
                   << config.fs_adapter_type << " for fsdir=" << fsdir_
                   << ", error=" << adapter_init.error();
        fs_adapter_.reset();
        return tl::make_unexpected(adapter_init.error());
    }

    const std::string root_marker_path = fsdir_ + "/" + kDfsRootMarkerFileName;
    auto marker_result = EnsureDfsRootMarker(*fs_adapter_, root_marker_path);
    if (!marker_result) {
        LOG(ERROR) << "Failed to ensure DFS root marker " << root_marker_path
                   << ": " << marker_result.error();
        fs_adapter_->Shutdown();
        fs_adapter_.reset();
        return marker_result;
    }

    auto files = ScanRecoveryFiles();
    if (!files) {
        fs_adapter_->Shutdown();
        fs_adapter_.reset();
        return tl::make_unexpected(files.error());
    }
    if (defer_recovery && bucket_recovery_enabled_ &&
        !files->meta_ids.empty()) {
        recovery_files_ = std::move(*files);
        return {};
    }

    // The empty fast path still reserves orphan IDs and arranges for their
    // cleanup. It never launches recovery workers.
    const bool recover_metadata = bucket_recovery_enabled_ &&
                                  (!defer_recovery || !files->meta_ids.empty());
    const std::atomic<bool> cancelled{false};
    std::chrono::steady_clock::duration winner_table_release_time{};
    tl::expected<void, ErrorCode> recovered;
    try {
        recovered = RecoverFromDisk(std::move(*files), recover_metadata,
                                    cancelled, winner_table_release_time);
        if (recovered) {
            recovered =
                FinishInitialization(cancelled, winner_table_release_time);
        }
    } catch (...) {
        DiscardUnpublishedRecovery();
        throw;
    }
    if (!recovered) DiscardUnpublishedRecovery();
    return recovered;
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::PrepareRecovery(
    const std::atomic<bool>& cancelled) {
    if (!recovery_files_) return {};
    auto files = std::exchange(recovery_files_, std::nullopt);
    std::chrono::steady_clock::duration winner_table_release_time{};
    tl::expected<void, ErrorCode> recovered;
    try {
        recovered = RecoverFromDisk(std::move(*files), true, cancelled,
                                    winner_table_release_time);
        if (recovered) {
            recovered =
                FinishInitialization(cancelled, winner_table_release_time);
        }
    } catch (...) {
        DiscardUnpublishedRecovery();
        throw;
    }
    if (!recovered) DiscardUnpublishedRecovery();
    return recovered;
}

void ImmutableBucketAllocator::DiscardUnpublishedRecovery() {
    StopBucketWorkers();
    if (fs_adapter_) {
        fs_adapter_->Shutdown();
        fs_adapter_.reset();
    }
    std::lock_guard<std::mutex> lock(mutex_);
    InvalidateRecoveredReplicaStatesLocked();
    decltype(recovered_replicas_){}.swap(recovered_replicas_);
    recovered_replicas_state_version_.reset();
    recovery_merged_at_.reset();
    recovery_isolated_bucket_ids_.clear();
    pending_retired_bucket_ids_.clear();
    {
        std::lock_guard cleanup_lock(recovery_cleanup_mutex_);
        recovery_cleanup_ids_.clear();
        recovery_cleanup_retry_at_ = {};
    }
    decltype(key_index_){}.swap(key_index_);
    decltype(lru_index_){}.swap(lru_index_);
    lru_list_.clear();
    decltype(low_utilization_index_){}.swap(low_utilization_index_);
    low_utilization_buckets_.clear();
    decltype(buckets_){}.swap(buckets_);
    ready_bucket_ids_.clear();
    active_bucket_id_ = -1;
    total_used_bytes_ = 0;
    pending_recovery_discards_.store(0, std::memory_order_release);
    UpdateBucketPoolMetricsLocked();
    std::atomic_store_explicit(&bucket_id_snapshot_,
                               std::shared_ptr<const BucketIdSnapshot>{},
                               std::memory_order_release);
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::FinishInitialization(
    const std::atomic<bool>& cancelled,
    std::chrono::steady_clock::duration winner_table_release_time) {
    using Clock = std::chrono::steady_clock;
    if (cancelled.load(std::memory_order_acquire)) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    const size_t recovered_bucket_count = buckets_.size();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_bucket_workers_ = false;
    }
    size_t initial_ready_target = 0;
    ErrorCode initial_creation_error = ErrorCode::OK;
    const auto ready_started = Clock::now();
    if (ready_bucket_target_ > 0) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            bucket_creation_retry_after_ =
                std::chrono::steady_clock::time_point::min();
            initial_ready_target = EffectiveReadyTargetLocked();
            initialization_creations_remaining_ = initial_ready_target;
            UpdateBucketPoolMetricsLocked();
        }

        try {
            bucket_create_workers_.reserve(bucket_create_concurrency_);
            for (size_t i = 0; i < bucket_create_concurrency_; ++i) {
                bucket_create_workers_.emplace_back(
                    &ImmutableBucketAllocator::BucketCreateWorker, this);
            }
            // Publish only after every worker started, so a runtime tuning
            // update can never re-enable the background path on a half-built
            // pool.
            bucket_create_worker_count_.store(bucket_create_workers_.size(),
                                              std::memory_order_release);
        } catch (const std::system_error& e) {
            LOG(ERROR) << "Failed to start DFS bucket creation workers: "
                       << e.what();
            StopBucketWorkers();
            std::vector<int64_t> ready_bucket_ids;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                ready_bucket_ids = DetachReadyBucketsLocked();
                UpdateBucketPoolMetricsLocked();
            }
            for (const int64_t bucket_id : ready_bucket_ids) {
                DeleteBucketFiles(bucket_id);
            }
            fs_adapter_->Shutdown();
            fs_adapter_.reset();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        if (initial_ready_target > 0) {
            std::unique_lock<std::mutex> lock(mutex_);
            bucket_pool_cv_.notify_all();
            while (!stop_bucket_workers_ &&
                   ready_bucket_ids_.size() < initial_ready_target &&
                   (initialization_creations_remaining_ > 0 ||
                    bucket_creations_in_flight_ > 0) &&
                   !cancelled.load(std::memory_order_acquire)) {
                bucket_pool_cv_.wait_for(lock, std::chrono::milliseconds(100));
            }
            initialization_creations_remaining_ = 0;
            if (ready_bucket_ids_.size() < initial_ready_target) {
                initial_creation_error = last_bucket_creation_error_;
                if (!ready_bucket_ids_.empty()) {
                    LOG(WARNING)
                        << "DFS ready bucket pool initialized below target, "
                        << "ready_count=" << ready_bucket_ids_.size()
                        << ", target=" << initial_ready_target
                        << ", last_error=" << initial_creation_error;
                }
            }
            bucket_pool_cv_.notify_all();
        }

        if (initial_ready_target > 0) {
            std::lock_guard<std::mutex> lock(mutex_);
            if (ready_bucket_ids_.empty()) {
                if (initial_creation_error == ErrorCode::OK) {
                    initial_creation_error = ErrorCode::FILE_WRITE_FAIL;
                }
            } else {
                initial_creation_error = ErrorCode::OK;
            }
        }
    } else {
        std::lock_guard<std::mutex> lock(mutex_);
        UpdateBucketPoolMetricsLocked();
    }

    const auto ready_time = Clock::now() - ready_started;
    if (cancelled.load(std::memory_order_acquire)) {
        StopBucketWorkers();
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (initial_creation_error != ErrorCode::OK) {
        LOG(ERROR) << "Failed to initialize DFS ready bucket pool, target="
                   << initial_ready_target
                   << ", error=" << initial_creation_error;
        StopBucketWorkers();
        std::vector<int64_t> ready_bucket_ids;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ready_bucket_ids = DetachReadyBucketsLocked();
            UpdateBucketPoolMetricsLocked();
        }
        for (const int64_t bucket_id : ready_bucket_ids) {
            DeleteBucketFiles(bucket_id);
        }
        fs_adapter_->Shutdown();
        fs_adapter_.reset();
        return tl::make_unexpected(initial_creation_error);
    }

    if (bucket_delete_concurrency_ > 0) {
        try {
            bucket_delete_workers_.reserve(bucket_delete_concurrency_);
            for (size_t i = 0; i < bucket_delete_concurrency_; ++i) {
                bucket_delete_workers_.emplace_back(
                    &ImmutableBucketAllocator::BucketDeleteWorker, this);
            }
        } catch (const std::system_error& e) {
            LOG(ERROR) << "Failed to start DFS bucket deletion workers: "
                       << e.what();
            StopBucketWorkers();
            std::vector<int64_t> ready_bucket_ids;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                ready_bucket_ids = DetachReadyBucketsLocked();
                UpdateBucketPoolMetricsLocked();
            }
            for (const int64_t bucket_id : ready_bucket_ids) {
                DeleteBucketFiles(bucket_id);
            }
            fs_adapter_->Shutdown();
            fs_adapter_.reset();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    // Recovery may have rewritten in-memory state (legacy format upgrade,
    // PENDING entries demoted to tombstones). Persist that immediately so the
    // next start reads exactly what this process believes.
    const auto flush_started = Clock::now();
    const size_t rewritten = FlushDirtyMetadata();
    const auto flush_time = Clock::now() - flush_started;
    if (cancelled.load(std::memory_order_acquire)) {
        StopBucketWorkers();
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    size_t ready_bucket_count = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        // Heartbeats also carry runtime configuration before any bucket exists.
        if (!GetBucketIdSnapshot()) PublishBucketIdSnapshotLocked();
        ready_bucket_count = ready_bucket_ids_.size();
    }
    const auto duration_ms = [](Clock::duration duration) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(duration)
            .count();
    };
    LOG(INFO) << "DFS bucket allocator initialized, fsdir=" << fsdir_
              << ", bucket_capacity=" << bucket_capacity_
              << ", alignment=" << alignment_
              << ", max_bucket_count=" << max_bucket_count_
              << ", ready_bucket_target=" << ready_bucket_target_
              << ", bucket_create_concurrency=" << bucket_create_concurrency_
              << ", bucket_delete_concurrency=" << bucket_delete_concurrency_
              << ", recovered_buckets=" << recovered_bucket_count
              << ", ready_buckets=" << ready_bucket_count
              << ", recovered_replicas=" << recovered_replicas_.size()
              << ", rewritten_buckets=" << rewritten
              << ", winner_table_release_ms="
              << duration_ms(winner_table_release_time)
              << ", ready_buckets_init_ms=" << duration_ms(ready_time)
              << ", metadata_flush_ms=" << duration_ms(flush_time);
    initialized_.store(true, std::memory_order_release);
    return {};
}

std::unique_ptr<ImmutableBucketAllocator>
ImmutableBucketAllocator::RetireAndCreateReplacementAllocator() {
    initialized_.store(false, std::memory_order_release);
    StopBucketWorkers();

    auto replacement = std::make_unique<ImmutableBucketAllocator>();

    // No bucket from the old directory is valid in the replacement root. Do
    // not run normal eviction cleanup here: an fd may still name an unlinked
    // file from the deleted directory, while paths in the recreated root may
    // already belong to the replacement generation.
    {
        std::unique_lock<std::shared_mutex> metadata_lock(
            metadata_io_root_mutex_);
        std::lock_guard<std::mutex> lock(mutex_);
        InvalidateRecoveredReplicaStatesLocked();
        replacement->next_bucket_id_ = next_bucket_id_;
        replacement->next_generation_ = next_generation_;
        for (const auto& [id, state] : buckets_) {
            if (state->evicting) {
                MasterMetricManager::instance().add_dfs_bucket_pending_deletion(
                    -1, -static_cast<int64_t>(state->append_offset));
            }
        }
        ready_bucket_ids_.clear();
        delete_queue_.clear();
        decltype(key_index_){}.swap(key_index_);
        decltype(buckets_){}.swap(buckets_);
        lru_list_.clear();
        decltype(lru_index_){}.swap(lru_index_);
        low_utilization_buckets_.clear();
        decltype(low_utilization_index_){}.swap(low_utilization_index_);
        decltype(recovered_replicas_){}.swap(recovered_replicas_);
        recovered_replicas_state_version_.reset();
        recovery_isolated_bucket_ids_.clear();
        pending_retired_bucket_ids_.clear();
        {
            std::lock_guard cleanup_lock(recovery_cleanup_mutex_);
            recovery_cleanup_ids_.clear();
        }
        active_bucket_id_ = -1;
        total_used_bytes_ = 0;
        pending_recovery_discards_.store(0, std::memory_order_release);
        evicting_bucket_count_ = 0;
        failed_delete_bucket_count_ = 0;
        async_deletes_in_flight_ = 0;
        async_delete_bytes_ = 0;
        async_delete_completion_seq_ = 0;
        // Keep bucket ids and entry generations monotonic across recovery.
        // An RPC that completed against the old allocator immediately before
        // the master's exclusive recovery barrier may be stamped with the new
        // epoch by its wrapper. Never let that stale path alias a new bucket.
        eviction_active_ = false;
        PublishBucketIdSnapshotLocked();
        UpdateBucketPoolMetricsLocked();
        // StopBucketWorkers() deliberately leaves the stop flag set. Calls
        // that passed the initialized_ check before retirement may still be
        // waiting for mutex_ or own an in-flight creation reservation. Wake
        // them without resetting their state: each call must release its own
        // counters and observe DFS_SERVICE_UNAVAILABLE.
        bucket_pool_cv_.notify_all();
    }

    // Keep the adapter alive with the retired allocator. A maintenance path
    // may already be inside an adapter call using a borrowed pointer, and a
    // synchronous creation may still own a reservation while outside mutex_.
    // It may finish and discard that file, but the latched stop state prevents
    // any new reservation. Shutting the adapter down here would race both.
    return replacement;
}

PersistedBucketMetadata ImmutableBucketAllocator::SnapshotLocked(
    BucketState& bucket) {
    PersistedBucketMetadata snapshot;
    snapshot.version = kBucketMetadataVersion;
    snapshot.bucket_id = bucket.bucket_id;
    snapshot.capacity = bucket.capacity;
    snapshot.alignment = alignment_;
    snapshot.append_offset = bucket.append_offset;
    snapshot.entries.reserve(bucket.entries.size());
    for (const auto& [key, entry] : bucket.entries) {
        PersistedBucketEntry persisted;
        persisted.key = key;
        persisted.entry_offset = entry.entry_offset;
        persisted.key_size = entry.key_size;
        persisted.value_size = entry.value_size;
        persisted.reserved_size = entry.reserved_size;
        persisted.generation = entry.generation;
        persisted.state = static_cast<int32_t>(entry.state);
        snapshot.entries.push_back(std::move(persisted));
    }
    // Deterministic order keeps the serialized bytes (and hence the checksum)
    // stable for identical logical state, which makes tests reproducible.
    std::sort(
        snapshot.entries.begin(), snapshot.entries.end(),
        [](const PersistedBucketEntry& lhs, const PersistedBucketEntry& rhs) {
            if (lhs.entry_offset != rhs.entry_offset) {
                return lhs.entry_offset < rhs.entry_offset;
            }
            return lhs.key < rhs.key;
        });
    snapshot.checksum = ComputeMetadataChecksum(snapshot);
    return snapshot;
}

void ImmutableBucketAllocator::MarkMetaDirtyLocked(BucketState& bucket) const {
    // An active bucket has no `.meta` file yet and is not supposed to get one,
    // so there is nothing to keep in sync until it is sealed. Sealing sets the
    // flag itself, which is what makes the first write happen.
    if (bucket_recovery_enabled_ && bucket.sealed) bucket.meta_dirty = true;
}

void ImmutableBucketAllocator::SealActiveBucketLocked() {
    if (active_bucket_id_ < 0) return;
    auto it = buckets_.find(active_bucket_id_);
    active_bucket_id_ = -1;
    if (it == buckets_.end()) return;
    BucketState& bucket = *it->second;
    if (bucket.sealed) return;
    bucket.sealed = true;
    // The bucket accepts no further allocations, so this is the moment its
    // metadata becomes worth persisting and its master-owned mtime must be
    // refreshed. Both I/O operations happen later, outside mutex_.
    if (bucket_recovery_enabled_) bucket.meta_dirty = true;
    if (MtimeRefreshOnSeal()) bucket.mtime_dirty = true;
    TrackLowUtilizationLocked(bucket);
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::PersistMetadata(
    const PersistedBucketMetadata& snapshot) {
    if (!fs_adapter_) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }

    std::string payload;
    try {
        struct_pb::to_pb(snapshot, payload);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to serialize bucket metadata, bucket_id="
                   << snapshot.bucket_id << ", error=" << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    const std::string meta_path = BucketMetaPath(snapshot.bucket_id);
    bool meta_existed = false;
    auto meta_exists_result = fs_adapter_->FileExists(meta_path);
    if (meta_exists_result) meta_existed = *meta_exists_result;

    // Overwrite the bucket's single `.meta` file in place: one file per bucket
    // is the point, so no temporary file and no rename are involved. A torn
    // rewrite loses this bucket's metadata entirely, and recovery then removes
    // its data file - the accepted failure mode.
    auto write_result = fs_adapter_->WriteFile(
        meta_path, std::span<const char>(payload.data(), payload.size()));
    if (!write_result) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to write bucket metadata " << meta_path
                       << ", error=" << write_result.error()
                       << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(write_result.error());
    }
    if (*write_result != payload.size()) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Short write of bucket metadata " << meta_path
                       << ", expected=" << payload.size()
                       << ", actual=" << *write_result
                       << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    auto sync_file = fs_adapter_->SyncFile(meta_path);
    if (!sync_file) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to fsync bucket metadata " << meta_path
                       << ", error=" << sync_file.error()
                       << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(sync_file.error());
    }

    // Creating a directory entry needs one directory sync. Rewriting an
    // existing file changes no namespace metadata and deliberately avoids that
    // DFS lock.
    if (!meta_existed) {
        auto sync_dir = fs_adapter_->SyncDirectory(fsdir_);
        if (!sync_dir) {
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(ERROR) << "Failed to fsync DFS bucket directory " << fsdir_
                           << ", error=" << sync_dir.error()
                           << ", suppressed=" << *suppressed;
            }
            return tl::make_unexpected(sync_dir.error());
        }
    }
    return {};
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::DeleteBucketFiles(
    int64_t bucket_id) {
    if (!fs_adapter_)
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    auto meta_result = fs_adapter_->DeleteFile(BucketMetaPath(bucket_id));
    if (!meta_result && meta_result.error() != ErrorCode::FILE_NOT_FOUND) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to delete bucket metadata file for bucket_id="
                       << bucket_id << ", error=" << meta_result.error()
                       << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(meta_result.error());
    }
    auto data_result = fs_adapter_->DeleteFile(BucketDataPath(bucket_id));
    if (!data_result && data_result.error() != ErrorCode::FILE_NOT_FOUND) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to delete bucket data file for bucket_id="
                       << bucket_id << ", error=" << data_result.error()
                       << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(data_result.error());
    }
    return {};
}

// === bucket lifecycle ===

size_t ImmutableBucketAllocator::EffectiveReadyTargetLocked() const {
    const size_t ready_count = ready_bucket_ids_.size();
    const size_t non_ready_count =
        buckets_.size() - ready_count + pending_retired_bucket_ids_.size();
    if (max_bucket_count_ > 0 &&
        non_ready_count >= static_cast<size_t>(max_bucket_count_)) {
        return 0;
    }
    const size_t available =
        max_bucket_count_ > 0
            ? static_cast<size_t>(max_bucket_count_) - non_ready_count
            : ready_bucket_target_;
    return std::min(ready_bucket_target_, available);
}

bool ImmutableBucketAllocator::CanReserveBucketCreationLocked() const {
    if (stop_bucket_workers_ || next_bucket_id_ > kMaxBucketId) return false;
    return max_bucket_count_ <= 0 ||
           buckets_.size() + pending_retired_bucket_ids_.size() +
                   bucket_creations_in_flight_ <
               static_cast<size_t>(max_bucket_count_);
}

std::optional<ImmutableBucketAllocator::BucketCreationReservation>
ImmutableBucketAllocator::ReserveBucketCreationLocked() {
    if (!CanReserveBucketCreationLocked()) return std::nullopt;
    BucketCreationReservation reservation;
    reservation.bucket_id = next_bucket_id_++;
    ++bucket_creations_in_flight_;
    try {
        UpdateBucketPoolMetricsLocked();
    } catch (...) {
        --bucket_creations_in_flight_;
        throw;
    }
    return reservation;
}

void ImmutableBucketAllocator::FinishBucketCreationLocked(bool synchronous) {
    CHECK_GT(bucket_creations_in_flight_, 0);
    --bucket_creations_in_flight_;
    if (synchronous) synchronous_creation_in_flight_ = false;
    bucket_pool_cv_.notify_all();
}

void ImmutableBucketAllocator::RollbackBucketPublicationLocked(
    int64_t bucket_id, const BucketPtr& bucket) {
    auto ready_it =
        std::find(ready_bucket_ids_.begin(), ready_bucket_ids_.end(), bucket_id);
    if (ready_it != ready_bucket_ids_.end()) ready_bucket_ids_.erase(ready_it);
    RemoveFromLruLocked(bucket_id);
    RemoveFromLowUtilizationLocked(bucket_id);
    if (active_bucket_id_ == bucket_id) active_bucket_id_ = -1;
    auto it = buckets_.find(bucket_id);
    if (it != buckets_.end() && it->second == bucket) {
        total_used_bytes_ -= it->second->append_offset;
        buckets_.erase(it);
        PublishBucketIdSnapshotLocked();
    }
}

bool ImmutableBucketAllocator::ActiveBucketHasSpaceLocked(
    uint64_t required, BucketPtr* bucket,
    uint64_t allocation_alignment) const {
    if (active_bucket_id_ < 0) return false;
    auto it = buckets_.find(active_bucket_id_);
    if (it == buckets_.end() || it->second->ready || it->second->sealed ||
        it->second->frozen) {
        return false;
    }
    const uint64_t alignment = allocation_alignment == 0
                                   ? alignment_
                                   : allocation_alignment;
    auto entry_start = CheckedAlignUp(it->second->append_offset, alignment);
    if (!entry_start || *entry_start > it->second->capacity ||
        required > it->second->capacity - *entry_start) {
        return false;
    }
    if (bucket != nullptr) *bucket = it->second;
    return true;
}

void ImmutableBucketAllocator::RequestRefillLocked() {
    // Waiting allocations must not bypass an existing failure backoff.
    bucket_pool_cv_.notify_all();
}

void ImmutableBucketAllocator::RecordBucketCreationFailureLocked(ErrorCode error) {
    ++bucket_creation_failure_sequence_;
    last_bucket_creation_error_ = error;
    bucket_creation_retry_after_ =
        std::chrono::steady_clock::now() + bucket_creation_retry_delay_;
    bucket_creation_retry_delay_ =
        std::min(bucket_creation_retry_delay_ * 2, std::chrono::seconds(30));
}

ImmutableBucketAllocator::BucketPtr
ImmutableBucketAllocator::PromoteReadyBucketLocked() {
    while (!ready_bucket_ids_.empty()) {
        const int64_t bucket_id = ready_bucket_ids_.front();
        ready_bucket_ids_.pop_front();
        auto it = buckets_.find(bucket_id);
        if (it == buckets_.end() || !it->second->ready) continue;

        SealActiveBucketLocked();
        it->second->ready = false;
        active_bucket_id_ = bucket_id;
        TouchLruLocked(bucket_id, CurrentTimeNs());
        UpdateBucketPoolMetricsLocked();
        RequestRefillLocked();
        return it->second;
    }
    UpdateBucketPoolMetricsLocked();
    return nullptr;
}

std::vector<int64_t> ImmutableBucketAllocator::DetachReadyBucketsLocked() {
    std::vector<int64_t> bucket_ids;
    bucket_ids.reserve(ready_bucket_ids_.size());
    for (const int64_t bucket_id : ready_bucket_ids_) {
        auto it = buckets_.find(bucket_id);
        if (it == buckets_.end() || !it->second->ready) continue;
        bucket_ids.push_back(bucket_id);
        total_used_bytes_ -= it->second->append_offset;
        buckets_.erase(it);
    }
    ready_bucket_ids_.clear();
    return bucket_ids;
}

void ImmutableBucketAllocator::UpdateBucketPoolMetricsLocked() const {
    MasterMetricManager::instance().set_dfs_bucket_pool_state(
        ready_bucket_ids_.size(), bucket_creations_in_flight_,
        static_cast<uint64_t>(ready_bucket_ids_.size()) * bucket_capacity_);
    MasterMetricManager::instance().set_dfs_bucket_recovery_cleanup_pending(
        pending_retired_bucket_ids_.size());
}

std::mutex& ImmutableBucketAllocator::MetadataIoStripe(int64_t bucket_id) {
    const size_t idx =
        bucket_id < 0
            ? 0
            : static_cast<size_t>(bucket_id) % kMetadataIoStripeCount;
    return metadata_io_stripes_[idx];
}

void ImmutableBucketAllocator::StopBucketWorkers() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_bucket_workers_ = true;
        // Clear the published worker count together with the stop flag so a
        // concurrent tuning update cannot re-enable the ready pool while the
        // workers are shutting down.
        bucket_create_worker_count_.store(0, std::memory_order_release);
        initialization_creations_remaining_ = 0;
        while (!delete_queue_.empty()) {
            auto& pending = delete_queue_.front();
            auto it = buckets_.find(pending.bucket_id_);
            if (it != buckets_.end() &&
                it->second.get() == pending.identity_.get() &&
                it->second->delete_in_flight) {
                it->second->delete_in_flight = false;
                if (async_deletes_in_flight_ > 0) --async_deletes_in_flight_;
                async_delete_bytes_ =
                    async_delete_bytes_ >= it->second->append_offset
                        ? async_delete_bytes_ - it->second->append_offset
                        : 0;
            }
            delete_queue_.pop_front();
        }
        bucket_pool_cv_.notify_all();
        delete_cv_.notify_all();
    }
    for (auto& worker : bucket_create_workers_) {
        if (worker.joinable()) worker.join();
    }
    bucket_create_workers_.clear();
    for (auto& worker : bucket_delete_workers_) {
        if (worker.joinable()) worker.join();
    }
    bucket_delete_workers_.clear();
    // The legacy sweep deletes files through the fs adapter, so it must finish
    // before the adapter is shut down.
    if (legacy_cleanup_worker_.joinable()) {
        legacy_cleanup_worker_.join();
    }
}

void ImmutableBucketAllocator::BucketDeleteWorker() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        delete_cv_.wait(lock, [this] {
            return stop_bucket_workers_ || !delete_queue_.empty();
        });
        if (stop_bucket_workers_ && delete_queue_.empty()) break;

        EvictedBucket bucket = std::move(delete_queue_.front());
        delete_queue_.pop_front();
        const int64_t bucket_id = bucket.bucket_id_;
        auto identity = bucket.identity_;
        lock.unlock();

        auto result = DeleteEvictedBucket(std::move(bucket));

        lock.lock();
        if (!result) {
            auto it = buckets_.find(bucket_id);
            if (it != buckets_.end() && it->second.get() == identity.get() &&
                it->second->delete_in_flight) {
                it->second->delete_in_flight = false;
                if (async_deletes_in_flight_ > 0) --async_deletes_in_flight_;
                async_delete_bytes_ =
                    async_delete_bytes_ >= it->second->append_offset
                        ? async_delete_bytes_ - it->second->append_offset
                        : 0;
            }
        }
        delete_cv_.notify_all();
    }
}

void ImmutableBucketAllocator::WaitForPendingAsyncDeletes() {
    std::unique_lock<std::mutex> lock(mutex_);
    delete_cv_.wait(lock, [this] {
        return stop_bucket_workers_ ||
               (delete_queue_.empty() && async_deletes_in_flight_ == 0);
    });
}

void ImmutableBucketAllocator::LegacyCleanupWorker(
    std::vector<int64_t> bucket_ids) {
    // Deleting these files needs no allocator lock: every id is below
    // next_bucket_id_, so no bucket this process creates or evicts reuses a
    // name in this list, and DeleteBucketFiles() touches only the fs adapter.
    // DeleteBucketFiles() tolerates an already-absent `.meta` or `.data`, so an
    // id that was recorded from only one of the two files - or whose file was
    // removed before the sweep reached it - is not a failure.
    for (const int64_t bucket_id : bucket_ids) {
        if (!ReclaimRecoveryBucket(bucket_id)) QueueRecoveryCleanup(bucket_id);
    }
    LOG(INFO) << "DFS legacy bucket cleanup finished, buckets="
              << bucket_ids.size();
}

void ImmutableBucketAllocator::BucketCreateWorker() {
    std::unique_lock<std::mutex> lock(mutex_);
    const auto needs_creation = [this] {
        return CanReserveBucketCreationLocked() &&
               ready_bucket_ids_.size() + bucket_creations_in_flight_ <
                   EffectiveReadyTargetLocked();
    };

    while (!stop_bucket_workers_) {
        while (!stop_bucket_workers_ && !needs_creation()) {
            bucket_pool_cv_.wait(lock);
        }
        if (stop_bucket_workers_) break;

        const auto now = std::chrono::steady_clock::now();
        if (initialization_creations_remaining_ == 0 &&
            now < bucket_creation_retry_after_) {
            const auto retry_after = bucket_creation_retry_after_;
            bucket_pool_cv_.wait_until(
                lock, retry_after, [this, retry_after, &needs_creation] {
                    return stop_bucket_workers_ ||
                           initialization_creations_remaining_ > 0 ||
                           bucket_creation_retry_after_ < retry_after ||
                           !needs_creation();
                });
            continue;
        }

        std::optional<BucketCreationReservation> reservation;
        int64_t reserved_bucket_id = -1;
        BucketPtr bucket;
        const bool initialization_attempt =
            initialization_creations_remaining_ > 0;
        bool initialization_consumed = false;
        try {
            reservation = ReserveBucketCreationLocked();
            if (!reservation) continue;
            reserved_bucket_id = reservation->bucket_id;
            if (initialization_attempt) {
                --initialization_creations_remaining_;
                initialization_consumed = true;
            }

            // After a failure, allow only one worker to retry per deadline.
            if (!initialization_attempt &&
                last_bucket_creation_error_ != ErrorCode::OK) {
                bucket_creation_retry_after_ = std::chrono::steady_clock::now() +
                                               bucket_creation_retry_delay_;
            }

            lock.unlock();
            const auto create_started = std::chrono::steady_clock::now();
            if (before_bucket_preallocate_hook_for_testing_) {
                before_bucket_preallocate_hook_for_testing_();
            }
            auto preallocated = fs_adapter_->PreallocateFile(
                BucketDataPath(reserved_bucket_id), bucket_capacity_);
            const auto create_latency_us =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - create_started)
                    .count();
            MasterMetricManager::instance()
                .observe_dfs_bucket_create_latency_us(create_latency_us);
            lock.lock();

            const bool within_capacity =
                max_bucket_count_ <= 0 ||
                buckets_.size() + pending_retired_bucket_ids_.size() +
                        bucket_creations_in_flight_ <=
                    static_cast<size_t>(max_bucket_count_);
            const bool within_target =
                ready_bucket_ids_.size() + bucket_creations_in_flight_ <=
                EffectiveReadyTargetLocked();
            const bool publish = preallocated && within_capacity &&
                                 within_target && !stop_bucket_workers_;
            bool delete_file = false;
            const char* result = "failure";
            if (publish) {
                bucket = std::make_shared<BucketState>();
                bucket->bucket_id = reserved_bucket_id;
                bucket->capacity = bucket_capacity_;
                bucket->last_access_ns = CurrentTimeNs();
                bucket->ready = true;
                const bool inserted =
                    buckets_.emplace(bucket->bucket_id, bucket).second;
                if (!inserted) throw std::runtime_error("duplicate bucket id");
                ready_bucket_ids_.push_back(bucket->bucket_id);
                PublishBucketIdSnapshotLocked();
                bucket_creation_retry_after_ =
                    std::chrono::steady_clock::time_point::min();
                bucket_creation_retry_delay_ = kBucketCreationRetryDelay;
                last_bucket_creation_error_ = ErrorCode::OK;
                result = "success";
            } else if (preallocated) {
                delete_file = true;
                result = "discarded";
            } else {
                delete_file = preallocated.error() != ErrorCode::FILE_OPEN_FAIL;
                RecordBucketCreationFailureLocked(preallocated.error());
            }

            FinishBucketCreationLocked(/*synchronous=*/false);
            reservation.reset();
            const size_t ready_count = ready_bucket_ids_.size();
            const size_t in_flight = bucket_creations_in_flight_;
            const int64_t max_bucket_count = max_bucket_count_;
            UpdateBucketPoolMetricsLocked();
            lock.unlock();

            MasterMetricManager::instance().inc_dfs_bucket_create_total(result);
            if (!preallocated) {
                static DfsLogLimiter precreate_log_limiter;
                if (auto suppressed = precreate_log_limiter.ShouldLog()) {
                    LOG(WARNING)
                        << "Failed to precreate DFS bucket, bucket_id="
                        << reserved_bucket_id
                        << ", error=" << preallocated.error()
                        << ", ready_count=" << ready_count
                        << ", in_flight=" << in_flight
                        << ", max_bucket_count=" << max_bucket_count
                        << ", suppressed=" << *suppressed;
                }
            } else if (!publish) {
                VLOG(1)
                    << "Discarded precreated DFS bucket after state change, "
                    << "bucket_id=" << reserved_bucket_id;
            }
            if (delete_file) DeleteBucketFiles(reserved_bucket_id);

            lock.lock();
        } catch (...) {
            if (!lock.owns_lock()) lock.lock();
            if (initialization_attempt && !initialization_consumed) {
                --initialization_creations_remaining_;
            }
            if (reservation) {
                RollbackBucketPublicationLocked(reserved_bucket_id, bucket);
                FinishBucketCreationLocked(/*synchronous=*/false);
            }
            RecordBucketCreationFailureLocked(ErrorCode::INTERNAL_ERROR);
            bucket_pool_cv_.notify_all();
            lock.unlock();
            if (reservation) DeleteBucketFiles(reserved_bucket_id);
            LOG(ERROR) << "Unexpected exception while creating DFS bucket; "
                          "the ready bucket pool will retry";
            lock.lock();
        }
    }
}

tl::expected<ImmutableBucketAllocator::BucketPtr, ErrorCode>
ImmutableBucketAllocator::CreateBucketUnlocked(
    std::unique_lock<std::mutex>& lock) {
    std::optional<BucketCreationReservation> reservation;
    try {
        reservation = ReserveBucketCreationLocked();
    } catch (...) {
        LOG(ERROR) << "Unexpected exception while reserving a DFS bucket";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (!reservation) {
        if (next_bucket_id_ > kMaxBucketId) {
            LOG(ERROR) << "DFS bucket id space exhausted, next_bucket_id="
                       << next_bucket_id_;
        }
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    synchronous_creation_in_flight_ = true;

    ErrorCode error = ErrorCode::OK;
    BucketPtr bucket;
    bool preallocated = false;
    bool publish = false;
    try {
        lock.unlock();
        if (before_bucket_preallocate_hook_for_testing_) {
            before_bucket_preallocate_hook_for_testing_();
        }
        const auto create_started = std::chrono::steady_clock::now();
        auto result = fs_adapter_->PreallocateFile(
            BucketDataPath(reservation->bucket_id), bucket_capacity_);
        preallocated = result.has_value();
        if (!result) error = result.error();
        const auto create_latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - create_started)
                .count();
        MasterMetricManager::instance().observe_dfs_bucket_create_latency_us(
            create_latency_us);
        lock.lock();

        const bool within_capacity =
            max_bucket_count_ <= 0 ||
            buckets_.size() + pending_retired_bucket_ids_.size() +
                    bucket_creations_in_flight_ <=
                static_cast<size_t>(max_bucket_count_);
        publish = preallocated && within_capacity && !stop_bucket_workers_;
        if (publish) {
            bucket = std::make_shared<BucketState>();
            bucket->bucket_id = reservation->bucket_id;
            bucket->capacity = bucket_capacity_;
            bucket->last_access_ns = CurrentTimeNs();
            const bool inserted =
                buckets_.emplace(bucket->bucket_id, bucket).second;
            if (!inserted) throw std::runtime_error("duplicate bucket id");
            SealActiveBucketLocked();
            active_bucket_id_ = bucket->bucket_id;
            TouchLruLocked(bucket->bucket_id, bucket->last_access_ns);
            PublishBucketIdSnapshotLocked();
        } else if (stop_bucket_workers_) {
            error = ErrorCode::DFS_SERVICE_UNAVAILABLE;
        } else if (preallocated) {
            error = ErrorCode::NO_AVAILABLE_HANDLE;
        }
    } catch (...) {
        if (!lock.owns_lock()) lock.lock();
        RollbackBucketPublicationLocked(reservation->bucket_id, bucket);
        FinishBucketCreationLocked(/*synchronous=*/true);
        UpdateBucketPoolMetricsLocked();
        lock.unlock();
        DeleteBucketFiles(reservation->bucket_id);
        lock.lock();
        LOG(ERROR) << "Unexpected exception while publishing DFS bucket "
                   << reservation->bucket_id;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    FinishBucketCreationLocked(/*synchronous=*/true);
    UpdateBucketPoolMetricsLocked();

    lock.unlock();
    MasterMetricManager::instance().inc_dfs_bucket_create_total(
        publish ? "success" : (preallocated ? "discarded" : "failure"));
    if (!publish && (preallocated || error != ErrorCode::FILE_OPEN_FAIL)) {
        DeleteBucketFiles(reservation->bucket_id);
    }
    if (publish) FlushDirtyMetadata();
    lock.lock();

    if (!publish) {
        if (!preallocated) {
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(ERROR) << "Failed to create DFS bucket "
                           << reservation->bucket_id << ", error=" << error
                           << ", suppressed=" << *suppressed;
            }
        }
        return tl::make_unexpected(error);
    }
    return bucket;
}

tl::expected<ImmutableBucketAllocator::BucketPtr, ErrorCode>
ImmutableBucketAllocator::EnsureActiveBucket(
    std::unique_lock<std::mutex>& lock, uint64_t required,
    std::chrono::steady_clock::time_point deadline,
    uint64_t allocation_alignment, int64_t batch_timeout_ms) {
    if (required > bucket_capacity_) {
        // Refuse rather than spill across buckets: the caller asked for one
        // contiguous region and no bucket can ever satisfy it.
        LOG(ERROR) << "DFS EnsureActiveBucket rejected: object exceeds "
                   << "bucket capacity, required=" << required
                   << ", bucket_capacity=" << bucket_capacity_;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::optional<std::chrono::steady_clock::time_point> rollover_started;
    bool pool_exhaustion_recorded = false;
    const int64_t timeout_ms = batch_timeout_ms;
    const auto timed_out = [&]() {
        static DfsLogLimiter timeout_log_limiter;
        if (auto suppressed = timeout_log_limiter.ShouldLog()) {
            LOG(WARNING) << "DFS bucket allocation wait timed out, timeout_ms="
                         << timeout_ms << ", ready_count="
                         << ready_bucket_ids_.size()
                         << ", in_flight=" << bucket_creations_in_flight_
                         << ", waiting_allocators=" << waiting_allocators_
                         << ", suppressed=" << *suppressed;
        }
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    };
    const auto observe_rollover = [&rollover_started] {
        if (!rollover_started) return;
        const auto latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - *rollover_started)
                .count();
        MasterMetricManager::instance().observe_dfs_bucket_rollover_latency_us(
            latency_us);
    };

    while (true) {
        BucketPtr active;
        if (ActiveBucketHasSpaceLocked(required, &active, allocation_alignment)) {
            observe_rollover();
            return active;
        }
        if (!rollover_started && active_bucket_id_ >= 0) {
            rollover_started = std::chrono::steady_clock::now();
        }
        if (stop_bucket_workers_) {
            observe_rollover();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }

        if (ready_bucket_target_ == 0) {
            if (synchronous_creation_in_flight_) {
                const bool ready =
                    bucket_pool_cv_.wait_until(lock, deadline, [this] {
                        return stop_bucket_workers_ ||
                               !synchronous_creation_in_flight_;
                    });
                if (!ready) {
                    observe_rollover();
                    return timed_out();
                }
                continue;
            }
            auto created = CreateBucketUnlocked(lock);
            if (!created) {
                observe_rollover();
                return tl::make_unexpected(created.error());
            }
            continue;
        }

        if (!ready_bucket_ids_.empty()) {
            auto promoted = PromoteReadyBucketLocked();
            if (promoted) {
                // Persist the bucket just sealed by the promotion before the
                // allocation returns, preserving the existing crash boundary.
                lock.unlock();
                FlushDirtyMetadata();
                lock.lock();
                continue;
            }
        }

        if (!CanReserveBucketCreationLocked() &&
            bucket_creations_in_flight_ == 0) {
            observe_rollover();
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }

        if (!pool_exhaustion_recorded) {
            pool_exhaustion_recorded = true;
            MasterMetricManager::instance()
                .inc_dfs_bucket_pool_exhausted_total();
            static DfsLogLimiter pool_log_limiter;
            if (auto suppressed = pool_log_limiter.ShouldLog()) {
                LOG(WARNING)
                    << "DFS ready bucket pool exhausted, ready_count="
                    << ready_bucket_ids_.size()
                    << ", in_flight=" << bucket_creations_in_flight_
                    << ", waiting_allocators=" << waiting_allocators_
                    << ", active_bucket_id=" << active_bucket_id_
                    << ", max_bucket_count=" << max_bucket_count_
                    << ", suppressed=" << *suppressed;
            }
        }

        if (bucket_creations_in_flight_ == 0 &&
            std::chrono::steady_clock::now() < bucket_creation_retry_after_) {
            observe_rollover();
            return tl::make_unexpected(last_bucket_creation_error_);
        }
        const uint64_t failure_sequence = bucket_creation_failure_sequence_;
        RequestRefillLocked();
        ++waiting_allocators_;
        const auto wait_started = std::chrono::steady_clock::now();
        const bool ready = bucket_pool_cv_.wait_until(
            lock, deadline,
            [this, required, allocation_alignment, failure_sequence] {
                return stop_bucket_workers_ ||
                       ActiveBucketHasSpaceLocked(required, nullptr,
                                                  allocation_alignment) ||
                       !ready_bucket_ids_.empty() ||
                       (bucket_creation_failure_sequence_ != failure_sequence &&
                        bucket_creations_in_flight_ == 0) ||
                       (!CanReserveBucketCreationLocked() &&
                        bucket_creations_in_flight_ == 0);
            });
        --waiting_allocators_;
        const auto wait_latency_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - wait_started)
                .count();
        MasterMetricManager::instance().observe_dfs_bucket_pool_wait_latency_us(
            wait_latency_us);

        if (!ready) {
            observe_rollover();
            return timed_out();
        }
        if (stop_bucket_workers_) {
            observe_rollover();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (ready_bucket_ids_.empty() &&
            !ActiveBucketHasSpaceLocked(required, nullptr, allocation_alignment) &&
            bucket_creations_in_flight_ == 0 &&
            bucket_creation_failure_sequence_ != failure_sequence) {
            const ErrorCode error = last_bucket_creation_error_ == ErrorCode::OK
                                        ? ErrorCode::FILE_WRITE_FAIL
                                        : last_bucket_creation_error_;
            observe_rollover();
            return tl::make_unexpected(error);
        }
    }
}

tl::expected<ImmutableBucketAllocator::BucketPtr, ErrorCode>
ImmutableBucketAllocator::ApplyBatchPlacementLocked(
    std::unique_lock<std::mutex>& lock, BucketPtr bucket, uint64_t object_size,
    std::chrono::steady_clock::time_point deadline, int64_t batch_timeout_ms) {
    // Bucket placement is a private-extension policy and only the POSIX data
    // plane consumes it; the DFE IO path is selected for POSIX buckets alone.
    // Other adapters would pay padding with no benefit, so keep them compact
    // and never load the provider from this path. The provider lookup is
    // lock-free and cheap, so re-checking per placement is fine.
    if (fs_adapter_type_ != "posix") return bucket;
    const auto& dfe = mooncake::ext::DfeProvider::Instance();
    if (!dfe.available()) return bucket;

    uint64_t placement_offset = bucket->append_offset;
    uint64_t placement_alignment = 0;
    bool placement_fits = false;
    if (!dfe.AlignBatchOffset(bucket->append_offset, bucket->capacity,
                              object_size, &placement_offset,
                              &placement_alignment, &placement_fits)) {
        // The provider declined this roll: keep compact placement.
        return bucket;
    }
    // The provider reports its configured boundary even when this bucket cannot
    // honor it, and then keeps the compact offset. Only a boundary that passes
    // the geometry check is ever applied, so an unusable one is reported as a
    // warning right here instead of being logged later as if it were in effect.
    // Bucket geometry is fixed for the lifetime of this allocator, so the
    // answer cannot change and one report is enough.
    const bool alignment_usable = IsUsableBatchAlignment(placement_alignment);
    if (placement_alignment != 0 && !alignment_usable) {
        ReportBatchAlignmentLocked(placement_alignment, /*applied=*/false);
    }

    // `fits == 0` means the object does not fit at the provider's chosen start,
    // so out_offset is not a usable placement. The provider still reported the
    // boundary to use when asking for a replacement bucket.
    if (!placement_fits) {
        // A boundary ActiveBucketHasSpaceLocked cannot evaluate would make
        // the active bucket look permanently full and roll until timeout, so
        // an unusable alignment keeps this bucket and the compact placement.
        if (!alignment_usable) return bucket;
        // Ask for a bucket that also has room after the boundary. EnsureActive
        // Bucket publishes the replacement before sealing the old active
        // bucket, so a failed creation leaves the old bucket available for
        // smaller allocations. Do not seal here: sealing first would drop a
        // bucket that still fits smaller objects when creation fails.
        auto bucket_result =
            EnsureActiveBucket(lock, object_size, deadline, placement_alignment,
                               batch_timeout_ms);
        if (!bucket_result) return tl::make_unexpected(bucket_result.error());
        bucket = bucket_result.value();

        uint64_t retry_offset = bucket->append_offset;
        // The replacement already has room after the boundary, so its reported
        // alignment is not needed again; only the offset is applied.
        uint64_t ignored_alignment = 0;
        bool retry_fits = false;
        if (!dfe.available() ||
            !dfe.AlignBatchOffset(bucket->append_offset, bucket->capacity,
                                  object_size, &retry_offset,
                                  &ignored_alignment, &retry_fits)) {
            return bucket;
        }
        const bool retry_valid =
            retry_fits && IsValidBucketAlignment(alignment_) &&
            retry_offset >= bucket->append_offset &&
            retry_offset % alignment_ == 0 &&
            retry_offset <= bucket->capacity &&
            object_size <= bucket->capacity - retry_offset;
        // The replacement was requested so the aligned start fits; if it still
        // does not, fill this bucket compactly instead of asking for a third.
        if (!retry_valid) return bucket;
        placement_offset = retry_offset;
    } else {
        // An unusable boundary means the provider kept the compact offset, so
        // nothing was aligned even though the object fits.
        if (!alignment_usable) return bucket;
        // alignment_ is validated to a power of two by Init(), so the modulo
        // below cannot divide by zero.
        const bool offset_valid =
            IsValidBucketAlignment(alignment_) &&
            placement_offset >= bucket->append_offset &&
            placement_offset % alignment_ == 0 &&
            placement_offset <= bucket->capacity &&
            object_size <= bucket->capacity - placement_offset;
        if (!offset_valid) {
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(WARNING) << "DFS extension returned an unusable bucket "
                                "placement; falling back to compact placement, "
                             << "bucket_id=" << bucket->bucket_id
                             << ", offset=" << placement_offset
                             << ", append_offset=" << bucket->append_offset
                             << ", object_size=" << object_size
                             << ", capacity=" << bucket->capacity
                             << ", suppressed=" << *suppressed;
            }
            return bucket;
        }
    }

    if (placement_offset > bucket->append_offset) {
        // Keep this padding if the batch later fails. EnsureActiveBucket may
        // release mutex_ while creating the next bucket, allowing another batch
        // to append and commit entries in this bucket; the padding cannot then
        // be safely distinguished from that batch's state during rollback.
        total_used_bytes_ += placement_offset - bucket->append_offset;
        bucket->append_offset = placement_offset;
    }
    // Only reached after the offset was validated, so the boundary really is in
    // effect. Use the applied value rather than the provider's configured one.
    ReportBatchAlignmentLocked(placement_alignment, /*applied=*/true);
    return bucket;
}

bool ImmutableBucketAllocator::IsUsableBatchAlignment(
    uint64_t placement_alignment) const {
    return placement_alignment != 0 &&
           IsValidBucketAlignment(placement_alignment) &&
           placement_alignment >= alignment_ &&
           placement_alignment <= bucket_capacity_ &&
           bucket_capacity_ % placement_alignment == 0;
}

void ImmutableBucketAllocator::ReportBatchAlignmentLocked(
    uint64_t reported_alignment, bool applied) {
    // Zero means the provider switched placement off; nothing to report.
    if (reported_alignment == 0 || batch_alignment_logged_) return;
    batch_alignment_logged_ = true;
    if (applied) {
        LOG(INFO) << "DFS batch placement from extension, batch_alignment="
                  << reported_alignment << ", alignment=" << alignment_
                  << ", bucket_capacity=" << bucket_capacity_;
        return;
    }
    // The provider reported a boundary it cannot apply here, so every bucket
    // stays compact. Say so explicitly: the value in the log is the configured
    // one, not the effective one.
    LOG(WARNING) << "DFS bucket batch alignment is incompatible with the "
                    "bucket geometry; disabling batch alignment, "
                 << "batch_alignment=" << reported_alignment
                 << ", alignment=" << alignment_
                 << ", bucket_capacity=" << bucket_capacity_;
}

void ImmutableBucketAllocator::TouchLruLocked(int64_t bucket_id, int64_t now_ns) {
    auto index_it = lru_index_.find(bucket_id);
    if (index_it != lru_index_.end()) {
        lru_list_.splice(lru_list_.begin(), lru_list_, index_it->second);
    } else {
        lru_list_.push_front(bucket_id);
        try {
            lru_index_.emplace(bucket_id, lru_list_.begin());
        } catch (...) {
            lru_list_.pop_front();
            throw;
        }
    }
    auto bucket_it = buckets_.find(bucket_id);
    if (bucket_it != buckets_.end()) {
        bucket_it->second->last_access_ns = now_ns;
    }
}

void ImmutableBucketAllocator::RemoveFromLruLocked(int64_t bucket_id) {
    auto index_it = lru_index_.find(bucket_id);
    if (index_it == lru_index_.end()) return;
    lru_list_.erase(index_it->second);
    lru_index_.erase(index_it);
}

bool ImmutableBucketAllocator::IsLowUtilizationLocked(
    const BucketState& bucket, double threshold) const {
    return threshold > 0.0 && threshold < 1.0 && bucket.capacity > 0 &&
           static_cast<double>(bucket.live_bytes) /
                   static_cast<double>(bucket.capacity) <
               threshold;
}

void ImmutableBucketAllocator::TrackLowUtilizationLocked(
    const BucketState& bucket, bool front) {
    if (!bucket.sealed || bucket.evicting || bucket.frozen ||
        !IsLowUtilizationLocked(bucket, low_utilization_threshold_)) {
        return;
    }
    if (low_utilization_index_.find(bucket.bucket_id) !=
        low_utilization_index_.end()) {
        return;
    }
    if (front) {
        low_utilization_buckets_.push_front(bucket.bucket_id);
        try {
            low_utilization_index_.emplace(bucket.bucket_id,
                                           low_utilization_buckets_.begin());
        } catch (...) {
            low_utilization_buckets_.pop_front();
            throw;
        }
    } else {
        low_utilization_buckets_.push_back(bucket.bucket_id);
        try {
            low_utilization_index_.emplace(
                bucket.bucket_id, std::prev(low_utilization_buckets_.end()));
        } catch (...) {
            low_utilization_buckets_.pop_back();
            throw;
        }
    }
}

void ImmutableBucketAllocator::RemoveFromLowUtilizationLocked(
    int64_t bucket_id) {
    auto index_it = low_utilization_index_.find(bucket_id);
    if (index_it == low_utilization_index_.end()) return;
    low_utilization_buckets_.erase(index_it->second);
    low_utilization_index_.erase(index_it);
}

tl::expected<DistributedFSDescriptor, ErrorCode>
ImmutableBucketAllocator::ReserveInBucketLocked(BucketState& bucket,
                                             const std::string& key,
                                             uint64_t size) {
    auto layout =
        ComputeBucketEntryLayout(bucket.append_offset, size, alignment_);
    if (!layout) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (layout->end() > bucket.capacity) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    BucketEntry entry;
    entry.entry_offset = layout->offset;
    entry.key_size = key.size();
    entry.value_size = size;
    entry.reserved_size = layout->aligned_size;
    entry.generation = next_generation_++;
    entry.state = BucketEntryState::PENDING;

    // A live entry for this key already sits somewhere. Assigning to
    // bucket.entries[key] here would either drop the prior allocation in this
    // bucket (no Free, no unreserve, no space reclaimed) or, if the prior
    // entry is in another bucket, create an orphan that key_index_ will point
    // away from. The per-key dedup above is meant to keep this from happening,
    // but key_index_ and bucket.entries can disagree across an
    // EnsureActiveBucket unlock window, so the guard must live here too.
    auto existing_it = bucket.entries.find(key);
    if (existing_it != bucket.entries.end() && IsLive(existing_it->second.state)) {
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }
    auto existing_index_it = key_index_.find(key);
    if (existing_index_it != key_index_.end() &&
        existing_index_it->second != bucket.bucket_id) {
        // The key already belongs to a different bucket. Reserving here would
        // overwrite key_index_ and leave the prior bucket holding an orphan.
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }

    auto [entry_it, inserted] = bucket.entries.insert_or_assign(key, entry);
    (void)inserted;
    total_used_bytes_ += layout->end() - bucket.append_offset;
    bucket.append_offset = layout->end();
    bucket.live_bytes += layout->aligned_size;
    ++bucket.pending_entries;
    key_index_.insert_or_assign(std::string_view(entry_it->first),
                                bucket.bucket_id);

    // Reservations in the active bucket touch no file at all. A reservation in
    // an already sealed bucket cannot happen (it accepts no allocations), but
    // marking it keeps the invariant local instead of implicit.
    MarkMetaDirtyLocked(bucket);

    auto descriptor =
        MakeBucketDescriptor(*layout, bucket.bucket_id, entry.generation);
    return descriptor;
}

void ImmutableBucketAllocator::UnreserveInBucketLocked(
    BucketState& bucket, const std::string& key,
    const DistributedFSDescriptor& descriptor) {
    auto entry_it = bucket.entries.find(key);
    if (entry_it == bucket.entries.end()) return;
    const auto& entry = entry_it->second;
    if (entry.value_size != descriptor.object_size ||
        entry.reserved_size != descriptor.aligned_size) {
        return;
    }

    const uint64_t entry_end = entry.entry_offset + entry.reserved_size;
    if (bucket.append_offset == entry_end) {
        // Only the most recent reservation can give its space back, which is
        // exactly how BatchAllocate unwinds (reverse order).
        total_used_bytes_ -= bucket.append_offset - entry.entry_offset;
        bucket.append_offset = entry.entry_offset;
    }
    if (bucket.live_bytes >= entry.reserved_size) {
        bucket.live_bytes -= entry.reserved_size;
    } else {
        bucket.live_bytes = 0;
    }
    TrackLowUtilizationLocked(bucket);

    if (bucket.pending_entries > 0) --bucket.pending_entries;

    // The reservation existed only in memory, so undoing it is just erasing it.
    // If the bucket happens to be sealed already, its `.meta` file has to be
    // rewritten without this entry.
    MarkMetaDirtyLocked(bucket);

    auto index_it = key_index_.find(key);
    const bool erased_index =
        index_it != key_index_.end() && index_it->second == bucket.bucket_id;
    if (erased_index) {
        key_index_.erase(index_it);
    }

    bucket.entries.erase(entry_it);
    if (erased_index) {
        ShrinkBucketsIfSparse(key_index_);
    }
}

ImmutableBucketAllocator::BucketEntry*
ImmutableBucketAllocator::FindMatchingEntryLocked(
    const std::string& key, const DistributedFSDescriptor& desc,
    BucketPtr* out_bucket, bool log_mismatch) {
    auto fail = [&key, &desc,
                 log_mismatch](const char* reason) -> BucketEntry* {
        if (log_mismatch) {
            LOG(ERROR) << "DFS entry match failed: reason=" << reason
                       << ", key=" << key << ", bucket_id=" << desc.shard_idx
                       << ", offset=" << desc.offset;
        }
        return nullptr;
    };

    if (desc.shard_idx < 0) return fail("invalid_bucket_id");
    const int64_t bucket_id = static_cast<int64_t>(desc.shard_idx);

    auto index_it = key_index_.find(key);
    if (index_it == key_index_.end()) return fail("key_not_indexed");
    if (index_it->second != bucket_id) return fail("key_index_bucket_mismatch");
    auto bucket_it = buckets_.find(bucket_id);
    if (bucket_it == buckets_.end()) return fail("bucket_not_found");

    auto entry_it = bucket_it->second->entries.find(key);
    if (entry_it == bucket_it->second->entries.end())
        return fail("bucket_entry_not_found");

    // Match on every layout-defining field so a descriptor from a superseded
    // allocation cannot address the current one.
    auto& entry = entry_it->second;
    if (entry.value_size != desc.object_size)
        return fail("object_size_mismatch");
    if (entry.reserved_size != desc.aligned_size)
        return fail("aligned_size_mismatch");
    if (entry.key_size != key.size()) return fail("key_size_mismatch");
    // Generation is the only field that distinguishes two allocations of the
    // same key at the same size and offset (the layout repeats exactly when a
    // key is re-reserved into a reclaimed slot). Callers that predate this
    // field send 0 and keep the field-only comparison.
    if (desc.AllocationGeneration() != 0 &&
        entry.generation != desc.AllocationGeneration()) {
        return fail("generation_mismatch");
    }
    auto layout = RebuildBucketEntryLayout(entry.entry_offset, entry.value_size,
                                           alignment_);
    if (!layout) return fail("invalid_entry_layout");
    if (layout->offset != desc.offset)
        return fail("offset_mismatch");

    if (out_bucket) *out_bucket = bucket_it->second;
    return &entry;
}

// === allocation ===

tl::expected<DistributedFSDescriptor, ErrorCode>
ImmutableBucketAllocator::Allocate(const std::string& key, uint64_t size) {
    if (!initialized_.load(std::memory_order_acquire)) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (key.empty() || size == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    BatchAllocateRequest request{key, size};
    auto results = BatchAllocate({request});
    if (results.size() != 1) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (!results[0].success) {
        return tl::make_unexpected(results[0].error);
    }
    return results[0].descriptor;
}

std::vector<BatchAllocateResult> ImmutableBucketAllocator::BatchAllocate(
    const std::vector<BatchAllocateRequest>& requests) {
    // Never restart the wait budget on wakeup, a new key, or bucket rollover.
    // The timeout is snapshotted once, so a concurrent tuning update only
    // affects the next BatchAllocate call, and the timeout log reports the
    // value this batch actually used.
    const int64_t batch_timeout_ms =
        bucket_allocation_timeout_ms_.load(std::memory_order_acquire);
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(batch_timeout_ms);
    std::vector<BatchAllocateResult> results;
    results.reserve(requests.size());
    for (const auto& request : requests) {
        results.push_back(
            BatchAllocateResult{request.key, {}, false, ErrorCode::OK});
    }
    if (requests.empty()) return results;

    auto fail_all = [&results](ErrorCode error) {
        for (auto& result : results) {
            result.success = false;
            result.error = error;
            result.descriptor = DistributedFSDescriptor{};
        }
    };
    if (!initialized_.load(std::memory_order_acquire)) {
        fail_all(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        return results;
    }

    // Validate request shape before changing allocator state. A batch may span
    // buckets, but one object must always fit in one bucket. Any failure here is
    // terminal for the whole batch, so the reserve loop below can iterate every
    // request that survived.
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        if (request.key.empty() || request.size == 0) {
            fail_all(ErrorCode::INVALID_PARAMS);
            return results;
        }
        for (size_t j = 0; j < i; ++j) {
            if (requests[j].key == request.key) {
                LOG(ERROR) << "Duplicate key " << request.key
                           << " in DFS batch allocate request";
                fail_all(ErrorCode::INVALID_PARAMS);
                return results;
            }
        }
        auto layout = ComputeBucketEntryLayout(0, request.size, alignment_);
        if (!layout || layout->aligned_size > bucket_capacity_) {
            LOG(ERROR) << "DFS object for key " << request.key
                       << " exceeds bucket capacity, object_size="
                       << request.size << ", reserved_size="
                       << (layout ? layout->aligned_size : 0)
                       << ", bucket_capacity=" << bucket_capacity_;
            fail_all(ErrorCode::INVALID_PARAMS);
            return results;
        }
    }

    std::unique_lock<std::mutex> lock(mutex_);
    struct Reservation {
        size_t request_index = 0;
        int64_t bucket_id = -1;
        BucketPtr bucket_identity;
    };
    std::vector<Reservation> reserved;
    reserved.reserve(requests.size());
    size_t already_exists_count = 0;
    // Track the bucket in which this batch last reserved an entry. A batch
    // asks the private provider for placement only when it enters a different
    // bucket; without the provider, the normal per-entry alignment is used.
    int64_t aligned_bucket_id = -1;

    // Mark every not-yet-resolved request as a generic failure so a later break
    // leaves no slot at its default OK.
    auto fail_remaining = [&](size_t from_index) {
        for (size_t i = from_index; i < requests.size(); ++i) {
            results[i].success = false;
            results[i].descriptor = DistributedFSDescriptor{};
            if (results[i].error == ErrorCode::OK) {
                results[i].error = ErrorCode::NO_AVAILABLE_HANDLE;
            }
        }
    };

    // Append-pack in request order. The private provider owns any batch
    // placement policy. The allocator only validates the returned start and
    // applies it; without a provider, this loop keeps compact baseline layout.
    for (size_t index = 0; index < requests.size(); ++index) {
        const auto& request = requests[index];
        // Dedup right before the reserve, under the same lock hold. A key can
        // be live either from a prior generation still PENDING in this bucket
        // or from a concurrent batch that reserved it during the previous
        // iteration's EnsureActiveBucket window; either way, skip it.
        if (key_index_.count(request.key) != 0) {
            results[index].success = false;
            results[index].descriptor = DistributedFSDescriptor{};
            results[index].error = ErrorCode::OBJECT_ALREADY_EXISTS;
            ++already_exists_count;
            continue;
        }
        auto object_layout =
            ComputeBucketEntryLayout(0, request.size, alignment_);
        if (!object_layout) {
            // Per-key failure: this key's shape is invalid, but subsequent
            // keys may still allocate successfully.
            LOG(ERROR) << "DFS batch allocate layout failed: key="
                       << request.key << ", size=" << request.size
                       << ", error=invalid_layout";
            results[index].success = false;
            results[index].descriptor = DistributedFSDescriptor{};
            results[index].error = ErrorCode::INVALID_PARAMS;
            fail_remaining(index + 1);
            break;
        }
        auto bucket_result = EnsureActiveBucket(
            lock, object_layout->aligned_size, deadline,
            /*allocation_alignment=*/0, batch_timeout_ms);
        if (!bucket_result) {
            // Global failure: no active bucket can be created or found, so
            // remaining keys will fail the same way. Mark them and stop.
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(ERROR) << "DFS batch allocate active bucket failed: key="
                           << request.key << ", reserved_size="
                           << object_layout->aligned_size
                           << ", error=" << bucket_result.error()
                           << ", suppressed=" << *suppressed;
            }
            results[index].success = false;
            results[index].descriptor = DistributedFSDescriptor{};
            results[index].error = bucket_result.error();
            fail_remaining(index + 1);
            break;
        }
        auto bucket = bucket_result.value();
        if (bucket->bucket_id != aligned_bucket_id) {
            auto placed = ApplyBatchPlacementLocked(
                lock, bucket, object_layout->aligned_size, deadline,
                batch_timeout_ms);
            if (!placed) {
                results[index].success = false;
                results[index].descriptor = DistributedFSDescriptor{};
                results[index].error = placed.error();
                fail_remaining(index + 1);
                break;
            }
            bucket = placed.value();
            aligned_bucket_id = bucket->bucket_id;
        }
        auto descriptor =
            ReserveInBucketLocked(*bucket, request.key, request.size);
        if (!descriptor) {
            // Per-key failure: this key does not fit in the current active
            // bucket, but subsequent keys (which may be smaller) might.
            // OBJECT_ALREADY_EXISTS means a concurrent batch reserved the key
            // during this iteration's EnsureActiveBucket window; record it and
            // keep packing the rest instead of unwinding the whole batch.
            results[index].success = false;
            results[index].descriptor = DistributedFSDescriptor{};
            results[index].error = descriptor.error();
            if (descriptor.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
                // A concurrent batch reserved the key during this iteration's
                // EnsureActiveBucket window; keep packing the rest instead of
                // unwinding the whole batch.
                ++already_exists_count;
                continue;
            }
            LOG(ERROR) << "DFS batch allocate reserve failed: key="
                       << request.key << ", size=" << request.size
                       << ", bucket_id=" << bucket->bucket_id
                       << ", append_offset=" << bucket->append_offset
                       << ", error=" << descriptor.error();
            fail_remaining(index + 1);
            break;
        }
        results[index].descriptor = std::move(descriptor.value());
        results[index].success = true;
        results[index].error = ErrorCode::OK;
        reserved.push_back({index, bucket->bucket_id, bucket});
        TouchLruLocked(bucket->bucket_id, CurrentTimeNs());
    }

    if (reserved.size() + already_exists_count != requests.size()) {
        // Roll back in reverse reservation order, across every bucket touched
        // by this batch. Nothing was written to disk, so undoing the in-memory
        // state is all it takes.
        for (auto it = reserved.rbegin(); it != reserved.rend(); ++it) {
            auto bucket_it = buckets_.find(it->bucket_id);
            if (bucket_it != buckets_.end() &&
                bucket_it->second.get() == it->bucket_identity.get()) {
                UnreserveInBucketLocked(*bucket_it->second,
                                        requests[it->request_index].key,
                                        results[it->request_index].descriptor);
            }
            // The reservation was rolled back, so this key did not succeed
            // after all; surface a failure so the caller does not treat a
            // descriptor that no longer resolves as valid.
            results[it->request_index].success = false;
            results[it->request_index].descriptor = DistributedFSDescriptor{};
            if (results[it->request_index].error == ErrorCode::OK) {
                results[it->request_index].error =
                    ErrorCode::NO_AVAILABLE_HANDLE;
            }
        }
        lock.unlock();
        return results;
    }

    // Reservations live in memory only: no metadata I/O happens on this path,
    // which is the whole point of deferring persistence to the moment a bucket
    // is sealed.
    return results;
}

bool ImmutableBucketAllocator::MarkCommitted(
    const std::string& key, const DistributedFSDescriptor& descriptor) {
    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "DFS commit rejected: reason=allocator_not_initialized"
                   << ", key=" << key << ", bucket_id=" << descriptor.shard_idx;
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    BucketPtr bucket;
    auto* entry = FindMatchingEntryLocked(key, descriptor, &bucket);
    if (entry == nullptr) return false;
    if (entry->state == BucketEntryState::COMMITTED) {
        // Idempotent: a duplicate PutEnd for the same generation succeeds.
        return true;
    }
    if (entry->state != BucketEntryState::PENDING) {
        LOG(ERROR) << "DFS commit rejected: reason=invalid_entry_state"
                   << ", key=" << key << ", bucket_id=" << descriptor.shard_idx
                   << ", state=" << static_cast<int32_t>(entry->state);
        return false;
    }
    InvalidateRecoveredReplicaStatesLocked();
    if (entry->state == BucketEntryState::PENDING &&
        bucket->pending_entries > 0) {
        --bucket->pending_entries;
    }
    entry->state = BucketEntryState::COMMITTED;
    // PutEnd never touches a file. For the active bucket the transition is
    // simply part of the state that gets written when the bucket is sealed; for
    // an already sealed bucket (a reservation that committed after the switch)
    // the flag schedules a rewrite on the maintenance path.
    MarkMetaDirtyLocked(*bucket);
    return true;
}

void ImmutableBucketAllocator::Free(const std::string& key,
                                 const DistributedFSDescriptor& descriptor) {
    if (!initialized_.load(std::memory_order_acquire)) return;

    std::lock_guard<std::mutex> lock(mutex_);
    BucketPtr bucket;
    auto* entry = FindMatchingEntryLocked(key, descriptor, &bucket);
    if (entry == nullptr) {
        // Stale Free from a superseded generation: ignore it so it cannot
        // drop the allocation that replaced it.
        return;
    }
    if (!IsLive(entry->state)) return;

    if (entry->state == BucketEntryState::COMMITTED) {
        InvalidateRecoveredReplicaStatesLocked();
    }
    // Buckets are append-only, so freeing leaves a tombstone rather than
    // reclaiming the middle of the file. Space comes back only when the
    // whole bucket is evicted.
    if (entry->state == BucketEntryState::PENDING &&
        bucket->pending_entries > 0) {
        --bucket->pending_entries;
    }
    entry->state = BucketEntryState::TOMBSTONE;
    ++bucket->tombstones;
    if (bucket->live_bytes >= entry->reserved_size) {
        bucket->live_bytes -= entry->reserved_size;
    } else {
        bucket->live_bytes = 0;
    }
    TrackLowUtilizationLocked(*bucket);
    auto index_it = key_index_.find(key);
    const bool erased_index =
        index_it != key_index_.end() && index_it->second == bucket->bucket_id;
    if (erased_index) {
        key_index_.erase(index_it);
    }
    // The tombstone must survive a restart so the key cannot come back, but the
    // master calls Free() while holding a metadata shard lock, so no I/O may
    // happen here. Mark the bucket instead and let FlushDirtyMetadata() rewrite
    // its `.meta` file. For the still-active bucket there is nothing to rewrite
    // yet: the tombstone is simply part of what gets written when it is sealed.
    //
    // A crash before the next flush can still expose the last durable version
    // when a non-HA Master restarts from bucket metadata.
    MarkMetaDirtyLocked(*bucket);
    if (erased_index) {
        ShrinkBucketsIfSparse(key_index_);
    }
}

size_t ImmutableBucketAllocator::FlushDirtyMetadata() {
    // With recovery disabled nothing here is ever recovered: no `.meta` file is
    // written, and the seal-time mtime refresh has no consumer either. Both are
    // therefore skipped, so a flush costs no filesystem I/O at all. That matters
    // because a rollover flushes inline on the allocating thread; an fsync or an
    // ioctl to a stalled filesystem there would block a Master request.
    if (!fs_adapter_ || !bucket_recovery_enabled_) {
        return 0;
    }

    struct PendingWrite {
        int64_t bucket_id = -1;
        BucketPtr bucket_identity;
        bool write_metadata = false;
        bool touch_mtime = false;
    };
    std::vector<PendingWrite> pending;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& [bucket_id, bucket] : buckets_) {
            // An unsealed bucket is deliberately never written: it is still
            // being appended to, and its data is discarded on the next start.
            // Recovery is enabled here (the early return above), so a dirty
            // sealed bucket always owes a `.meta` write.
            const bool write_metadata = bucket->meta_dirty;
            const bool touch_mtime =
                bucket_recovery_enabled_ && bucket->mtime_dirty;
            if (!bucket->sealed || (!write_metadata && !touch_mtime) ||
                bucket->evicting) {
                continue;
            }
            pending.push_back({bucket_id, bucket, write_metadata, touch_mtime});
            // A concurrent change after scheduling sets the relevant flag
            // again. Capture the metadata under the I/O stripe below.
            bucket->meta_dirty = false;
            bucket->mtime_dirty = false;
        }
    }
    if (pending.empty()) return 0;

    // Deterministic order keeps concurrent flushes from interleaving writes to
    // the same bucket in an unpredictable sequence.
    std::sort(pending.begin(), pending.end(),
              [](const PendingWrite& lhs, const PendingWrite& rhs) {
                  return lhs.bucket_id < rhs.bucket_id;
              });

    // Phase 1: persist every dirty `.meta` first. Only this phase takes
    // metadata_io_mutex_ and does fsync work. The mtime refresh is deferred to
    // phase 2 so it never holds other buckets' `.meta` writes.
    std::vector<PendingWrite> mtime_items;
    mtime_items.reserve(pending.size());
    size_t flushed = 0;
    for (const auto& item : pending) {
        if (item.write_metadata) {
            std::shared_lock<std::shared_mutex> root_lock(
                metadata_io_root_mutex_);
            std::lock_guard<std::mutex> metadata_lock(
                MetadataIoStripe(item.bucket_id));
            PersistedBucketMetadata snapshot;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                auto it = buckets_.find(item.bucket_id);
                if (it == buckets_.end() ||
                    it->second.get() != item.bucket_identity.get() ||
                    it->second->evicting) {
                    continue;
                }
                snapshot = SnapshotLocked(*it->second);
            }
            // PersistMetadata logs its own failure with the path and error, so
            // no second log line here.
            auto persisted = PersistMetadata(snapshot);
            if (!persisted) {
                // Put the flag back so a later tick retries the `.meta` write;
                // the mtime refresh rides along with it.
                std::lock_guard<std::mutex> lock(mutex_);
                auto it = buckets_.find(item.bucket_id);
                if (it != buckets_.end() &&
                    it->second.get() == item.bucket_identity.get()) {
                    it->second->meta_dirty = true;
                    it->second->mtime_dirty |= item.touch_mtime;
                }
                continue;
            }
            if (HasPendingRecoveryDiscards()) {
                std::lock_guard<std::mutex> lock(mutex_);
                auto& bucket = *item.bucket_identity;
                size_t released = 0;
                if (bucket.pending_recovery_discards != 0) {
                    for (const auto& persisted_entry : snapshot.entries) {
                        if (persisted_entry.state !=
                            static_cast<int32_t>(BucketEntryState::TOMBSTONE)) {
                            continue;
                        }
                        auto entry = bucket.entries.find(persisted_entry.key);
                        if (entry == bucket.entries.end() ||
                            !entry->second.recovery_discard_pending ||
                            entry->second.generation !=
                                persisted_entry.generation ||
                            entry->second.entry_offset !=
                                persisted_entry.entry_offset) {
                            continue;
                        }
                        entry->second.recovery_discard_pending = false;
                        auto indexed = key_index_.find(entry->first);
                        if (indexed != key_index_.end() &&
                            indexed->second == item.bucket_id) {
                            key_index_.erase(indexed);
                        }
                        ++released;
                    }
                }
                if (released != 0) {
                    bucket.pending_recovery_discards -= released;
                    pending_recovery_discards_.fetch_sub(
                        released, std::memory_order_release);
                    if (bucket.pending_recovery_discards == 0) {
                        TrackLowUtilizationLocked(bucket);
                    }
                    ShrinkBucketsIfSparse(key_index_);
                }
            }
            ++flushed;
        }
        if (item.touch_mtime) mtime_items.push_back(item);
    }

    // Phase 2: refresh mtime on the sealed data files, one open per bucket.
    // This runs outside metadata_io_mutex_ and never blocks `.meta` writes.
    // Each sealed bucket is attempted once. A failure is best-effort and is
    // not retried by later flushes, matching the baseline behavior.
    for (const auto& item : mtime_items) {
        bool still_ours = true;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = buckets_.find(item.bucket_id);
            still_ours = it != buckets_.end() &&
                         it->second.get() == item.bucket_identity.get() &&
                         !it->second->evicting && !it->second->frozen;
        }
        // If the bucket became frozen/evicting after phase 1 the ioctl was not
        // attempted; leave the flag cleared so it is not retried.
        if (!still_ours) continue;

        const int status = mooncake::ext::DfeProvider::Instance().SealBucket(
            BucketDataPath(item.bucket_id));
        if (status != MOONCAKE_EXT_STATUS_OK) {
            if (status == MOONCAKE_EXT_STATUS_UNAVAILABLE ||
                status == MOONCAKE_EXT_STATUS_DISABLED ||
                status == MOONCAKE_EXT_STATUS_NOT_SUPPORTED) {
                // Stop issuing seal notifications once the provider reports the
                // capability is gone. No sidecar is published: clients decide
                // their own write-context ioctl, and bucket mtime is unused.
                if (!provider_seal_notification_enabled_.exchange(
                        false, std::memory_order_acq_rel)) {
                    break;
                }
            }
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(WARNING) << "Failed to finalize DFS bucket, bucket_id="
                             << item.bucket_id << ", status=" << status
                             << ", suppressed=" << *suppressed;
            }
            if (status == MOONCAKE_EXT_STATUS_UNAVAILABLE ||
                status == MOONCAKE_EXT_STATUS_DISABLED ||
                status == MOONCAKE_EXT_STATUS_NOT_SUPPORTED) {
                break;
            }
        }
    }
    return flushed;
}

void ImmutableBucketAllocator::UpdateAccess(
    const std::string& key, const DistributedFSDescriptor& descriptor) {
    if (!initialized_.load(std::memory_order_acquire)) return;

    std::lock_guard<std::mutex> lock(mutex_);
    BucketPtr bucket;
    auto* entry = FindMatchingEntryLocked(key, descriptor, &bucket);
    if (entry == nullptr || !IsLive(entry->state)) return;
    // A frozen bucket is mid-eviction; refreshing it would fight the
    // transaction the master is currently resolving.
    if (bucket->frozen) return;
    TouchLruLocked(bucket->bucket_id, CurrentTimeNs());
}

uint64_t ImmutableBucketAllocator::GetTotalCapacity() const {
    // A fixed denominator: watermarks must not move as buckets come and go,
    // or deleting a bucket would shrink capacity in lockstep with usage and
    // eviction would never converge.
    std::lock_guard<std::mutex> lock(mutex_);
    if (max_bucket_count_ > 0) {
        return static_cast<uint64_t>(max_bucket_count_) * bucket_capacity_;
    }
    return static_cast<uint64_t>(buckets_.size() +
                                 pending_retired_bucket_ids_.size()) *
           bucket_capacity_;
}

uint64_t ImmutableBucketAllocator::UsedBytesLocked() const {
    // Physical reservation, not live bytes: an append-only bucket keeps its
    // whole reserved prefix until the bucket itself is evicted.
    return total_used_bytes_ +
           static_cast<uint64_t>(pending_retired_bucket_ids_.size()) *
               bucket_capacity_;
}

uint64_t ImmutableBucketAllocator::GetUsedBytes() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return UsedBytesLocked();
}

tl::expected<ImmutableBucketAllocator::MaxBucketCountResult, ErrorCode>
ImmutableBucketAllocator::SetMaxBucketCount(int64_t new_max_bucket_count) {
    if (new_max_bucket_count < 0 ||
        (new_max_bucket_count > 0 &&
         static_cast<uint64_t>(new_max_bucket_count) >
             std::numeric_limits<uint64_t>::max() / bucket_capacity_)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<int64_t> removed_ready_buckets;
    int64_t old = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        old = max_bucket_count_;
        max_bucket_count_ = new_max_bucket_count;

        while (new_max_bucket_count > 0 &&
               buckets_.size() + pending_retired_bucket_ids_.size() >
                   static_cast<size_t>(new_max_bucket_count) &&
               !ready_bucket_ids_.empty()) {
            const int64_t bucket_id = ready_bucket_ids_.back();
            ready_bucket_ids_.pop_back();
            auto it = buckets_.find(bucket_id);
            if (it == buckets_.end() || !it->second->ready) continue;
            total_used_bytes_ -= it->second->append_offset;
            buckets_.erase(it);
            removed_ready_buckets.push_back(bucket_id);
        }
        if (!removed_ready_buckets.empty()) PublishBucketIdSnapshotLocked();
        if (new_max_bucket_count > old) {
            bucket_creation_retry_after_ =
                std::chrono::steady_clock::time_point::min();
        }
        UpdateBucketPoolMetricsLocked();
    }

    bucket_pool_cv_.notify_all();
    return MaxBucketCountResult{old, std::move(removed_ready_buckets)};
}

ImmutableBucketAllocator::RuntimeTuning
ImmutableBucketAllocator::GetRuntimeTuning() const {
    RuntimeTuning tuning;
    std::lock_guard<std::mutex> lock(mutex_);
    tuning.ready_bucket_target = static_cast<int64_t>(ready_bucket_target_);
    tuning.bucket_allocation_timeout_ms =
        bucket_allocation_timeout_ms_.load(std::memory_order_acquire);
    tuning.eviction_high_watermark = eviction_high_watermark_;
    tuning.eviction_low_watermark = eviction_low_watermark_;
    tuning.eviction_check_interval_seconds =
        eviction_check_interval_seconds_.load(std::memory_order_acquire);
    return tuning;
}

tl::expected<ImmutableBucketAllocator::RuntimeTuningResult, ErrorCode>
ImmutableBucketAllocator::ApplyRuntimeTuning(const RuntimeTuningUpdate& update,
                                             std::string* error_message) {
    const auto invalid = [error_message](std::string message) {
        if (error_message != nullptr) *error_message = message;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    };
    if (update.ready_bucket_target.has_value() &&
        *update.ready_bucket_target <= 0) {
        return invalid("ready_bucket_target must be positive");
    }
    if (update.bucket_allocation_timeout_ms.has_value() &&
        (*update.bucket_allocation_timeout_ms <= 0 ||
         *update.bucket_allocation_timeout_ms >
             kMaxDfsRuntimeBucketAllocationTimeoutMs)) {
        return invalid("bucket_allocation_timeout_ms must be in [1, 600000]");
    }
    if (update.eviction_check_interval_seconds.has_value() &&
        (*update.eviction_check_interval_seconds <= 0 ||
         *update.eviction_check_interval_seconds >
             kMaxDfsRuntimeEvictionIntervalSeconds)) {
        return invalid(
            "eviction_check_interval_seconds must be in [1, 3600]");
    }
    const auto valid_watermark = [](double value) {
        return value >= 0.0 && value <= 1.0;
    };
    if (update.eviction_high_watermark.has_value() &&
        !valid_watermark(*update.eviction_high_watermark)) {
        return invalid("eviction_high_watermark must be in [0, 1]");
    }
    if (update.eviction_low_watermark.has_value() &&
        !valid_watermark(*update.eviction_low_watermark)) {
        return invalid("eviction_low_watermark must be in [0, 1]");
    }
    RuntimeTuning previous;
    RuntimeTuning applied;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!initialized_.load(std::memory_order_acquire)) {
            if (error_message != nullptr) {
                *error_message = "bucket allocator is not initialized";
            }
            return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        previous.ready_bucket_target =
            static_cast<int64_t>(ready_bucket_target_);
        previous.bucket_allocation_timeout_ms =
            bucket_allocation_timeout_ms_.load(std::memory_order_acquire);
        previous.eviction_high_watermark = eviction_high_watermark_;
        previous.eviction_low_watermark = eviction_low_watermark_;
        previous.eviction_check_interval_seconds =
            eviction_check_interval_seconds_.load(std::memory_order_acquire);

        const double next_high = update.eviction_high_watermark.value_or(
            eviction_high_watermark_);
        const double next_low =
            update.eviction_low_watermark.value_or(eviction_low_watermark_);
        // Cross-field validation uses the merged result, so updating only one
        // side is checked against the other side's current value.
        if (!(next_low >= 0.0 && next_low < next_high && next_high <= 1.0)) {
            return invalid("eviction_low_watermark must be less than "
                           "eviction_high_watermark");
        }

        const size_t previous_ready_target = ready_bucket_target_;
        // max_bucket_count_ <= 0 means unlimited, so it cannot bound the
        // ready target. Only a positive cap imposes a ceiling.
        if (update.ready_bucket_target.has_value() &&
            max_bucket_count_ > 0 &&
            *update.ready_bucket_target > max_bucket_count_) {
            return invalid("ready_bucket_target cannot exceed "
                           "max_bucket_count");
        }
        if (update.ready_bucket_target.has_value() &&
            *update.ready_bucket_target > 0 &&
            (bucket_create_worker_count_.load(std::memory_order_acquire) == 0 ||
             stop_bucket_workers_)) {
            // Keep the worker-availability check under mutex_:
            // StopBucketWorkers changes both flags under this lock, so a
            // concurrent update cannot enable a ready pool after its workers
            // have started shutting down.
            if (error_message != nullptr) {
                *error_message =
                    "ready_bucket_target requires active bucket creation "
                    "workers";
            }
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        }
        if (update.ready_bucket_target.has_value()) {
            ready_bucket_target_ =
                static_cast<size_t>(*update.ready_bucket_target);
        }
        if (update.bucket_allocation_timeout_ms.has_value()) {
            bucket_allocation_timeout_ms_.store(
                *update.bucket_allocation_timeout_ms,
                std::memory_order_release);
        }
        if (update.eviction_high_watermark.has_value()) {
            eviction_high_watermark_ = *update.eviction_high_watermark;
        }
        if (update.eviction_low_watermark.has_value()) {
            eviction_low_watermark_ = *update.eviction_low_watermark;
        }
        if (update.eviction_check_interval_seconds.has_value()) {
            eviction_check_interval_seconds_.store(
                *update.eviction_check_interval_seconds,
                std::memory_order_release);
        }
        // A larger ready target needs worker wakeups; a cleared creation
        // backoff lets them run on the next refill request.
        if (ready_bucket_target_ > previous_ready_target) {
            bucket_creation_retry_after_ =
                std::chrono::steady_clock::time_point::min();
        }
        UpdateBucketPoolMetricsLocked();
        applied.ready_bucket_target =
            static_cast<int64_t>(ready_bucket_target_);
        applied.bucket_allocation_timeout_ms =
            bucket_allocation_timeout_ms_.load(std::memory_order_acquire);
        applied.eviction_high_watermark = eviction_high_watermark_;
        applied.eviction_low_watermark = eviction_low_watermark_;
        applied.eviction_check_interval_seconds =
            eviction_check_interval_seconds_.load(std::memory_order_acquire);
    }

    bucket_pool_cv_.notify_all();
    LOG(INFO) << "Dynamic DFS bucket tuning applied"
              << ", ready_bucket_target=" << previous.ready_bucket_target << "->"
              << applied.ready_bucket_target
              << ", bucket_allocation_timeout_ms="
              << previous.bucket_allocation_timeout_ms << "->"
              << applied.bucket_allocation_timeout_ms
              << ", eviction_high_watermark="
              << previous.eviction_high_watermark << "->"
              << applied.eviction_high_watermark
              << ", eviction_low_watermark=" << previous.eviction_low_watermark
              << "->" << applied.eviction_low_watermark
              << ", eviction_check_interval_seconds="
              << previous.eviction_check_interval_seconds << "->"
              << applied.eviction_check_interval_seconds;
    return RuntimeTuningResult{std::move(previous), std::move(applied)};
}

void ImmutableBucketAllocator::DeleteBucketFilesForRuntimeTuning(
    int64_t bucket_id) {
    std::shared_lock root_lock(metadata_io_root_mutex_);
    if (!IsInitialized()) return;
    std::lock_guard stripe_lock(MetadataIoStripe(bucket_id));
    if (!DeleteBucketFiles(bucket_id)) QueueRecoveryCleanup(bucket_id);
}

size_t ImmutableBucketAllocator::GetBucketCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return buckets_.size();
}

uint64_t ImmutableBucketAllocator::GetFileCount() const {
    return static_cast<uint64_t>(GetBucketCount());
}

std::shared_ptr<const ImmutableBucketAllocator::BucketIdSnapshot>
ImmutableBucketAllocator::GetBucketIdSnapshot() const {
    return std::atomic_load_explicit(&bucket_id_snapshot_,
                                     std::memory_order_acquire);
}

bool ImmutableBucketAllocator::DiscardMissingBucketIfEmpty(int64_t bucket_id) {
    std::shared_lock<std::shared_mutex> root_lock(metadata_io_root_mutex_);
    std::lock_guard<std::mutex> metadata_lock(MetadataIoStripe(bucket_id));
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = buckets_.find(bucket_id);
        if (it == buckets_.end()) return true;
        if (it->second->live_bytes != 0 || it->second->frozen ||
            it->second->pending_recovery_discards != 0) {
            return false;
        }

        InvalidateRecoveredReplicaStatesLocked();
        auto ready_it = std::find(ready_bucket_ids_.begin(),
                                  ready_bucket_ids_.end(), bucket_id);
        if (ready_it != ready_bucket_ids_.end()) {
            ready_bucket_ids_.erase(ready_it);
        }
        total_used_bytes_ -= it->second->append_offset;
        buckets_.erase(it);
        RemoveFromLruLocked(bucket_id);
        RemoveFromLowUtilizationLocked(bucket_id);
        if (active_bucket_id_ == bucket_id) active_bucket_id_ = -1;
        PublishBucketIdSnapshotLocked();
        UpdateBucketPoolMetricsLocked();
    }
    // The data file was already observed missing. Remove a possible stale
    // metadata file and wake the refill worker so discarded ready capacity is
    // replaced.
    DeleteBucketFiles(bucket_id);
    bucket_pool_cv_.notify_all();
    return true;
}

void ImmutableBucketAllocator::PublishBucketIdSnapshotLocked() {
    auto snapshot = std::make_shared<BucketIdSnapshot>();
    snapshot->version = bucket_snapshot_version_.load(
                            std::memory_order_relaxed) +
                        1;
    snapshot->bucket_ids.reserve(buckets_.size());
    for (const auto& [bucket_id, bucket] : buckets_) {
        snapshot->bucket_ids.push_back(bucket_id);
    }
    bucket_snapshot_version_.store(snapshot->version,
                                   std::memory_order_relaxed);
    std::atomic_store_explicit(
        &bucket_id_snapshot_,
        std::shared_ptr<const BucketIdSnapshot>(std::move(snapshot)),
        std::memory_order_release);
}

std::optional<int64_t> ImmutableBucketAllocator::GetBucketIdForKey(
    const std::string& key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = key_index_.find(key);
    if (it == key_index_.end()) return std::nullopt;
    return it->second;
}

std::vector<ImmutableBucketAllocator::RecoveredReplica>
ImmutableBucketAllocator::TakeRecoveredReplicas(
    std::optional<uint64_t>* state_version) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto published_version =
        std::exchange(recovered_replicas_state_version_, std::nullopt);
    if (state_version) *state_version = published_version;
    return std::move(recovered_replicas_);
}

std::optional<std::chrono::steady_clock::time_point>
ImmutableBucketAllocator::RecoveryMergedAt() const {
    std::lock_guard lock(mutex_);
    return recovery_merged_at_;
}

// === eviction ===

ImmutableBucketAllocator::RecoveredReplicaState
ImmutableBucketAllocator::GetRecoveredReplicaState(
    const RecoveredReplica& replica) {
    std::lock_guard<std::mutex> lock(mutex_);
    return GetRecoveredReplicaStateLocked(replica);
}

uint64_t ImmutableBucketAllocator::GetRecoveredReplicaStates(
    std::span<const RecoveredReplica> replicas,
    std::span<RecoveredReplicaState> states,
    std::chrono::steady_clock::time_point* lock_acquired_at) {
    assert(replicas.size() == states.size());
    std::lock_guard<std::mutex> lock(mutex_);
    if (lock_acquired_at != nullptr) {
        *lock_acquired_at = std::chrono::steady_clock::now();
    }
    std::transform(replicas.begin(), replicas.end(), states.begin(),
                   [this](const RecoveredReplica& replica) {
                       return GetRecoveredReplicaStateLocked(replica);
                   });
    return recovered_replica_state_version_.load(std::memory_order_relaxed);
}

void ImmutableBucketAllocator::InvalidateRecoveredReplicaStatesLocked() {
    const auto version =
        recovered_replica_state_version_.load(std::memory_order_relaxed);
    recovered_replica_state_version_.store(version + 1,
                                           std::memory_order_release);
}

ImmutableBucketAllocator::RecoveredReplicaState
ImmutableBucketAllocator::GetRecoveredReplicaStateLocked(
    const RecoveredReplica& replica) {
    BucketPtr bucket;
    const auto* entry =
        FindMatchingEntryLocked(replica.key, replica.descriptor, &bucket,
                                /*log_mismatch=*/false);
    if (!entry || entry->state != BucketEntryState::COMMITTED ||
        bucket->evicting) {
        return RecoveredReplicaState::kMissing;
    }
    return bucket->frozen ? RecoveredReplicaState::kFrozen
                          : RecoveredReplicaState::kCommitted;
}

void ImmutableBucketAllocator::DiscardUnregisteredRecoveredReplicas(
    std::span<const RecoveredReplica> replicas) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!IsInitialized()) return;
    size_t discarded = 0;
    for (const auto& replica : replicas) {
        BucketPtr bucket;
        auto* entry = FindMatchingEntryLocked(replica.key, replica.descriptor,
                                              &bucket, /*log_mismatch=*/false);
        if (!entry || entry->state != BucketEntryState::COMMITTED ||
            bucket->evicting) {
            continue;
        }
        if (discarded == 0) InvalidateRecoveredReplicaStatesLocked();
        entry->state = BucketEntryState::TOMBSTONE;
        entry->recovery_discard_pending = true;
        ++bucket->tombstones;
        ++bucket->pending_recovery_discards;
        bucket->live_bytes -=
            std::min(bucket->live_bytes, entry->reserved_size);
        MarkMetaDirtyLocked(*bucket);
        ++discarded;
    }
    // Keep the corresponding key_index_ entries until the tombstones have
    // been synced. A write or delete must not race with an old disk snapshot.
    if (discarded != 0) {
        pending_recovery_discards_.fetch_add(discarded,
                                             std::memory_order_release);
    }
}

bool ImmutableBucketAllocator::HasPendingRecoveryDiscard(
    const std::string& key) const {
    if (!HasPendingRecoveryDiscards()) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    const auto indexed = key_index_.find(key);
    if (indexed == key_index_.end()) return false;
    const auto bucket = buckets_.find(indexed->second);
    if (bucket == buckets_.end()) return false;
    const auto entry = bucket->second->entries.find(key);
    return entry != bucket->second->entries.end() &&
           entry->second.recovery_discard_pending;
}

void ImmutableBucketAllocator::QueueRecoveryCleanup(int64_t bucket_id) {
    std::lock_guard lock(recovery_cleanup_mutex_);
    recovery_cleanup_ids_.push_back(bucket_id);
}

bool ImmutableBucketAllocator::ReclaimRecoveryBucket(int64_t bucket_id) {
    if (!DeleteBucketFiles(bucket_id)) return false;
    std::lock_guard lock(mutex_);
    if (pending_retired_bucket_ids_.erase(bucket_id) != 0) {
        UpdateBucketPoolMetricsLocked();
        bucket_pool_cv_.notify_all();
    }
    return true;
}

void ImmutableBucketAllocator::RetryRecoveryCleanup() {
    constexpr size_t kFilesPerTick = 16;
    size_t pending;
    {
        std::lock_guard lock(recovery_cleanup_mutex_);
        if (std::chrono::steady_clock::now() < recovery_cleanup_retry_at_)
            return;
        pending = std::min(kFilesPerTick, recovery_cleanup_ids_.size());
    }
    for (size_t i = 0; i < pending; ++i) {
        std::shared_lock root_lock(metadata_io_root_mutex_, std::try_to_lock);
        if (!root_lock || !IsInitialized()) return;
        int64_t id;
        {
            std::lock_guard lock(recovery_cleanup_mutex_);
            if (recovery_cleanup_ids_.empty()) return;
            id = recovery_cleanup_ids_.front();
            recovery_cleanup_ids_.pop_front();
        }
        std::unique_lock stripe_lock(MetadataIoStripe(id), std::try_to_lock);
        if (stripe_lock && ReclaimRecoveryBucket(id)) continue;
        std::lock_guard lock(recovery_cleanup_mutex_);
        recovery_cleanup_ids_.push_back(id);
        recovery_cleanup_retry_at_ =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
    }
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareEviction() {
    return PrepareEvictionInternal(/*force_one=*/false);
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareInvalidation(int64_t bucket_id) {
    return PrepareInvalidationInternal(bucket_id);
}

bool ImmutableBucketAllocator::HasBucket(int64_t bucket_id) const {
    if (!IsInitialized()) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    return buckets_.contains(bucket_id);
}

bool ImmutableBucketAllocator::IsRecoveryIsolatedBucket(
    int64_t bucket_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return recovery_isolated_bucket_ids_.contains(bucket_id);
}

bool ImmutableBucketAllocator::IsBucketEvicting(int64_t bucket_id) const {
    if (!IsInitialized()) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = buckets_.find(bucket_id);
    return it != buckets_.end() && it->second->evicting;
}

tl::expected<bool, ErrorCode>
ImmutableBucketAllocator::IsBucketDataFilePresent(int64_t bucket_id) const {
    if (bucket_id < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!IsInitialized() || !fs_adapter_) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    const auto root_present = fs_adapter_->FileExists(fsdir_);
    if (!root_present || !*root_present) {
        LOG(WARNING) << "Cannot verify DFS bucket directory " << fsdir_
                     << ": filesystem is unavailable";
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return fs_adapter_->FileExists(BucketDataPath(bucket_id));
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareInvalidationInternal(int64_t bucket_id) {
    PendingEviction pending;
    if (!initialized_.load(std::memory_order_acquire) || bucket_id < 0) {
        return pending;
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto bucket_it = buckets_.find(bucket_id);
        if (bucket_it == buckets_.end() || bucket_it->second->frozen) {
            return pending;
        }
        const bool was_active = active_bucket_id_ == bucket_id;
        const BucketPtr& victim = bucket_it->second;
        if (victim->pending_entries != 0 ||
            victim->pending_recovery_discards != 0) {
            return pending;
        }

        const std::string data_path = BucketDataPath(bucket_id);
        std::vector<DfsAllocatorInterface::EvictionCandidate> candidates;
        candidates.reserve(victim->entries.size() > victim->tombstones
                               ? victim->entries.size() - victim->tombstones
                               : 0);
        for (const auto& [key, entry] : victim->entries) {
            if (!IsLive(entry.state)) continue;
            auto layout = RebuildBucketEntryLayout(entry.entry_offset,
                                                   entry.value_size, alignment_);
            if (!layout) {
                LOG(ERROR) << "Skipping DFS invalidation of bucket " << bucket_id
                           << ": entry for key " << key
                           << " has an inconsistent layout";
                return pending;
            }
            DfsAllocatorInterface::EvictionCandidate candidate;
            candidate.key = key;
            candidate.shard_idx = static_cast<int>(bucket_id);
            candidate.offset = layout->offset;
            candidate.descriptor =
                MakeBucketDescriptor(*layout, bucket_id, entry.generation);
            candidates.push_back(std::move(candidate));
        }

        InvalidateRecoveredReplicaStatesLocked();
        victim->frozen = true;
        RemoveFromLruLocked(bucket_id);
        RemoveFromLowUtilizationLocked(bucket_id);
        if (!victim->sealed) {
            victim->sealed = true;
            if (bucket_recovery_enabled_) victim->meta_dirty = true;
            if (provider_seal_notification_enabled_) victim->mtime_dirty = true;
        }
        if (was_active) {
            active_bucket_id_ = -1;
            RequestRefillLocked();
        }
        pending.invalidation_ = true;
        pending.owner_ = this;
        pending.bucket_id_ = bucket_id;
        pending.bucket_identity_ = victim;
        pending.candidates_ = std::move(candidates);
    }

    return pending;
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareEvictionForAllocationFailure() {
    return PrepareEvictionInternal(/*force_one=*/true);
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareEvictionForLowUtilization(double threshold) {
    if (threshold <= 0.0 || threshold >= 1.0) {
        return {};
    }
    return PrepareEvictionInternal(/*force_one=*/false, threshold);
}

bool ImmutableBucketAllocator::DeleteFailureBacklogFullLocked(
    bool force_one) const {
    // Async regular eviction brakes on the first unrecovered failure so a
    // filesystem outage cannot drain Master metadata across many buckets at
    // once. Forced (synchronous) and sync-mode paths keep tolerating one bad
    // bucket (limit 2).
    const size_t limit =
        (!force_one && bucket_delete_concurrency_ > 0) ? 1 : 2;
    return failed_delete_bucket_count_ >= limit;
}

ImmutableBucketAllocator::PendingEviction
ImmutableBucketAllocator::PrepareEvictionInternal(
    bool force_one, double low_utilization_threshold) {
    PendingEviction pending;
    if (!initialized_.load(std::memory_order_acquire)) return pending;

    {
        std::unique_lock<std::mutex> lock(mutex_);
        const size_t max_inflight_deletes =
            bucket_delete_concurrency_ > 0
                ? std::max<size_t>(bucket_delete_concurrency_ * 2, 16)
                : 0;
        if (!force_one && max_inflight_deletes > 0) {
            delete_cv_.wait(lock, [this, max_inflight_deletes] {
                return !initialized_.load(std::memory_order_acquire) ||
                       stop_bucket_workers_ ||
                       DeleteFailureBacklogFullLocked() ||
                       async_deletes_in_flight_ < max_inflight_deletes;
            });
            if (!initialized_.load(std::memory_order_acquire) ||
                stop_bucket_workers_) {
                return pending;
            }
        }
        if (DeleteFailureBacklogFullLocked(force_one)) return pending;

        const uint64_t capacity =
            max_bucket_count_ > 0
                ? static_cast<uint64_t>(max_bucket_count_) * bucket_capacity_
                : static_cast<uint64_t>(buckets_.size() +
                                        pending_retired_bucket_ids_.size()) *
                      bucket_capacity_;
        if (capacity == 0) return pending;

        const uint64_t total_used = UsedBytesLocked();
        const uint64_t effective_used = total_used >= async_delete_bytes_
                                            ? total_used - async_delete_bytes_
                                            : 0;
        const double usage =
            static_cast<double>(effective_used) / static_cast<double>(capacity);
        const bool prioritize_low_utilization =
            low_utilization_threshold > 0.0 &&
            low_utilization_threshold < 1.0;
        if (!force_one && !prioritize_low_utilization) {
            if (usage >= eviction_high_watermark_) {
                eviction_active_ = true;
            }
            if (!eviction_active_) return pending;
            if (usage <= eviction_low_watermark_) {
                eviction_active_ = false;
                return pending;
            }
        }

        BucketPtr victim;
        const bool use_low_utilization_index =
            prioritize_low_utilization && low_utilization_threshold_ > 0.0 &&
            low_utilization_threshold_ < 1.0 &&
            low_utilization_threshold <= low_utilization_threshold_;
        if (use_low_utilization_index) {
            for (const int64_t bucket_id : low_utilization_buckets_) {
                if (bucket_id == active_bucket_id_) continue;
                auto bucket_it = buckets_.find(bucket_id);
                if (bucket_it == buckets_.end()) continue;
                const auto& candidate = bucket_it->second;
                if (candidate->frozen || candidate->evicting) continue;
                if (!IsLowUtilizationLocked(*candidate,
                                            low_utilization_threshold)) {
                    continue;
                }
                if (candidate->pending_entries != 0 ||
                    candidate->pending_recovery_discards != 0) {
                    continue;
                }
                victim = candidate;
                break;
            }
        } else {
            // Walk the LRU from the cold end. A low-utilization eviction pass
            // with a threshold above the indexed threshold falls back to LRU.
            for (auto it = lru_list_.rbegin(); it != lru_list_.rend(); ++it) {
                const int64_t bucket_id = *it;
                if (bucket_id == active_bucket_id_) continue;
                auto bucket_it = buckets_.find(bucket_id);
                if (bucket_it == buckets_.end()) continue;
                if (bucket_it->second->frozen) continue;
                const auto& candidate = bucket_it->second;
                if (prioritize_low_utilization &&
                    !IsLowUtilizationLocked(*candidate,
                                            low_utilization_threshold)) {
                    continue;
                }
                if (candidate->pending_entries != 0 ||
                    candidate->pending_recovery_discards != 0) {
                    continue;
                }
                victim = candidate;
                break;
            }
        }
        if (!victim) return pending;

        const std::string data_path = BucketDataPath(victim->bucket_id);
        std::vector<DfsAllocatorInterface::EvictionCandidate> candidates;
        candidates.reserve(victim->entries.size() > victim->tombstones
                               ? victim->entries.size() - victim->tombstones
                               : 0);
        for (const auto& [key, entry] : victim->entries) {
            // Tombstoned entries are already gone from the master's view; only
            // live entries need validating.
            if (!IsLive(entry.state)) continue;
            auto layout = RebuildBucketEntryLayout(
                entry.entry_offset, entry.value_size, alignment_);
            if (!layout) {
                LOG(ERROR) << "Skipping DFS eviction of bucket "
                           << victim->bucket_id << ": entry for key " << key
                           << " has an inconsistent layout";
                return pending;
            }
            DfsAllocatorInterface::EvictionCandidate candidate;
            candidate.key = key;
            candidate.shard_idx = static_cast<int>(victim->bucket_id);
            candidate.offset = layout->offset;
            // Byte-identical to what Allocate handed out, so the master can
            // match replica metadata field by field.
            candidate.descriptor = MakeBucketDescriptor(
                *layout, victim->bucket_id, entry.generation);
            candidates.push_back(std::move(candidate));
        }

        InvalidateRecoveredReplicaStatesLocked();
        victim->frozen = true;
        RemoveFromLruLocked(victim->bucket_id);
        RemoveFromLowUtilizationLocked(victim->bucket_id);

        // If the master rejects eviction, normal maintenance can persist this
        // sealed state; preparing eviction itself does no metadata I/O.
        if (!victim->sealed) {
            victim->sealed = true;
            if (bucket_recovery_enabled_) victim->meta_dirty = true;
            if (provider_seal_notification_enabled_) victim->mtime_dirty = true;
        }

        pending.owner_ = this;
        pending.force_one_ = force_one;
        pending.bucket_id_ = victim->bucket_id;
        pending.bucket_identity_ = victim;
        pending.candidates_ = std::move(candidates);
    }

    return pending;
}

tl::expected<ImmutableBucketAllocator::EvictedBucket, ErrorCode>
ImmutableBucketAllocator::CommitEvictionLogical(PendingEviction&& pending) {
    std::unique_lock<std::mutex> lock(mutex_);
    auto it = buckets_.find(pending.bucket_id_);
    if (!initialized_.load(std::memory_order_acquire) ||
        pending.owner_ != this || it == buckets_.end() ||
        it->second.get() != pending.bucket_identity_.get() ||
        !it->second->frozen || it->second->evicting ||
        it->second->pending_entries != 0 ||
        it->second->pending_recovery_discards != 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Already committed buckets may still fail later; this gates new commits
    // only.
    if (!pending.invalidation_ &&
        DeleteFailureBacklogFullLocked(pending.force_one_)) {
        lock.unlock();
        AbortEviction(std::move(pending), /*demote=*/false);
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    InvalidateRecoveredReplicaStatesLocked();
    for (const auto& candidate : pending.candidates_) {
        auto indexed = key_index_.find(candidate.key);
        if (indexed != key_index_.end() &&
            indexed->second == pending.bucket_id_) {
            key_index_.erase(indexed);
        }
    }
    it->second->evicting = true;
    ++evicting_bucket_count_;
    RemoveFromLowUtilizationLocked(pending.bucket_id_);
    MasterMetricManager::instance().add_dfs_bucket_pending_deletion(
        1, static_cast<int64_t>(it->second->append_offset));
    EvictedBucket bucket;
    bucket.bucket_id_ = pending.bucket_id_;
    bucket.identity_ = std::move(pending.bucket_identity_);
    pending.owner_ = nullptr;
    ShrinkBucketsIfSparse(key_index_);
    return bucket;
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::DeleteEvictedBucket(
    EvictedBucket&& bucket) {
    if (bucket.bucket_id_ < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Serialize with metadata flush per bucket stripe and root retirement. A
    // retired token must never touch paths that may now belong to a
    // replacement filesystem root.
    std::shared_lock<std::shared_mutex> root_lock(metadata_io_root_mutex_);
    std::lock_guard<std::mutex> metadata_lock(
        MetadataIoStripe(bucket.bucket_id_));
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = buckets_.find(bucket.bucket_id_);
        if (!initialized_.load(std::memory_order_acquire) ||
            it == buckets_.end() || it->second.get() != bucket.identity_.get() ||
            !it->second->evicting) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        // A token may have waited behind another deletion attempt. Recheck
        // both clocks after taking the I/O lock so stale candidates cannot
        // bypass a newly installed backoff or lease deadline.
        if ((it->second->delete_after &&
             *it->second->delete_after > std::chrono::system_clock::now()) ||
            it->second->delete_retry_after > std::chrono::steady_clock::now()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    // shortcut: interrupted deletion may restore intact cached entries; add a
    // durable eviction intent only if recovery must remember logical evictions.
    const std::string data_path = BucketDataPath(bucket.bucket_id_);
    const std::string meta_path = bucket_recovery_enabled_
                                      ? BucketMetaPath(bucket.bucket_id_)
                                      : std::string{};
    for (const auto& path : {meta_path, data_path}) {
        if (path.empty()) continue;
        auto deleted = fs_adapter_->DeleteFile(path);
        if (!deleted && deleted.error() != ErrorCode::FILE_NOT_FOUND) {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                auto& state = *buckets_.at(bucket.bucket_id_);
                if (state.delete_failures == 0) ++failed_delete_bucket_count_;
                // Saturate at seven failures: 1, 2, 4, 8, 16, 32, then 60s.
                state.delete_failures =
                    std::min<int>(state.delete_failures + 1, 7);
                auto delay = std::chrono::seconds(1);
                for (int i = 1; i < state.delete_failures; ++i) {
                    delay = std::min(delay * 2, std::chrono::seconds(60));
                }
                state.delete_retry_after =
                    std::chrono::steady_clock::now() + delay;
                if (!state.delete_after)
                    state.delete_after =
                        std::chrono::system_clock::time_point{};
            }
            MasterMetricManager::instance().inc_dfs_bucket_delete_failures();
            static DfsLogLimiter log_limiter;
            if (auto suppressed = log_limiter.ShouldLog()) {
                LOG(ERROR)
                    << "DFS bucket deletion failed; capacity reserved for retry"
                    << ", bucket_id=" << bucket.bucket_id_ << ", path=" << path
                    << ", error=" << deleted.error()
                    << ", suppressed=" << *suppressed;
            }
            return tl::make_unexpected(deleted.error());
        }
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = buckets_.find(bucket.bucket_id_);
        if (it != buckets_.end()) {
            const auto& state = *it->second;
            total_used_bytes_ -= state.append_offset;
            if (state.delete_in_flight) {
                if (async_deletes_in_flight_ > 0) --async_deletes_in_flight_;
                async_delete_bytes_ =
                    async_delete_bytes_ >= state.append_offset
                        ? async_delete_bytes_ - state.append_offset
                        : 0;
            }
            if (state.evicting) {
                --evicting_bucket_count_;
                if (state.delete_failures != 0) --failed_delete_bucket_count_;
            }
            MasterMetricManager::instance().add_dfs_bucket_pending_deletion(
                -1, -static_cast<int64_t>(state.append_offset));
            RemoveFromLowUtilizationLocked(bucket.bucket_id_);
            buckets_.erase(it);
            ++async_delete_completion_seq_;
        }
        PublishBucketIdSnapshotLocked();
        UpdateBucketPoolMetricsLocked();
    }
    bucket.identity_.reset();
    bucket_pool_cv_.notify_all();
    delete_cv_.notify_all();
    LOG(INFO) << "Evicted DFS bucket " << bucket.bucket_id_;
    return {};
}

tl::expected<void, ErrorCode>
ImmutableBucketAllocator::EnqueueDeleteEvictedBucket(EvictedBucket&& bucket) {
    if (bucket_delete_concurrency_ == 0) {
        return DeleteEvictedBucket(std::move(bucket));
    }
    if (bucket.bucket_id_ < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = buckets_.find(bucket.bucket_id_);
        if (!initialized_.load(std::memory_order_acquire) ||
            stop_bucket_workers_ || it == buckets_.end() ||
            it->second.get() != bucket.identity_.get() ||
            !it->second->evicting || it->second->delete_in_flight) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        it->second->delete_in_flight = true;
        ++async_deletes_in_flight_;
        async_delete_bytes_ += it->second->append_offset;
        delete_queue_.push_back(std::move(bucket));
    }
    delete_cv_.notify_all();
    return {};
}

bool ImmutableBucketAllocator::WaitForAnyAsyncDeleteCompletion(
    std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    if (!initialized_.load(std::memory_order_acquire) ||
        stop_bucket_workers_ || async_deletes_in_flight_ == 0) {
        return false;
    }
    const uint64_t start_seq = async_delete_completion_seq_;
    return delete_cv_.wait_for(lock, timeout, [this, start_seq] {
        if (async_delete_completion_seq_ > start_seq) return true;
        return !initialized_.load(std::memory_order_acquire) ||
               stop_bucket_workers_ || async_deletes_in_flight_ == 0;
    }) && async_delete_completion_seq_ > start_seq;
}

void ImmutableBucketAllocator::DeferDeletion(
    EvictedBucket&& bucket, std::chrono::system_clock::time_point not_before) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = buckets_.find(bucket.bucket_id_);
    if (it == buckets_.end() || it->second.get() != bucket.identity_.get() ||
        !it->second->evicting)
        return;
    it->second->delete_after =
        std::max(it->second->delete_after.value_or(
                     std::chrono::system_clock::time_point{}),
                 not_before);
    bucket.identity_.reset();
}

size_t ImmutableBucketAllocator::RetryFailedEvictions() {
    std::vector<EvictedBucket> retries;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (evicting_bucket_count_ == 0) return 0;
        const auto now = std::chrono::system_clock::now();
        const auto steady_now = std::chrono::steady_clock::now();
        for (const auto& [id, state] : buckets_) {
            if (!state->evicting || state->delete_in_flight ||
                !state->delete_after || *state->delete_after > now ||
                state->delete_retry_after > steady_now)
                continue;
            EvictedBucket bucket;
            bucket.bucket_id_ = id;
            bucket.identity_ = state;
            retries.push_back(std::move(bucket));
        }
    }
    size_t completed = 0;
    for (auto& bucket : retries) {
        if (DeleteEvictedBucket(std::move(bucket))) ++completed;
    }
    return completed;
}

bool ImmutableBucketAllocator::CommitEviction(PendingEviction&& pending) {
    auto logical = CommitEvictionLogical(std::move(pending));
    return logical && DeleteEvictedBucket(std::move(*logical)).has_value();
}

void ImmutableBucketAllocator::AbortEviction(PendingEviction&& pending) {
    AbortEviction(std::move(pending), /*demote=*/true);
}

void ImmutableBucketAllocator::AbortEviction(PendingEviction&& pending,
                                          bool demote) {
    auto* owner = std::exchange(pending.owner_, nullptr);
    if (owner != this) return;

    const int64_t bucket_id = pending.bucket_id_;
    auto bucket_identity = std::move(pending.bucket_identity_);
    pending.candidates_.clear();
    if (bucket_id < 0 || !bucket_identity) return;

    std::lock_guard<std::mutex> lock(mutex_);
    auto it = buckets_.find(bucket_id);
    if (it == buckets_.end() || it->second.get() != bucket_identity.get()) {
        return;
    }
    InvalidateRecoveredReplicaStatesLocked();
    it->second->frozen = false;
    TrackLowUtilizationLocked(*it->second, /*front=*/!demote);
    if (lru_index_.find(bucket_id) != lru_index_.end()) return;

    if (demote) {
        // The master actively rejected this bucket, so put it back at the warm
        // end: PrepareEviction scans from the cold end, and reinserting there
        // would hand back the same rejected bucket on every subsequent round,
        // never letting the scan reach another candidate.
        lru_list_.push_front(bucket_id);
        lru_index_[bucket_id] = lru_list_.begin();
    } else {
        // The transaction was dropped without a verdict (destructor or move
        // assignment). Nothing judged the bucket, so restore its original cold
        // position and let the next round reconsider it.
        lru_list_.push_back(bucket_id);
        lru_index_[bucket_id] = std::prev(lru_list_.end());
    }
}

// === recovery ===

void ImmutableBucketAllocator::DiscardRecoveredDuplicate(BucketState& bucket,
                                                         BucketEntry& entry) {
    entry.state = BucketEntryState::TOMBSTONE;
    ++bucket.tombstones;
    bucket.meta_dirty = true;
    bucket.live_bytes -= std::min(bucket.live_bytes, entry.reserved_size);
}

std::optional<ImmutableBucketAllocator::RecoveredReplica>
ImmutableBucketAllocator::MakeRecoveredReplica(const std::string& key,
                                               int64_t bucket_id,
                                               const BucketEntry& entry) const {
    auto layout = RebuildBucketEntryLayout(entry.entry_offset, entry.value_size,
                                           alignment_);
    if (!layout) return std::nullopt;
    // Keep the generation so stale operations cannot address a reused extent.
    return RecoveredReplica{
        key, MakeBucketDescriptor(*layout, bucket_id, entry.generation)};
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::BuildRecoveredReplicas(
    ThreadPool& workers, const std::atomic<bool>& cancelled) {
    using EntryIterator = decltype(BucketState::entries)::iterator;
    struct ReplicaBatch {
        BucketPtr bucket;
        EntryIterator next;
        std::vector<RecoveredReplica> replicas;
    };

    const auto build_batch = [this, &cancelled](BucketPtr bucket,
                                                EntryIterator first) {
        ReplicaBatch batch{std::move(bucket), first, {}};
        if (cancelled.load(std::memory_order_acquire)) return batch;
        const auto end = batch.bucket->entries.end();
        batch.replicas.reserve(
            std::min(kRecoveryReplicaBatchSize, batch.bucket->entries.size()));
        for (size_t count = 0;
             count < kRecoveryReplicaBatchSize && batch.next != end;
             ++count, ++batch.next) {
            auto& [key, entry] = *batch.next;
            if (entry.state != BucketEntryState::COMMITTED) continue;
            if (!entry.recovery_winner) {
                DiscardRecoveredDuplicate(*batch.bucket, entry);
                continue;
            }
            if (auto replica =
                    MakeRecoveredReplica(key, batch.bucket->bucket_id, entry)) {
                batch.replicas.push_back(std::move(*replica));
            }
        }
        return batch;
    };

    std::deque<std::future<ReplicaBatch>> pending;
    const auto enqueue_batch = [&](BucketPtr bucket, EntryIterator first) {
        auto task = std::make_shared<std::packaged_task<ReplicaBatch()>>(
            [build_batch, bucket = std::move(bucket), first]() mutable {
                return build_batch(std::move(bucket), first);
            });
        pending.push_back(task->get_future());
        workers.enqueue([task] { (*task)(); });
    };
    auto next_bucket = buckets_.begin();
    const auto enqueue_next_bucket = [&] {
        if (next_bucket == buckets_.end()) return;
        const auto& bucket = (next_bucket++)->second;
        enqueue_batch(bucket, bucket->entries.begin());
    };
    const size_t batch_limit =
        std::min(workers.size(), kMaxRecoveryReplicaBatches);
    while (pending.size() < batch_limit && next_bucket != buckets_.end()) {
        enqueue_next_bucket();
    }

    // One batch per bucket keeps its entries single-writer. Release each
    // result before refilling its slot, including results queued on workers.
    while (!pending.empty()) {
        BucketPtr bucket;
        EntryIterator next;
        {
            auto batch = pending.front().get();
            pending.pop_front();
            if (cancelled.load(std::memory_order_acquire)) {
                return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
            bucket = std::move(batch.bucket);
            next = batch.next;
            for (auto& replica : batch.replicas) {
                recovered_replicas_.push_back(std::move(replica));
            }
        }
        if (next != bucket->entries.end()) {
            enqueue_batch(std::move(bucket), next);
        } else {
            enqueue_next_bucket();
        }
    }
    return {};
}

tl::expected<ImmutableBucketAllocator::RecoveryFiles, ErrorCode>
ImmutableBucketAllocator::ScanRecoveryFiles() {
    const auto started = std::chrono::steady_clock::now();
    struct stat root{};
    if (::stat(fsdir_.c_str(), &root) != 0 || !S_ISDIR(root.st_mode))
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    auto files = fs_adapter_->ListFiles(fsdir_);
    if (!files) {
        LOG(ERROR) << "Failed to list DFS bucket directory " << fsdir_
                   << ", error=" << files.error();
        return tl::make_unexpected(files.error());
    }
    RecoveryFiles result;
    result.root_device = static_cast<uint64_t>(root.st_dev);
    result.root_inode = static_cast<uint64_t>(root.st_ino);
    const std::string manifest_path = fsdir_ + "/" + kRetiredBucketsFile;
    auto manifest_size = fs_adapter_->GetFileSize(manifest_path);
    if (manifest_size) {
        std::string payload(*manifest_size, '\0');
        auto read = fs_adapter_->ReadFile(manifest_path, payload.data(),
                                          payload.size());
        if (!read) return tl::make_unexpected(read.error());
        if (*read != payload.size())
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        RecoveryRetirementManifest manifest;
        try {
            struct_pb::from_pb(manifest, payload);
        } catch (const std::bad_alloc&) {
            throw;
        } catch (...) {
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        if (manifest.bucket_ids.empty() ||
            ComputeMetadataChecksum(manifest) != manifest.checksum) {
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        for (const int64_t id : manifest.bucket_ids) {
            if (id < 0 || id > kMaxBucketId ||
                !result.retired_ids.insert(id).second) {
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            }
            result.max_id = std::max(result.max_id, id);
        }
        // A prior attempt may have renamed the manifest but failed to sync the
        // directory. Confirm durability before acting on it on this attempt.
        if (auto synced = fs_adapter_->SyncDirectory(fsdir_); !synced)
            return tl::make_unexpected(synced.error());
    } else if (manifest_size.error() != ErrorCode::FILE_NOT_FOUND ||
               std::find(files->begin(), files->end(), kRetiredBucketsFile) !=
                   files->end()) {
        return tl::make_unexpected(manifest_size.error());
    }
    for (const auto& name : *files) {
        if (auto id = ParseBucketFileName(name, kBucketMetaSuffix)) {
            result.meta_ids.push_back(*id);
            result.max_id = std::max(result.max_id, *id);
        } else if (auto data_id =
                       ParseBucketFileName(name, kBucketDataSuffix)) {
            result.data_ids.push_back(*data_id);
            result.max_id = std::max(result.max_id, *data_id);
        }
    }
    LOG(INFO) << "DFS bucket recovery probe, fsdir=" << fsdir_
              << ", meta_files=" << result.meta_ids.size()
              << ", data_files=" << result.data_ids.size() << ", elapsed_ms="
              << std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::steady_clock::now() - started)
                     .count();
    return result;
}

tl::expected<void, ErrorCode>
ImmutableBucketAllocator::PersistRecoveryRetirements(
    const std::unordered_set<int64_t>& retired_ids) {
    RecoveryRetirementManifest manifest;
    manifest.bucket_ids.assign(retired_ids.begin(), retired_ids.end());
    std::sort(manifest.bucket_ids.begin(), manifest.bucket_ids.end());
    manifest.checksum = ComputeMetadataChecksum(manifest);
    std::string payload;
    struct_pb::to_pb(manifest, payload);

    const std::string path = fsdir_ + "/" + kRetiredBucketsFile;
    const std::string temp_path = path + ".tmp";
    auto written = fs_adapter_->WriteFile(
        temp_path, std::span<const char>(payload.data(), payload.size()));
    if (!written) return tl::make_unexpected(written.error());
    if (*written != payload.size())
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    if (auto synced = fs_adapter_->SyncFile(temp_path); !synced) return synced;
    if (auto renamed = fs_adapter_->RenameFile(temp_path, path); !renamed)
        return renamed;
    return fs_adapter_->SyncDirectory(fsdir_);
}

tl::expected<void, ErrorCode> ImmutableBucketAllocator::RecoverFromDisk(
    RecoveryFiles files, bool recover_metadata,
    const std::atomic<bool>& cancelled,
    std::chrono::steady_clock::duration& winner_table_release_time) {
    using Clock = std::chrono::steady_clock;
    const auto started = Clock::now();
    auto& meta_ids = files.meta_ids;
    const auto& data_ids = files.data_ids;
    const int64_t max_seen_id = files.max_id;
    auto& retired_ids = files.retired_ids;
    const auto same_root = [&] {
        struct stat current{};
        return ::stat(fsdir_.c_str(), &current) == 0 &&
               static_cast<uint64_t>(current.st_dev) == files.root_device &&
               static_cast<uint64_t>(current.st_ino) == files.root_inode;
    };
    if (!same_root()) return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    std::unordered_set<int64_t> pending_retired;
    for (const int64_t id : meta_ids) {
        if (retired_ids.contains(id)) pending_retired.insert(id);
    }
    for (const int64_t id : data_ids) {
        if (retired_ids.contains(id)) pending_retired.insert(id);
    }
    if (!recover_metadata) {
        // Recovery is disabled: the files found above are invisible to this
        // process's allocation and eviction state, so nothing would ever
        // reclaim them and they would keep occupying the DFS directory. Record
        // the id sequence, then delete exactly the scanned ids off the startup
        // path so a large legacy directory does not stall initialization.
        next_bucket_id_ = std::max(next_bucket_id_, max_seen_id + 1);
        std::unordered_set<int64_t> legacy_ids(meta_ids.begin(), meta_ids.end());
        legacy_ids.insert(data_ids.begin(), data_ids.end());
        std::vector<int64_t> sweep(legacy_ids.begin(), legacy_ids.end());
        {
            std::lock_guard lock(mutex_);
            recovery_isolated_bucket_ids_ = std::move(retired_ids);
            pending_retired_bucket_ids_ = std::move(pending_retired);
        }
        const char* cleanup_reason = bucket_recovery_enabled_
                                         ? "found no bucket metadata"
                                         : "is disabled";
        if (sweep.empty()) {
            LOG(INFO) << "DFS bucket recovery " << cleanup_reason
                      << "; no bucket files to delete, next_bucket_id="
                      << next_bucket_id_;
            return {};
        }
        LOG(INFO) << "DFS bucket recovery " << cleanup_reason << "; deleting "
                  << sweep.size()
                  << " bucket(s) in the background, next_bucket_id="
                  << next_bucket_id_;
        try {
            // `sweep` is passed by value so the catch block below can still
            // reclaim the files if the worker thread cannot be started.
            legacy_cleanup_worker_ = std::thread(
                &ImmutableBucketAllocator::LegacyCleanupWorker, this, sweep);
        } catch (const std::system_error& e) {
            LOG(WARNING) << "Failed to start DFS legacy bucket cleanup worker: "
                         << e.what() << ", deleting synchronously";
            for (const int64_t bucket_id : sweep) {
                if (!ReclaimRecoveryBucket(bucket_id))
                    QueueRecoveryCleanup(bucket_id);
            }
        }
        return {};
    }
    std::erase_if(meta_ids, [&retired_ids](int64_t id) {
        return retired_ids.contains(id);
    });
    std::sort(meta_ids.begin(), meta_ids.end());

    uint64_t max_generation = 0;
    // Buckets with confirmed invalid metadata or missing data are reclaimed
    // after the scan. Buckets with inconclusive I/O errors are kept intact.
    std::unordered_set<int64_t> discarded_ids;
    struct RecoveryWinner {
        uint64_t generation = 0;
        int64_t bucket_id = -1;
        uint64_t entry_offset = 0;

        auto Order() const {
            return std::tie(generation, bucket_id, entry_offset);
        }
    };
    // Build the final index privately until recovery can publish it. Only
    // the fallback needs owning keys for buckets that cannot supply replicas.
    decltype(key_index_) index;
    std::optional<std::unordered_map<std::string, RecoveryWinner>> fallback;
    const auto start_fallback = [&] {
        if (fallback) return true;
        const size_t winner_count = index.size();
        // The winner marks can seed the fallback without keeping both tables.
        decltype(index){}.swap(index);
        auto& winners = fallback.emplace();
        winners.reserve(winner_count);
        for (const auto& [id, bucket] : buckets_) {
            if (cancelled.load(std::memory_order_acquire)) return false;
            for (const auto& [key, entry] : bucket->entries) {
                if (entry.recovery_winner) {
                    winners.try_emplace(key,
                                        RecoveryWinner{entry.generation, id,
                                                       entry.entry_offset});
                }
            }
        }
        return true;
    };
    const auto prefer_candidate = [](const std::string& key,
                                     const RecoveryWinner& current,
                                     const RecoveryWinner& candidate) {
        if (candidate.Order() > current.Order()) {
            LOG(WARNING) << "DFS key " << key << " found in buckets "
                         << current.bucket_id << " and " << candidate.bucket_id
                         << "; keeping the greater generation/location tuple";
            return true;
        }
        LOG(WARNING) << "DFS key " << key << " in bucket "
                     << candidate.bucket_id << " is superseded by bucket "
                     << current.bucket_id;
        return false;
    };
    const auto merge_bucket = [&](BucketState& bucket) {
        const auto id = bucket.bucket_id;
        if (fallback) {
            for (const auto& [key, entry] : bucket.entries) {
                if (entry.state != BucketEntryState::COMMITTED) continue;
                const RecoveryWinner candidate{entry.generation, id,
                                               entry.entry_offset};
                auto [winner, inserted] = fallback->try_emplace(key, candidate);
                if (!inserted &&
                    prefer_candidate(key, winner->second, candidate)) {
                    winner->second = candidate;
                }
            }
            return;
        }

        for (auto& [key, entry] : bucket.entries) {
            if (entry.state != BucketEntryState::COMMITTED) continue;
            auto [winner, inserted] =
                index.try_emplace(std::string_view(key), id);
            if (inserted) {
                entry.recovery_winner = true;
                continue;
            }
            const auto old_id = winner->second;
            auto& previous = buckets_.at(old_id)->entries.at(key);
            if (!prefer_candidate(
                    key, {previous.generation, old_id, previous.entry_offset},
                    {entry.generation, id, entry.entry_offset})) {
                continue;
            }
            // Defer tombstoning until final selection. If a later unreadable
            // copy wins, all older copies must be persisted before retirement.
            previous.recovery_winner = false;
            entry.recovery_winner = true;
            // Move both the bucket ID and the borrowed key to the winner.
            // The old bucket can be evicted once the allocator goes live.
            auto node = index.extract(winner);
            node.key() = std::string_view(key);
            node.mapped() = id;
            index.insert(std::move(node));
        }
    };

    struct ReadResult {
        PersistedBucketMetadata snapshot;
        std::optional<size_t> data_size;
        size_t meta_size = 0;
        ErrorCode data_stat_error = ErrorCode::OK;
        bool valid = false;
    };
    struct ReadFailure {
        ErrorCode error;
        const char* operation;
    };
    using RecoveryRead = tl::expected<ReadResult, ReadFailure>;
    const auto read_bucket_once = [this,
                                   &cancelled](int64_t id) -> RecoveryRead {
        if (cancelled.load(std::memory_order_acquire)) {
            return tl::make_unexpected(
                ReadFailure{ErrorCode::DFS_SERVICE_UNAVAILABLE, nullptr});
        }
        ReadResult result;
        const std::string path = BucketMetaPath(id);
        auto size = fs_adapter_->GetFileSize(path);
        if (!size) {
            return tl::make_unexpected(ReadFailure{size.error(), "meta_stat"});
        }
        if (*size == 0) return result;
        std::string payload(*size, '\0');
        auto read = fs_adapter_->ReadFile(path, payload.data(), payload.size());
        if (!read) {
            return tl::make_unexpected(ReadFailure{read.error(), "meta_read"});
        }
        if (*read != payload.size()) {
            return tl::make_unexpected(
                ReadFailure{ErrorCode::FILE_READ_FAIL, "meta_short_read"});
        }
        result.meta_size = payload.size();
        try {
            struct_pb::from_pb(result.snapshot, payload);
        } catch (const std::bad_alloc&) {
            throw;
        } catch (...) {
            return result;
        }
        result.valid = result.snapshot.version == kBucketMetadataVersion &&
                       result.snapshot.bucket_id == id &&
                       ComputeMetadataChecksum(result.snapshot) ==
                           result.snapshot.checksum;
        if (result.valid && result.snapshot.alignment == alignment_ &&
            result.snapshot.capacity > 0 &&
            result.snapshot.capacity <= bucket_capacity_ &&
            result.snapshot.append_offset <= result.snapshot.capacity &&
            !result.snapshot.evicting) {
            auto data_size = fs_adapter_->GetFileSize(BucketDataPath(id));
            if (data_size) {
                result.data_size = *data_size;
            } else if (data_size.error() != ErrorCode::FILE_NOT_FOUND) {
                result.data_stat_error = data_size.error();
            }
        }
        return result;
    };

    const auto read_bucket = [&](int64_t id) -> RecoveryRead {
        auto read = read_bucket_once(id);
        for (const auto delay :
             {std::chrono::milliseconds(50), std::chrono::milliseconds(200)}) {
            if (cancelled.load(std::memory_order_acquire) ||
                (read && read->data_stat_error == ErrorCode::OK)) {
                break;
            }
            std::this_thread::sleep_for(delay);
            auto retry = read_bucket_once(id);
            // A later metadata error must not erase a validated generation
            // from duplicate-key selection.
            if ((retry && retry->valid) || !read || !read->valid) {
                read = std::move(retry);
            }
        }
        return read;
    };

    struct RebuiltBucket {
        BucketPtr bucket;
        uint64_t next_generation = 0;
        size_t committed_entries = 0;
        size_t meta_size = 0;
        ErrorCode data_stat_error = ErrorCode::OK;
        bool discard_files = true;
    };
    const auto rebuild_bucket = [this](int64_t bucket_id, ReadResult& read) {
        RebuiltBucket rebuilt;
        rebuilt.meta_size = read.meta_size;
        rebuilt.data_stat_error = read.data_stat_error;
        const bool data_stat_failed = read.data_stat_error != ErrorCode::OK;
        auto& snapshot = read.snapshot;
        if (!read.valid) {
            LOG(ERROR)
                << "Discarding DFS bucket " << bucket_id
                << ": no valid metadata snapshot, so none of its data can"
                   " be proven correct";
            return rebuilt;
        }

        if (snapshot.alignment != alignment_) {
            LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                       << ": metadata alignment " << snapshot.alignment
                       << " does not match configured " << alignment_
                       << ", so entry offsets cannot be recomputed";
            return rebuilt;
        }
        if (snapshot.capacity == 0 || snapshot.capacity > bucket_capacity_) {
            LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                       << ": metadata capacity " << snapshot.capacity
                       << " is incompatible with configured "
                       << bucket_capacity_;
            return rebuilt;
        }
        if (snapshot.append_offset > snapshot.capacity) {
            LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                       << ": append_offset " << snapshot.append_offset
                       << " exceeds capacity " << snapshot.capacity;
            return rebuilt;
        }
        if (snapshot.evicting) {
            // The marker says the data file was being deleted; finish the job
            // rather than exposing entries whose data may already be gone.
            LOG(INFO) << "Completing interrupted eviction of DFS bucket "
                      << bucket_id;
            return rebuilt;
        }

        if (!read.data_size && !data_stat_failed) {
            LOG(WARNING) << "Discarding DFS bucket " << bucket_id
                         << ": data file is missing";
            return rebuilt;
        }
        // A stat error is handled through the coordinator's retirement path.
        rebuilt.discard_files = !data_stat_failed;
        auto bucket = std::make_shared<BucketState>();
        bucket->bucket_id = bucket_id;
        bucket->capacity = snapshot.capacity;
        bucket->sealed = true;

        for (auto& persisted : snapshot.entries) {
            rebuilt.next_generation =
                std::max(rebuilt.next_generation, persisted.generation + 1);
            if (!IsKnownEntryState(persisted.state)) {
                LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                           << ": entry for key " << persisted.key
                           << " has unknown state " << persisted.state;
                return rebuilt;
            }
            if (persisted.key.empty() ||
                persisted.key_size != persisted.key.size()) {
                LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                           << ": entry key size mismatch";
                return rebuilt;
            }
            auto layout = RebuildBucketEntryLayout(
                persisted.entry_offset, persisted.value_size, alignment_);
            if (!layout || layout->aligned_size != persisted.reserved_size ||
                layout->end() > snapshot.capacity) {
                LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                           << ": entry for key " << persisted.key
                           << " has an out-of-range or inconsistent layout";
                return rebuilt;
            }

            BucketEntry entry;
            entry.entry_offset = persisted.entry_offset;
            entry.key_size = persisted.key_size;
            entry.value_size = persisted.value_size;
            entry.reserved_size = persisted.reserved_size;
            entry.generation = persisted.generation;
            entry.state = static_cast<BucketEntryState>(persisted.state);

            // Keep the space reserved even for dead entries: the offsets of
            // later entries depend on it.
            bucket->append_offset =
                std::max(bucket->append_offset, layout->end());
            bucket->entries.insert_or_assign(std::move(persisted.key), entry);
            if (entry.state == BucketEntryState::PENDING) {
                ++bucket->pending_entries;
            }
        }
        // The persisted append_offset is authoritative when it is at least as
        // large as what the entries imply (it also covers rolled-back space).
        bucket->append_offset =
            std::max(bucket->append_offset, snapshot.append_offset);

        if (bucket->append_offset > bucket->capacity) {
            LOG(ERROR) << "Discarding DFS bucket " << bucket_id
                       << ": persisted append_offset " << bucket->append_offset
                       << " exceeds capacity " << bucket->capacity;
            return rebuilt;
        }

        // Settle the final state of every entry. A PENDING entry's data was
        // never confirmed durable, so it must not come back as readable; only
        // COMMITTED entries survive.
        // An unreadable data file cannot supply a replica, but its validated
        // metadata still prevents an older committed copy from being revived.
        for (auto& [key, entry] : bucket->entries) {
            if (entry.state == BucketEntryState::COMMITTED) {
                if (data_stat_failed) continue;
                auto layout = RebuildBucketEntryLayout(
                    entry.entry_offset, entry.value_size, alignment_);
                if (!layout || layout->end() > *read.data_size) {
                    LOG(ERROR) << "Dropping committed DFS entry for key " << key
                               << " in bucket " << bucket_id
                               << ": it extends past the data file end";
                    entry.state = BucketEntryState::TOMBSTONE;
                    ++bucket->tombstones;
                    bucket->meta_dirty = true;
                    continue;
                }
                bucket->live_bytes += entry.reserved_size;
                ++rebuilt.committed_entries;
                continue;
            }
            ++bucket->tombstones;
            if (entry.state == BucketEntryState::PENDING) {
                --bucket->pending_entries;
                entry.state = BucketEntryState::TOMBSTONE;
                bucket->meta_dirty = true;
            }
        }

        rebuilt.bucket = std::move(bucket);
        rebuilt.discard_files = false;
        return rebuilt;
    };

    struct TimedRecoveryRead {
        tl::expected<RebuiltBucket, ReadFailure> rebuilt;
        Clock::time_point read_started;
        Clock::time_point read_finished;
        Clock::duration rebuild_time{};
    };
    std::deque<std::future<TimedRecoveryRead>> pending;
    const size_t worker_count =
        std::min(bucket_recovery_read_threads_, meta_ids.size());
    // Bound outstanding buckets by the worker count. Consume rebuilt buckets
    // in ID order even when workers finish out of order.
    ThreadPool workers(worker_count);
    const auto enqueue = [&](size_t index) {
        auto task = std::make_shared<std::packaged_task<TimedRecoveryRead()>>(
            [&, id = meta_ids[index]]() -> TimedRecoveryRead {
                const auto read_started = Clock::now();
                auto read = read_bucket(id);
                const auto read_finished = Clock::now();
                if (!read) {
                    return {tl::make_unexpected(read.error()),
                            read_started,
                            read_finished,
                            {}};
                }
                if (cancelled.load(std::memory_order_acquire)) {
                    return {tl::make_unexpected(ReadFailure{
                                ErrorCode::DFS_SERVICE_UNAVAILABLE, nullptr}),
                            read_started,
                            read_finished,
                            {}};
                }
                auto rebuilt = rebuild_bucket(id, *read);
                return {std::move(rebuilt), read_started, read_finished,
                        Clock::now() - read_finished};
            });
        pending.push_back(task->get_future());
        workers.enqueue([task] { (*task)(); });
    };
    buckets_.reserve(meta_ids.size());
    const auto read_merge_started = Clock::now();
    for (size_t i = 0; i < worker_count; ++i) enqueue(i);

    ErrorCode first_read_error = ErrorCode::OK;
    std::unordered_set<int64_t> newly_retired;
    const auto isolate = [&](int64_t id, const char* operation,
                             ErrorCode error) {
        newly_retired.insert(id);
        if (first_read_error == ErrorCode::OK) first_read_error = error;
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS bucket recovery I/O failed, fsdir=" << fsdir_
                       << ", bucket_id=" << id << ", operation=" << operation
                       << ", error=" << error << ", suppressed=" << *suppressed;
        }
    };

    auto first_read_started = Clock::time_point::max();
    auto last_read_finished = Clock::time_point::min();
    Clock::duration read_wait{};
    // Sum per-bucket work across workers; individual rebuilds can overlap.
    Clock::duration bucket_rebuild_worker_time{};
    Clock::duration dedup_time{};
    const auto merge_started = Clock::now();
    const auto take_result = [&] {
        const auto wait_started = Clock::now();
        auto result = pending.front().get();
        read_wait += Clock::now() - wait_started;
        bucket_rebuild_worker_time += result.rebuild_time;
        first_read_started = std::min(first_read_started, result.read_started);
        last_read_finished = std::max(last_read_finished, result.read_finished);
        pending.pop_front();
        return result;
    };

    const size_t sample_count =
        std::min(worker_count, kRecoveryIndexSampleBuckets);
    std::vector<TimedRecoveryRead> samples;
    samples.reserve(sample_count);
    double sampled_entries = 0;
    double sampled_meta_bytes = 0;
    bool sample_has_io_errors = false;
    // Sample the first scheduled buckets, rather than the fastest completions.
    // Refill their worker slots only as the coordinator processes the sample.
    for (size_t i = 0; i < sample_count; ++i) {
        auto sample = take_result();
        if (cancelled.load(std::memory_order_acquire)) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        const auto& result = sample.rebuilt;
        if (!result || result->data_stat_error != ErrorCode::OK) {
            sample_has_io_errors = true;
        } else {
            sampled_entries += static_cast<double>(result->committed_entries);
            sampled_meta_bytes += static_cast<double>(result->meta_size);
        }
        samples.push_back(std::move(sample));
    }

    size_t index_reserve_entries = 0;
    size_t index_reserved_buckets = 0;
    Clock::duration index_reserve_time{};
    if (!sample_has_io_errors && sampled_entries > 0) {
        // Reuse the lengths of the sampled payloads. The remaining lengths
        // are capacity hints; readers still stat each file before reading it.
        std::optional<double> total_meta_bytes = sampled_meta_bytes;
        for (size_t i = sample_count; i < meta_ids.size(); ++i) {
            if (cancelled.load(std::memory_order_acquire)) {
                return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
            const auto size =
                fs_adapter_->GetFileSize(BucketMetaPath(meta_ids[i]));
            if (!size) {
                total_meta_bytes.reset();
                break;
            }
            *total_meta_bytes += static_cast<double>(*size);
        }
        const double estimated_entries =
            total_meta_bytes && sampled_meta_bytes > 0
                ? sampled_entries * (*total_meta_bytes / sampled_meta_bytes)
                : sampled_entries / sample_count * meta_ids.size();
        const double estimate =
            std::ceil(estimated_entries * kRecoveryIndexReserveHeadroom);
        const size_t limit =
            std::min(kMaxRecoveryIndexReserve, index.max_size());
        const size_t target =
            static_cast<size_t>(std::min(estimate, static_cast<double>(limit)));
        const auto reserve_started = Clock::now();
        try {
            index.reserve(target);
            index_reserve_entries = target;
            index_reserved_buckets = index.bucket_count();
        } catch (const std::bad_alloc&) {
            LOG(WARNING) << "DFS recovery index reserve failed, target="
                         << target;
        }
        index_reserve_time = Clock::now() - reserve_started;
    }

    for (size_t i = 0; i < meta_ids.size(); ++i) {
        const int64_t bucket_id = meta_ids[i];
        auto completed =
            i < sample_count ? std::move(samples[i]) : take_result();
        if (cancelled.load(std::memory_order_acquire)) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (i + worker_count < meta_ids.size()) enqueue(i + worker_count);
        auto& result = completed.rebuilt;
        if (!result) {
            const auto& failure = result.error();
            if (!failure.operation) return tl::make_unexpected(failure.error);
            isolate(bucket_id, failure.operation, failure.error);
            if (!start_fallback()) {
                return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
            continue;
        }

        const bool data_stat_failed = result->data_stat_error != ErrorCode::OK;
        if (data_stat_failed) {
            isolate(bucket_id, "data_stat", result->data_stat_error);
        }
        max_generation = std::max(max_generation, result->next_generation);
        if (result->discard_files) discarded_ids.insert(bucket_id);
        auto& bucket = result->bucket;
        if (!bucket) continue;
        bucket->last_access_ns = CurrentTimeNs();

        const auto dedup_started = Clock::now();
        bool retained = false;
        if (!data_stat_failed) {
            total_used_bytes_ += bucket->append_offset;
            retained = buckets_.try_emplace(bucket_id, bucket).second;
        }
        if (!retained && !start_fallback()) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        merge_bucket(*bucket);
        dedup_time += Clock::now() - dedup_started;
    }
    // The coordinator's merge time excludes waiting for reads and rebuilds.
    const auto bucket_merge_time = Clock::now() - merge_started - read_wait;

    if (!newly_retired.empty()) {
        char root_marker[sizeof(kDfsRootMarkerPayload)] = {};
        auto read = fs_adapter_->ReadFile(fsdir_ + "/" + kDfsRootMarkerFileName,
                                          root_marker, sizeof(root_marker));
        const bool root_readable =
            read && *read == sizeof(kDfsRootMarkerPayload) - 1 &&
            std::memcmp(root_marker, kDfsRootMarkerPayload, *read) == 0;
        const bool root_unchanged = same_root();
        const bool widespread_failure =
            newly_retired.size() >= 2 &&
            newly_retired.size() >= meta_ids.size() - newly_retired.size();
        if (!root_readable || !root_unchanged || widespread_failure) {
            LOG(WARNING) << "DFS bucket recovery will retry the directory, "
                         << "fsdir=" << fsdir_
                         << ", failed_buckets=" << newly_retired.size()
                         << ", scanned_buckets=" << meta_ids.size()
                         << ", same_root=" << root_unchanged
                         << ", root_readable=" << root_readable;
            return tl::make_unexpected(first_read_error);
        }
    }

    // Drop losing entries and produce the descriptors used by Master.
    const auto index_started = Clock::now();
    std::unordered_set<int64_t> persist_before_retirement;
    if (fallback) index.reserve(fallback->size());
    recovered_replicas_.reserve(fallback ? fallback->size() : index.size());
    if (!fallback && worker_count > 1 && buckets_.size() > 1) {
        if (auto built = BuildRecoveredReplicas(workers, cancelled); !built) {
            return built;
        }
    } else {
        for (auto& [bucket_id, bucket] : buckets_) {
            if (cancelled.load(std::memory_order_acquire)) {
                return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
            for (auto& [key, entry] : bucket->entries) {
                if (entry.state != BucketEntryState::COMMITTED) continue;
                if (fallback) {
                    const auto winner = fallback->find(key);
                    if (winner == fallback->end() ||
                        winner->second.bucket_id != bucket_id ||
                        winner->second.entry_offset != entry.entry_offset) {
                        if (winner != fallback->end() &&
                            newly_retired.contains(winner->second.bucket_id)) {
                            persist_before_retirement.insert(bucket_id);
                        }
                        DiscardRecoveredDuplicate(*bucket, entry);
                        continue;
                    }
                    index.insert_or_assign(std::string_view(key), bucket_id);
                } else if (!entry.recovery_winner) {
                    DiscardRecoveredDuplicate(*bucket, entry);
                    continue;
                }
                if (auto replica =
                        MakeRecoveredReplica(key, bucket_id, entry)) {
                    recovered_replicas_.push_back(std::move(*replica));
                }
            }
        }
    }
    const auto read_merge_finished = Clock::now();
    const auto index_build_time = read_merge_finished - index_started;

    // A data file with no `.meta` at all is the signature of a crash while the
    // bucket was still active: its metadata only lived in memory, so nothing
    // can ever address the data again. Reclaim it. Skip buckets handled in
    // the discarded pass and any isolated bucket whose files we are retaining.
    if (cancelled.load(std::memory_order_acquire)) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (!same_root()) return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    if (!newly_retired.empty()) {
        // Persist older losers before retiring a known newer copy. A restart
        // after the retirement commit must not recover those older copies.
        for (const int64_t id : persist_before_retirement) {
            auto& bucket = *buckets_.at(id);
            auto persisted = PersistMetadata(SnapshotLocked(bucket));
            if (!persisted) return persisted;
            bucket.meta_dirty = false;
        }
        if (cancelled.load(std::memory_order_acquire)) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (!same_root()) return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        retired_ids.insert(newly_retired.begin(), newly_retired.end());
        if (auto persisted = PersistRecoveryRetirements(retired_ids);
            !persisted)
            return persisted;
        std::vector<int64_t> ids(newly_retired.begin(), newly_retired.end());
        std::sort(ids.begin(), ids.end());
        std::ostringstream retired_log;
        for (const int64_t id : ids) retired_log << ' ' << id;
        LOG(WARNING) << "DFS bucket recovery retired buckets, fsdir=" << fsdir_
                     << ", bucket_ids=" << retired_log.str();
        MasterMetricManager::instance().add_dfs_bucket_recovery_isolated(
            newly_retired.size());
        pending_retired.insert(newly_retired.begin(), newly_retired.end());
    }
    {
        std::lock_guard lock(mutex_);
        recovery_isolated_bucket_ids_ = retired_ids;
        pending_retired_bucket_ids_ = pending_retired;
        UpdateBucketPoolMetricsLocked();
    }
    for (const int64_t id : pending_retired) {
        if (cancelled.load(std::memory_order_acquire)) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (!ReclaimRecoveryBucket(id)) QueueRecoveryCleanup(id);
    }
    for (const int64_t id : discarded_ids) {
        if (retired_ids.contains(id)) continue;
        if (cancelled.load(std::memory_order_acquire)) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (!DeleteBucketFiles(id)) QueueRecoveryCleanup(id);
    }
    for (const int64_t data_id : data_ids) {
        if (cancelled.load(std::memory_order_acquire)) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        if (buckets_.count(data_id) > 0) continue;
        if (discarded_ids.count(data_id) > 0) continue;
        if (retired_ids.contains(data_id)) continue;
        LOG(WARNING) << "Removing orphaned DFS bucket data file for bucket_id="
                     << data_id << " (no metadata, lost on an unclean restart)";
        if (!DeleteBucketFiles(data_id)) QueueRecoveryCleanup(data_id);
    }

    next_bucket_id_ = std::max(next_bucket_id_, max_seen_id + 1);
    next_generation_ =
        std::max(next_generation_, std::max<uint64_t>(1, max_generation));

    // Every recovered bucket is sealed, so none of them is resumed: the next
    // allocation opens a fresh bucket. This is what keeps a sealed bucket's
    // `.meta` final, written once when the bucket stopped growing. The cost is
    // the unused tail of the bucket that was active before the restart.
    active_bucket_id_ = -1;

    // Seed the LRU newest-first so recovered buckets have a defined order.
    std::vector<int64_t> ordered;
    ordered.reserve(buckets_.size());
    for (const auto& [bucket_id, bucket] : buckets_) {
        (void)bucket;
        ordered.push_back(bucket_id);
    }
    std::sort(ordered.begin(), ordered.end());
    for (const int64_t bucket_id : ordered) {
        lru_list_.push_front(bucket_id);
        lru_index_[bucket_id] = lru_list_.begin();
        TrackLowUtilizationLocked(*buckets_.at(bucket_id));
    }

    const auto read_parse_time = meta_ids.empty()
                                     ? Clock::duration::zero()
                                     : last_read_finished - first_read_started;
    const auto duration_ms = [](Clock::duration duration) {
        return std::chrono::duration_cast<std::chrono::milliseconds>(duration)
            .count();
    };
    const bool index_grew_after_reserve =
        !fallback && index_reserved_buckets != 0 &&
        index.bucket_count() != index_reserved_buckets;
    Clock::time_point merged_at;
    {
        std::lock_guard lock(mutex_);
        key_index_.swap(index);
        if (!fallback && !recovered_replicas_.empty()) {
            recovered_replicas_state_version_ =
                recovered_replica_state_version_.load(
                    std::memory_order_relaxed);
        }
        PublishBucketIdSnapshotLocked();
        merged_at = Clock::now();
        recovery_merged_at_ = merged_at;
    }
    LOG(INFO) << "DFS bucket recovery merged, fsdir=" << fsdir_
              << ", workers=" << worker_count << ", buckets=" << buckets_.size()
              << ", replicas=" << recovered_replicas_.size()
              << ", retired_buckets=" << newly_retired.size()
              << ", read_parse_ms=" << duration_ms(read_parse_time)
              << ", merge_parse_ms="
              << duration_ms(bucket_merge_time + index_build_time)
              << ", read_merge_ms="
              << duration_ms(read_merge_finished - read_merge_started)
              << ", elapsed_ms=" << duration_ms(merged_at - started)
              << ", bucket_rebuild_worker_ms="
              << duration_ms(bucket_rebuild_worker_time)
              << ", dedup_ms=" << duration_ms(dedup_time)
              << ", index_build_ms=" << duration_ms(index_build_time)
              << ", index_reserve_entries=" << index_reserve_entries
              << ", index_reserve_ms=" << duration_ms(index_reserve_time)
              << ", index_grew_after_reserve=" << index_grew_after_reserve
              << ", winner_table_fallback=" << fallback.has_value();
    if (fallback) {
        const auto release_started = Clock::now();
        fallback.reset();
        winner_table_release_time = Clock::now() - release_started;
    }
    return {};
}

}  // namespace mooncake
