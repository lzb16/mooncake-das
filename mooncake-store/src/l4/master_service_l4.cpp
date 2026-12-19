#include "master_service.h"
#include "master_metric_manager.h"
#include "ext/dfe_loader.h"
#include "environ.h"
#include "config/distributed_storage_config.h"
#include "random.h"
#include "thread_pool.h"
#include "storage/distributed/dfs_io_timeout.h"
#include "storage/distributed/dfs_log_limiter.h"
#include "storage/distributed/dfs_mount_health.h"
#include "storage/distributed/dfs_filesystem.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/dfs_read_probe.h"
#include "storage/distributed/dfs_probe_gc.h"
#include "storage/distributed/immutable_bucket_allocator.h"
#include "storage/distributed/shard_allocator.h"
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <fstream>
#include <numeric>
#include <sstream>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <xxhash.h>

namespace mooncake {

thread_local std::string MasterService::dfs_last_tuning_error_;

namespace {

class DfsIdentityRootFd {
   public:
    explicit DfsIdentityRootFd(const std::string& root)
        : fd_(::open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)) {}
    ~DfsIdentityRootFd() {
        if (fd_ >= 0) ::close(fd_);
    }
    DfsIdentityRootFd(const DfsIdentityRootFd&) = delete;
    DfsIdentityRootFd& operator=(const DfsIdentityRootFd&) = delete;
    int get() const { return fd_; }

   private:
    int fd_;
};

// Identity publication must still target the mount that was validated by fd.
// This also detects bind mounts whose device numbers and filesystem types match.
bool DfsRootMountMatches(const std::string& root, int root_fd) {
    const auto pinned = ReadDfsMountInfo(root_fd);
    const DfsIdentityRootFd current(root);
    if (pinned.mount_id.empty() || current.get() < 0) return false;
    const auto resolved = ReadDfsMountInfo(current.get());
    return pinned.mount_id == resolved.mount_id;
}

enum class DfsRootFileStatus {
    kMatch,
    kMissing,
    kInvalid,
    kIoError,
};

DfsRootFileStatus ReadExpectedDfsRootFile(const std::string& path,
                                          std::string_view expected,
                                          int root_fd = AT_FDCWD) {
    const int fd =
        ::openat(root_fd, path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        return errno == ENOENT ? DfsRootFileStatus::kMissing
                              : DfsRootFileStatus::kIoError;
    }

    struct stat st {};
    if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) ||
        static_cast<uint64_t>(st.st_size) != expected.size()) {
        (void)::close(fd);
        return DfsRootFileStatus::kIoError;
    }
    std::string contents(expected.size(), '\0');
    size_t offset = 0;
    while (offset < contents.size()) {
        const ssize_t count =
            ::read(fd, contents.data() + offset, contents.size() - offset);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) {
            (void)::close(fd);
            return DfsRootFileStatus::kIoError;
        }
        offset += static_cast<size_t>(count);
    }
    if (::close(fd) != 0) return DfsRootFileStatus::kIoError;
    return std::string_view(contents) == expected ? DfsRootFileStatus::kMatch
                                                   : DfsRootFileStatus::kInvalid;
}

bool ReadDfsRootIdentity(const std::string& marker_path,
                         const std::string& cluster_id, std::string& identity,
                         bool& missing, int root_fd) {
    missing = false;
    const int fd = ::openat(root_fd, marker_path.c_str(),
                            O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        missing = errno == ENOENT;
        return false;
    }

    struct stat st {};
    bool valid = ::fstat(fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_size > 0 &&
                 static_cast<uint64_t>(st.st_size) <= kMaxDfsRootIdentitySize;
    std::string contents;
    if (valid) {
        contents.resize(static_cast<size_t>(st.st_size));
        size_t offset = 0;
        while (offset < contents.size()) {
            const ssize_t count =
                ::read(fd, contents.data() + offset, contents.size() - offset);
            if (count < 0 && errno == EINTR) continue;
            if (count <= 0) {
                valid = false;
                break;
            }
            offset += static_cast<size_t>(count);
        }
    }
    const int close_result = ::close(fd);
    if (close_result != 0 || !valid ||
        !ParseDfsRootIdentity(contents, cluster_id, identity)) {
        identity.clear();
        return false;
    }
    return true;
}

bool SyncDfsRootDirectory(const std::string& root, int root_fd = AT_FDCWD) {
    if (root_fd != AT_FDCWD) {
        return ::fsync(root_fd) == 0 || errno == EINVAL || errno == EOPNOTSUPP;
    }
    const int fd = ::open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        return errno == EINVAL || errno == EOPNOTSUPP;
    }
    const int result = ::fsync(fd);
    const int saved_errno = errno;
    ::close(fd);
    return result == 0 || saved_errno == EINVAL ||
           saved_errno == EOPNOTSUPP;
}

bool EnsureDfsProbeDirectory(const std::string& root,
                             std::string_view directory_name) {
    const std::string path = root + "/" + std::string(directory_name);
    struct stat st {};
    if (::lstat(path.c_str(), &st) == 0) return S_ISDIR(st.st_mode);
    if (errno != ENOENT) return false;

    if (::mkdir(path.c_str(), 0755) != 0) {
        if (errno != EEXIST || ::lstat(path.c_str(), &st) != 0 ||
            !S_ISDIR(st.st_mode)) {
            return false;
        }
    }
    return SyncDfsRootDirectory(root);
}

bool WriteAll(int fd, const std::string& contents) {
    size_t offset = 0;
    while (offset < contents.size()) {
        const ssize_t count =
            ::write(fd, contents.data() + offset, contents.size() - offset);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) return false;
        offset += static_cast<size_t>(count);
    }
    return ::fsync(fd) == 0;
}

bool PublishExpectedDfsRootFile(const std::string& root,
                                const std::string& path,
                                const std::string& contents,
                                int root_fd = AT_FDCWD) {
    const UUID suffix = generate_uuid();
    const std::string temp_path =
        path + "." + std::to_string(::getpid()) + "." +
        UuidToString(suffix) + ".tmp";
    const int temp_fd =
        ::openat(root_fd, temp_path.c_str(),
                 O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (temp_fd < 0) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to create DFS root temp file " << temp_path
                       << ": " << std::strerror(errno)
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }

    const bool temp_written = WriteAll(temp_fd, contents);
    const int close_result = ::close(temp_fd);
    if (!temp_written || close_result != 0) {
        const int saved_errno = errno;
        ::unlinkat(root_fd, temp_path.c_str(), 0);
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to write DFS root temp file " << temp_path
                       << ": " << std::strerror(saved_errno)
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }

    const int publish_result =
        ::linkat(root_fd, temp_path.c_str(), root_fd, path.c_str(), 0);
    const int publish_errno = errno;
    if (publish_result == 0 || publish_errno == EEXIST) {
        (void)::unlinkat(root_fd, temp_path.c_str(), 0);
    }
    if (publish_result != 0 && publish_errno != EEXIST) {
        ::unlinkat(root_fd, temp_path.c_str(), 0);
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to publish DFS root file " << path << ": "
                       << std::strerror(publish_errno)
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }

    // EEXIST means another writer won the race, not that it published the
    // expected bytes. Re-read in both cases before declaring success.
    if (ReadExpectedDfsRootFile(path, contents, root_fd) !=
        DfsRootFileStatus::kMatch) {
        return false;
    }
    if (!SyncDfsRootDirectory(root, root_fd)) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to sync DFS root after publishing " << path
                       << ", suppressed=" << *suppressed;
        }
        return false;
    }
    return true;
}

bool EnsureDfsRootIdentity(const std::string& root,
                           const std::string& cluster_id, std::string& identity,
                           int root_fd) {
    if (!IsValidClusterIdComponent(cluster_id)) {
        LOG(ERROR) << "Invalid cluster id for DFS root identity: " << cluster_id;
        return false;
    }

    const std::string marker_path = kDfsRootIdentityFileName;
    bool missing = false;
    if (ReadDfsRootIdentity(marker_path, cluster_id, identity, missing,
                            root_fd)) {
        return true;
    }
    if (!missing) {
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS root identity marker is invalid or belongs to "
                          "a different cluster: "
                       << marker_path << ", suppressed=" << *suppressed;
        }
        return false;
    }

    const bool restoring_cached_identity = !identity.empty();
    std::string candidate = identity;
    if (restoring_cached_identity) {
        std::string parsed;
        if (!ParseDfsRootIdentity(candidate, cluster_id, parsed) ||
            parsed != candidate) {
            LOG(ERROR) << "Refusing to restore an invalid cached DFS root "
                          "identity for "
                       << marker_path;
            return false;
        }
    } else {
        const UUID token{
            randomUniform<uint64_t>(0, std::numeric_limits<uint64_t>::max()),
            randomUniform<uint64_t>(0, std::numeric_limits<uint64_t>::max())};
        candidate = SerializeDfsRootIdentity(cluster_id, token);
        if (candidate.empty()) return false;
    }

    if (!PublishExpectedDfsRootFile(root, marker_path, candidate, root_fd)) {
        // Concurrent first-time initializers legitimately generate different
        // candidates. The atomic link chooses one; initializers that lose the
        // race adopt the complete, valid winner. Recovery from a cached
        // identity must remain exact and may never adopt a different value.
        if (!restoring_cached_identity &&
            ReadDfsRootIdentity(marker_path, cluster_id, identity, missing,
                                root_fd)) {
            return SyncDfsRootDirectory(root, root_fd);
        }
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to publish or validate DFS root identity "
                       << marker_path << ", suppressed=" << *suppressed;
        }
        return false;
    }
    identity = std::move(candidate);
    return true;
}

bool ProbeDfsRootWritable(const std::string& root, std::string& error) {
    constexpr size_t kProbeSize = 4096;
    const std::string path =
        root + "/.mooncake_dfs_init_probe." + std::to_string(::getpid()) +
        "." + UuidToString(generate_uuid());
    const int fd = ::open(
        path.c_str(),
        O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0) {
        error = "create " + path + ": " + std::strerror(errno);
        return false;
    }

    // Exercise allocation and persistence rather than treating a successful
    // zero-byte create as proof that the DFS can accept ready-bucket writes.
    std::array<char, kProbeSize> contents{};
    size_t offset = 0;
    int failure_errno = 0;
    while (offset < contents.size()) {
        const ssize_t written =
            ::write(fd, contents.data() + offset, contents.size() - offset);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) {
            failure_errno = written < 0 ? errno : EIO;
            break;
        }
        offset += static_cast<size_t>(written);
    }
    if (failure_errno == 0 && ::fdatasync(fd) != 0) failure_errno = errno;
    if (::close(fd) != 0 && failure_errno == 0) failure_errno = errno;

    if (::unlink(path.c_str()) != 0 && failure_errno == 0) {
        failure_errno = errno;
    }
    if (failure_errno == 0 && !SyncDfsRootDirectory(root)) {
        failure_errno = EIO;
    }
    if (failure_errno != 0) {
        // Best-effort cleanup also covers write/fsync failures.
        ::unlink(path.c_str());
        error = "write/sync/remove " + path + ": " +
                std::strerror(failure_errno);
        return false;
    }
    return true;
}

}  // namespace

bool MasterService::ValidateDfsRootFilesystem(const std::string& root,
                                              int root_fd) const {
    if (DistributedStorageConfig::FromEnvironment().allocator_type !=
        DfsAllocatorType::BUCKET) {
        return true;
    }
    if (root_fd < 0) {
        const DfsIdentityRootFd opened(root);
        return opened.get() >= 0 &&
               ValidateDfsRootFilesystem(root, opened.get());
    }
    const auto result = CheckDfsMount(root, root_fd);
    if (result.status == DfsMountStatus::kPresent) return true;
    static DfsLogLimiter log_limiter;
    if (auto suppressed = log_limiter.ShouldLog()) {
        LOG(ERROR) << "DFS mount validation failed, root=" << root
                   << ", reason=" << result.reason
                   << ", suppressed=" << *suppressed;
    }
    return false;
}

bool MasterService::PublishDfsRootIdentity(const std::string& root,
                                           const std::string& identity) {
    const std::string path = root + "/" + kDfsRootIdentityFileName;
    const DfsIdentityRootFd root_fd(root);
    if (root_fd.get() < 0 || !ValidateDfsRootFilesystem(root, root_fd.get())) {
        return false;
    }
    if (dfs_root_identity_before_publish_hook_) {
        dfs_root_identity_before_publish_hook_();
    }
    if (!DfsRootMountMatches(root, root_fd.get())) return false;
    // Pin only this identity operation; allocator I/O keeps its existing paths.
    return PublishExpectedDfsRootFile(root, kDfsRootIdentityFileName, identity,
                                      root_fd.get()) &&
           DfsRootMountMatches(root, root_fd.get()) &&
           ValidateDfsRootFilesystem(root) &&
           ReadExpectedDfsRootFile(path, identity) == DfsRootFileStatus::kMatch;
}

void MasterService::DfsAllocatorRetryThreadFunc() {
    constexpr auto kInitialRetryInterval = std::chrono::seconds(5);
    constexpr auto kMaxRetryInterval = std::chrono::seconds(60);
    auto retry_interval = kInitialRetryInterval;
    while (dfs_retry_running_.load(std::memory_order_acquire)) {
        const int jitter_percent = randomUniform<int>(-10, 10);
        const auto wait_interval = std::chrono::milliseconds(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                retry_interval)
                .count() *
            (100 + jitter_percent) / 100);
        std::unique_lock lock(dfs_retry_mutex_);
        if (dfs_retry_cv_.wait_for(lock, wait_interval, [this] {
                return !dfs_retry_running_.load(std::memory_order_acquire);
            })) {
            break;
        }
        lock.unlock();

        if (!dfs_retry_needed_.load(std::memory_order_acquire)) break;
        try {
            MasterServiceConfig retry_config;
            // The runtime snapshot policy is fixed at construction. Retry the
            // same configured allocator against the current DFS environment.
            retry_config.enable_ha = !dfs_restore_from_bucket_metadata_;
            const DfsInitResult result =
                InitDfsAllocatorFromEnvironment(retry_config);
            if (result != DfsInitResult::kRetryableFailure) break;
        } catch (const std::exception& e) {
            static DfsLogLimiter retry_log_limiter;
            if (auto suppressed = retry_log_limiter.ShouldLog()) {
                LOG(WARNING) << "DFS allocator retry threw an exception, error="
                             << e.what() << ", suppressed=" << *suppressed;
            }
        }
        if (!dfs_retry_needed_.load(std::memory_order_acquire)) break;
        retry_interval = std::min(retry_interval * 2, kMaxRetryInterval);
    }
}

bool MasterService::InitializeDfsRootGuard(const std::string& root,
                                           const std::string& identity) {
    struct stat st {};
    if (::stat(root.c_str(), &st) != 0 || !S_ISDIR(st.st_mode)) {
        return false;
    }

    const std::string identity_path = root + "/" + kDfsRootIdentityFileName;
    if (ReadExpectedDfsRootFile(identity_path, identity) !=
        DfsRootFileStatus::kMatch) {
        return false;
    }
    for (size_t probe_index = 0;
         probe_index < kDfsReadProbeDirectoryNames.size(); ++probe_index) {
        const auto directory_name =
            kDfsReadProbeDirectoryNames[probe_index];
        if (!EnsureDfsProbeDirectory(root, directory_name)) return false;
        const std::string probe_directory =
            root + "/" + std::string(directory_name);
        const std::string read_probe_path =
            probe_directory + "/" + kDfsReadProbeFileName;
        const std::string read_probe =
            BuildDfsReadProbeContents(identity, probe_index);
        const auto probe_status =
            ReadExpectedDfsRootFile(read_probe_path, read_probe);
        if (probe_status == DfsRootFileStatus::kMissing) {
            if (!PublishExpectedDfsRootFile(probe_directory, read_probe_path,
                                            read_probe)) {
                return false;
            }
        } else if (probe_status != DfsRootFileStatus::kMatch) {
            return false;
        }
    }

    std::lock_guard lock(dfs_root_guard_mutex_);
    dfs_root_guard_path_ = root;
    dfs_root_guard_identity_ = identity;
    dfs_root_guard_device_ = static_cast<uint64_t>(st.st_dev);
    dfs_root_guard_inode_ = static_cast<uint64_t>(st.st_ino);
    dfs_root_guard_ready_ = true;
    dfs_root_recovery_needed_ = false;
    dfs_root_identity_repair_pending_ = false;
    dfs_root_replacement_lost_data_ = false;
    return true;
}

size_t MasterService::DropDfsReplicasAfterRootReplacement() {
    size_t removed_replicas = 0;
    VisitNamespaces([&](const TenantId& tenant_id, metadata::Namespace& ns) {
        std::vector<route::ObjectRef> objects;
        for (auto object : ns.objects.ReadCursor()) objects.push_back(object.ref());
        for (const auto& ref : objects) {
            MetadataAccessorRW accessor(this, tenant_id, ref);
            if (!accessor.IsPublished()) continue;
            auto& metadata = accessor.Get();
            const auto previous_media = KvMediaSnapshot(metadata);
            const auto removed = EraseReplicasWithCacheTotalAccounting(
                accessor, [](const Replica& replica) {
                    return replica.is_dfs_replica();
                });
            removed_replicas += removed;
            if (!removed) continue;
            if (!metadata.IsValid()) {
                accessor.Erase();
            } else {
                SyncKvObjectState(ref.key, metadata, tenant_id, previous_media);
            }
        }
    });
    return removed_replicas;
}

bool MasterService::RecoverDfsRootAfterReplacement(
    const std::string& root, const std::string& identity) {
    bool expected = false;
    if (!dfs_root_recovery_in_progress_.compare_exchange_strong(
            expected, true, std::memory_order_acq_rel)) {
        return false;
    }
    enable_dfs_.store(false, std::memory_order_release);
    struct RecoveryFlagReset {
        std::atomic<bool>& flag;
        ~RecoveryFlagReset() { flag.store(false, std::memory_order_release); }
    } recovery_flag_reset{dfs_root_recovery_in_progress_};

    // The old allocator must finish any filesystem operation before its
    // retired generation can be replaced. Retry from the guard thread.
    if (!StopDfsBucketRecovery()) {
        static DfsLogLimiter wait_log_limiter;
        if (auto suppressed = wait_log_limiter.ShouldLog()) {
            LOG(WARNING) << "Waiting for DFS recovery filesystem I/O to stop, "
                            "root="
                         << root << ", suppressed=" << *suppressed;
        }
        return false;
    }
    struct stat inspected_root{};
    if (::stat(root.c_str(), &inspected_root) != 0 ||
        !S_ISDIR(inspected_root.st_mode) || !ValidateDfsRootFilesystem(root)) {
        return false;
    }

    // Everything through allocator construction and guard publication is
    // deliberately outside master_state_mutex_. DFS publication is gated by
    // dfs_root_recovery_in_progress_, while L3-only metadata requests remain
    // available throughout slow DFS inspection and bucket creation.
    const std::string identity_path = root + "/" + kDfsRootIdentityFileName;
    const auto identity_status =
        ReadExpectedDfsRootFile(identity_path, identity);
    if (identity_status == DfsRootFileStatus::kInvalid) {
        LOG(ERROR) << "Replacement DFS root carries a conflicting identity; "
                      "refusing recovery, root="
                   << root;
        return false;
    }
    if (identity_status == DfsRootFileStatus::kIoError) {
        LOG(ERROR) << "Failed to inspect replacement DFS root identity, root="
                   << root;
        return false;
    }

    const std::string marker_path = root + "/" + kDfsRootMarkerFileName;
    const std::string marker_contents(kDfsRootMarkerPayload,
                                      sizeof(kDfsRootMarkerPayload) - 1);
    const auto marker_status =
        ReadExpectedDfsRootFile(marker_path, marker_contents);
    if (marker_status == DfsRootFileStatus::kInvalid) {
        LOG(ERROR) << "Replacement DFS root carries a conflicting marker; "
                      "refusing recovery, root="
                   << root;
        return false;
    }
    if (marker_status == DfsRootFileStatus::kIoError) {
        LOG(ERROR) << "Failed to inspect replacement DFS root marker, root="
                   << root;
        return false;
    }

    // The root marker is created by the allocator, independently of the
    // identity. If only the identity was copied into a newly created root,
    // the missing marker proves that the old bucket generation is gone.
    bool root_lost_data = identity_status == DfsRootFileStatus::kMissing ||
                          marker_status == DfsRootFileStatus::kMissing;
    auto* current_allocator = bucket_allocator_.get();
    if (!root_lost_data && current_allocator &&
        current_allocator->IsInitialized()) {
        const auto snapshot = bucket_allocator_->GetBucketIdSnapshot();
        if (!snapshot) {
            LOG(ERROR) << "Failed to inspect bucket generation while "
                          "recovering replacement DFS root, root="
                       << root;
            return false;
        }
        for (const int64_t bucket_id : snapshot->bucket_ids) {
            if (bucket_allocator_->IsBucketEvicting(bucket_id)) continue;
            const auto present =
                bucket_allocator_->IsBucketDataFilePresent(bucket_id);
            if (!present) {
                LOG(ERROR) << "Failed to verify bucket " << bucket_id
                           << " while recovering replacement DFS root, root="
                           << root << ", error=" << present.error();
                return false;
            }
            if (!*present) {
                // Ready buckets are only preallocated capacity. Recheck under
                // the allocator lock because SetMaxBucketCount may have
                // removed one after this snapshot, or an in-flight allocation
                // may have promoted it and made the missing file significant.
                if (bucket_allocator_->DiscardMissingBucketIfEmpty(bucket_id)) {
                    LOG(WARNING)
                        << "Replacement DFS root is missing empty bucket "
                        << bucket_id
                        << "; discarded it without invalidating live DFS "
                           "replicas, root="
                        << root;
                    continue;
                }
                // Logical eviction may have committed after the snapshot/check.
                if (bucket_allocator_->IsBucketEvicting(bucket_id)) continue;
                root_lost_data = true;
                LOG(WARNING) << "Replacement DFS root is missing bucket "
                             << bucket_id
                             << "; treating the old storage generation as "
                                "lost, root="
                             << root;
                break;
            }
        }
    }
    {
        std::lock_guard lock(dfs_root_guard_mutex_);
        root_lost_data =
            root_lost_data || dfs_root_replacement_lost_data_;
        dfs_root_replacement_lost_data_ = root_lost_data;
    }
    if (identity_status == DfsRootFileStatus::kMissing &&
        !PublishDfsRootIdentity(root, identity)) {
        LOG(ERROR) << "Failed to restore identity in replacement DFS root "
                   << root;
        return false;
    }

    const bool retry_recovery =
        dfs_recovery_phase_.load(std::memory_order_acquire) ==
        DfsRecoveryPhase::kUnavailable;
    std::optional<DistributedStorageConfig> recovery_config;
    std::shared_ptr<ImmutableBucketAllocator> replacement_allocator;
    if (root_lost_data) {
        if (!current_allocator) {
            LOG(ERROR) << "Automatic DFS root replacement recovery currently "
                          "requires the bucket allocator, root="
                       << root;
            return false;
        }
        // Read and validate the static configuration before retiring the old
        // allocator. Retire itself does not take the runtime tuning mutex.
        auto config = DistributedStorageConfig::FromEnvironment();
        config.bucket_recovery_enabled = enable_dfs_bucket_recovery_;
        if (config.allocator_type != DfsAllocatorType::BUCKET ||
            config.fsdir != root) {
            LOG(ERROR) << "DFS configuration changed during root recovery, "
                          "root="
                       << root << ", config={" << config.FormatStr() << "}";
            return false;
        }
        // Root recovery already rejects tuning requests. Snapshot any tuning
        // completed before it closed access.
        std::optional<DfsBucketTuning> runtime_tuning;
        std::optional<int64_t> runtime_max_bucket_count;
        {
            std::lock_guard<std::mutex> lock(dfs_runtime_tuning_mutex_);
            runtime_tuning = dfs_runtime_tuning_;
            runtime_max_bucket_count = dfs_runtime_max_bucket_count_;
        }
        if (runtime_max_bucket_count && *runtime_max_bucket_count > 0) {
            config.max_bucket_count = *runtime_max_bucket_count;
        }
        if (runtime_tuning) {
            config.ready_bucket_target = runtime_tuning->ready_bucket_count;
            config.bucket_allocation_timeout_ms =
                runtime_tuning->bucket_allocation_timeout_ms;
            config.eviction_high_watermark =
                runtime_tuning->eviction_high_watermark;
            config.eviction_low_watermark = runtime_tuning->eviction_low_watermark;
            config.eviction_check_interval = std::chrono::seconds(
                runtime_tuning->eviction_check_interval_seconds);
        }
        if (!config.ValidateForBucketAllocator()) return false;
        replacement_allocator =
            current_allocator->RetireAndCreateReplacementAllocator();
        auto initialized =
            replacement_allocator->InitWithDeferredRecovery(config);
        if (!initialized) {
            static DfsLogLimiter init_log_limiter;
            if (auto suppressed = init_log_limiter.ShouldLog()) {
                LOG(ERROR)
                    << "Failed to rebuild DFS bucket allocator, root="
                    << root << ", error=" << initialized.error()
                    << ", suppressed=" << *suppressed;
            }
            return false;
        }
        retired_dfs_allocators_.reserve(retired_dfs_allocators_.size() + 1);
        recovery_config = std::move(config);
    }

    if (!InitializeDfsRootGuard(root, identity)) {
        LOG(ERROR) << "Failed to rebuild DFS guard files after root "
                      "replacement, root="
                   << root;
        return false;
    }
    // Allocate before entering the commit barrier. Splice preserves the
    // snapshot address and cannot fail after the allocator has changed.
    std::list<UUID> pending_epoch{generate_uuid()};
    const UUID* new_epoch = &pending_epoch.front();
    if (dfs_root_recovery_before_commit_hook_) {
        dfs_root_recovery_before_commit_hook_();
    }

    // A copied root can retain the bucket generation but change device/inode.
    // Recheck after the last hook, outside the global metadata barrier.
    if (!replacement_allocator && current_allocator &&
        current_allocator->IsInitialized() &&
        !current_allocator->RebindRecoveryRoot(inspected_root.st_dev,
                                               inspected_root.st_ino)) {
        // InitializeDfsRootGuard cleared this flag; retry before enabling DFS.
        dfs_root_recovery_needed_.store(true, std::memory_order_release);
        return false;
    }

    size_t removed_replicas = 0;
    {
        // The commit barrier excludes metadata requests only while DFS replicas
        // are removed and the fully initialized allocator generation is
        // published. No DFS filesystem I/O or bucket creation occurs here.
        auto snapshot_lock = LockMasterStateExclusively();
        if (replacement_allocator) {
            if (root_lost_data) {
                removed_replicas = DropDfsReplicasAfterRootReplacement();
            }
            auto old_allocator = std::move(dfs_allocator_owner_);
            auto* replacement_ptr = replacement_allocator.get();
            dfs_allocator_owner_ = replacement_allocator;
            bucket_allocator_.store(replacement_ptr);
            dfs_allocator_.store(replacement_ptr);
            retired_dfs_allocators_.push_back(std::move(old_allocator));
        }
        dfs_epoch_history_.splice(dfs_epoch_history_.end(), pending_epoch);
        dfs_snapshot_epoch_.store(new_epoch, std::memory_order_release);
    }
    if (!root_lost_data && retry_recovery) {
        RetryDfsBucketRecovery();
        return true;
    }
    if (replacement_allocator && replacement_allocator->HasRecoveryData()) {
        // A new generation cannot supply authoritative object metadata.
        StartDfsBucketRecovery(replacement_allocator, false, *recovery_config);
    } else if (replacement_allocator) {
        {
            std::lock_guard lock(dfs_recovery_lifecycle_mutex_);
            dfs_bucket_recovery_.reset();
        }
        SetDfsBucketRecoveryPhase(DfsRecoveryPhase::kInactive);
        ReleaseDfsRecoveryWritesIfFinished();
        RecordDfsBucketRecoveryOutcome(ErrorCode::OK);
        MasterMetricManager::instance().set_dfs_bucket_recovery_progress(0, 0);
        enable_dfs_.store(true, std::memory_order_release);
    } else {
        enable_dfs_.store(true, std::memory_order_release);
    }
    RefreshDfsMetrics();
    LOG(WARNING) << "Recovered replacement DFS root, root=" << root
                 << ", data_generation_lost=" << root_lost_data
                 << ", removed_dfs_replicas=" << removed_replicas
                 << ", new_epoch=" << *new_epoch;
    return true;
}

void MasterService::ReconcileDfsRootFiles() {
    // Startup retry owns the root until it publishes an allocator. This also
    // applies when clients already have verified configuration for the root.
    if (dfs_retry_needed_.load(std::memory_order_acquire)) return;
    std::string root;
    std::string identity;
    uint64_t expected_device = 0;
    uint64_t expected_inode = 0;
    bool recovery_needed = false;
    bool identity_repair_pending = false;
    {
        std::lock_guard lock(dfs_root_guard_mutex_);
        if (!dfs_root_guard_ready_ ||
            (!enable_dfs_.load(std::memory_order_acquire) &&
             dfs_recovery_phase_.load(std::memory_order_acquire) ==
                 DfsRecoveryPhase::kInactive &&
             !dfs_root_recovery_needed_ &&
             !dfs_root_identity_repair_pending_)) {
            return;
        }
        root = dfs_root_guard_path_;
        identity = dfs_root_guard_identity_;
        expected_device = dfs_root_guard_device_;
        expected_inode = dfs_root_guard_inode_;
        recovery_needed = dfs_root_recovery_needed_;
        identity_repair_pending = dfs_root_identity_repair_pending_;
    }

    struct stat st {};
    const int injected_stat_error =
        dfs_root_stat_error_for_testing_.load(std::memory_order_acquire);
    int stat_result = 0;
    int stat_error = 0;
    if (injected_stat_error != 0) {
        stat_result = -1;
        stat_error = injected_stat_error;
    } else {
        stat_result = ::stat(root.c_str(), &st);
        if (stat_result != 0) stat_error = errno;
    }
    if (stat_result != 0 && stat_error != ENOENT && stat_error != ENOTDIR) {
        // EIO, ETIMEDOUT, ESTALE, and similar failures do not prove that the
        // mounted generation changed. Keep serving DFS and retry on the next
        // guard pass; otherwise one transient metadata-server error forces an
        // unnecessary epoch change and rejects in-flight client writes.
        static DfsLogLimiter stat_log_limiter;
        if (auto suppressed = stat_log_limiter.ShouldLog()) {
            LOG(ERROR) << "Failed to inspect DFS root; keeping the current "
                          "generation active, root="
                       << root << ", errno=" << stat_error
                       << ", error=" << std::strerror(stat_error)
                       << ", suppressed=" << *suppressed;
        }
        return;
    }
    if (stat_result != 0 || !S_ISDIR(st.st_mode)) {
        {
            std::lock_guard lock(dfs_root_guard_mutex_);
            dfs_root_recovery_needed_ = true;
            enable_dfs_.store(false, std::memory_order_release);
        }
        (void)StopDfsBucketRecovery();
        static DfsLogLimiter mount_log_limiter;
        if (auto suppressed = mount_log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS root is unavailable; waiting for recovery, "
                          "root="
                       << root
                       << ", suppressed=" << *suppressed;
        }
        return;
    }
    const uint64_t actual_device = static_cast<uint64_t>(st.st_dev);
    const uint64_t actual_inode = static_cast<uint64_t>(st.st_ino);
    if (actual_device != expected_device && bucket_allocator_ == nullptr) {
        enable_dfs_.store(false, std::memory_order_release);
        {
            std::lock_guard lock(dfs_root_guard_mutex_);
            dfs_root_recovery_needed_ = true;
        }
        static DfsLogLimiter mount_log_limiter;
        if (auto suppressed = mount_log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS root device changed; refusing automatic "
                          "recovery, root="
                       << root << ", expected_device=" << expected_device
                       << ", actual_device=" << actual_device
                       << ", suppressed=" << *suppressed;
        }
        return;
    }
    const bool root_changed = recovery_needed ||
                              actual_device != expected_device ||
                              actual_inode != expected_inode;
    const auto phase = dfs_recovery_phase_.load(std::memory_order_acquire);
    const bool retry = phase == DfsRecoveryPhase::kUnavailable;
    if (retry) {
        const auto now = std::chrono::steady_clock::now();
        if (now < dfs_recovery_retry_at_) return;
        dfs_recovery_retry_at_ = now + dfs_recovery_retry_interval_;
        dfs_recovery_retry_interval_ = std::min(
            dfs_recovery_retry_interval_ * 2, std::chrono::seconds(60));
    }
    if (root_changed) {
        {
            std::lock_guard lock(dfs_root_guard_mutex_);
            dfs_root_recovery_needed_ = true;
            enable_dfs_.store(false, std::memory_order_release);
        }
        (void)RecoverDfsRootAfterReplacement(root, identity);
        return;
    }
    if (retry && !ValidateDfsRootFilesystem(root)) return;
    if (phase == DfsRecoveryPhase::kComplete ||
        phase == DfsRecoveryPhase::kInactive ||
        phase == DfsRecoveryPhase::kRegistering ||
        phase == DfsRecoveryPhase::kReadOnly) {
        dfs_recovery_retry_at_ = {};
        dfs_recovery_retry_interval_ = std::chrono::seconds(5);
    }

    const auto reconcile = [this](const std::string& parent,
                                  const char* filename,
                                  const std::string& expected) {
        const std::string path = parent + "/" + filename;
        switch (ReadExpectedDfsRootFile(path, expected)) {
            case DfsRootFileStatus::kMatch:
                return true;
            case DfsRootFileStatus::kMissing:
                if (std::string_view(filename) == kDfsRootIdentityFileName
                        ? PublishDfsRootIdentity(parent, expected)
                        : PublishExpectedDfsRootFile(parent, path, expected)) {
                    LOG(WARNING) << "Recreated missing DFS root file " << path;
                    return true;
                }
                LOG(ERROR) << "Failed to recreate missing DFS root file "
                           << path;
                return false;
            case DfsRootFileStatus::kInvalid:
                LOG(ERROR) << "DFS root file has unexpected contents; "
                              "refusing to overwrite "
                           << path;
                return false;
            case DfsRootFileStatus::kIoError:
                LOG(ERROR) << "Failed to inspect DFS root file " << path;
                return false;
        }
        return false;
    };

    // Identity is the safety boundary. Do not recreate the read-probe files
    // until the root still carries (or has atomically recovered) the exact
    // identity pinned when the allocator was initialized.
    if (!reconcile(root, kDfsRootIdentityFileName, identity) ||
        (identity_repair_pending &&
         (!ValidateDfsRootFilesystem(root) ||
          ReadExpectedDfsRootFile(root + "/" + kDfsRootIdentityFileName,
                                  identity) != DfsRootFileStatus::kMatch))) {
        std::lock_guard lock(dfs_root_guard_mutex_);
        enable_dfs_.store(false, std::memory_order_release);
        // A failed identity write does not prove that the bucket generation
        // was lost. Retry in place instead of entering replacement recovery.
        dfs_root_identity_repair_pending_ = true;
        return;
    }
    const bool marker_ready = reconcile(
        root, kDfsRootMarkerFileName,
        std::string(kDfsRootMarkerPayload, sizeof(kDfsRootMarkerPayload) - 1));
    // No write-context capability sidecar is published. Bucket mtime is never
    // consumed by Mooncake, so there is no seal-time refresh contract for the
    // master to advertise; each client decides its own write-context ioctl.
    for (size_t probe_index = 0;
         probe_index < kDfsReadProbeDirectoryNames.size(); ++probe_index) {
        const auto directory_name =
            kDfsReadProbeDirectoryNames[probe_index];
        if (!EnsureDfsProbeDirectory(root, directory_name)) {
            LOG(ERROR) << "Failed to create DFS read-probe directory "
                       << root << "/" << directory_name;
            continue;
        }
        const std::string probe_directory =
            root + "/" + std::string(directory_name);
        reconcile(probe_directory, kDfsReadProbeFileName,
                  BuildDfsReadProbeContents(identity, probe_index));
    }
    if (identity_repair_pending) {
        std::lock_guard lock(dfs_root_guard_mutex_);
        dfs_root_identity_repair_pending_ = false;
        if (!retry) enable_dfs_.store(true, std::memory_order_release);
    }
    if (retry) {
        // Missing guard files on an unchanged directory do not imply data
        // loss. Retry in place without publishing a new epoch or taking the
        // master state lock. A concurrent directory change needs a new pass.
        if (!marker_ready || !StopDfsBucketRecovery() ||
            ::stat(root.c_str(), &st) != 0 ||
            static_cast<uint64_t>(st.st_dev) != expected_device ||
            static_cast<uint64_t>(st.st_ino) != expected_inode) {
            return;
        }
        RetryDfsBucketRecovery();
        return;
    }

    // Run last, on the same worker that checks the identity/read-probe files
    // (currently DfsEvictionThreadFunc); do not dispatch to a separate worker.
    // A failed scan must not take down that worker or change DFS health.
    const auto cleanup_now = std::chrono::steady_clock::now();
    if (cleanup_now >= next_dfs_health_probe_cleanup_) {
        try {
            dfs_probe_gc::CleanupRound(root, dfs_health_probe_ttl_,
                                      dfs_health_probe_initial_scan_pending_);
        } catch (const std::exception& e) {
            LOG(WARNING) << "DFS write-probe cleanup threw, root=" << root
                         << ", error=" << e.what();
        } catch (...) {
            LOG(WARNING) << "DFS write-probe cleanup threw, root=" << root
                         << ", error=unknown exception";
        }
        next_dfs_health_probe_cleanup_ = std::chrono::steady_clock::now() +
                                         dfs_health_probe_cleanup_interval_;
    }
}

void MasterService::RefreshDfsMetrics() const {
    uint64_t capacity = 0;
    uint64_t used = 0;
    auto* allocator = dfs_allocator_.get();
    if (allocator && allocator->IsInitialized()) {
        capacity = allocator->GetTotalCapacity();
        used = allocator->GetUsedBytes();
    }
    // The new DFS allocators are always finite: SHARD uses the configured
    // shard_count * shard_capacity and BUCKET uses max_bucket_count *
    // bucket_capacity.  Do not reuse the legacy root-fs/global-file flag.
    MasterMetricManager::instance().set_dfs_storage_usage(capacity, used,
                                                           false);
}

void MasterService::ProcessInvalidatedDfsBucketsForTesting() {
    ProcessInvalidatedDfsBuckets();
}

tl::expected<int64_t, ErrorCode> MasterService::SetDfsMaxBucketCount(
    int64_t new_max_bucket_count) {
    std::unique_lock<std::mutex> runtime_tuning_lock(
        dfs_runtime_tuning_mutex_);
    if (!bucket_allocator_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!DfsReadAllowed() || !bucket_allocator_->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto* allocator = bucket_allocator_.get();
    const auto result = allocator->SetMaxBucketCount(new_max_bucket_count);
    if (!result) {
        return tl::make_unexpected(result.error());
    }
    dfs_runtime_max_bucket_count_ = new_max_bucket_count;
    runtime_tuning_lock.unlock();
    LOG(INFO) << "Updated DFS max bucket count from " << result->previous
              << " to " << new_max_bucket_count
              << ", removed_ready_bucket_count="
              << result->removed_ready_bucket_ids.size();
    for (const int64_t bucket_id : result->removed_ready_bucket_ids) {
        allocator->DeleteBucketFilesForRuntimeTuning(bucket_id);
    }
    return result->previous;
}

tl::expected<uint32_t, ErrorCode> MasterService::SetDfsHeartbeatInterval(
    uint32_t new_interval_seconds) {
    if (new_interval_seconds == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return dfs_heartbeat_interval_seconds_.exchange(
        new_interval_seconds, std::memory_order_acq_rel);
}

uint64_t MasterService::SetDfsBatchTimeoutFixedMs(uint64_t new_timeout_ms) {
    const uint64_t old_timeout_ms = dfs_batch_timeout_fixed_ms_.exchange(
        new_timeout_ms, std::memory_order_acq_rel);
    LOG(INFO) << "Updated DFS batch timeout fixed budget from "
              << old_timeout_ms << "ms to " << new_timeout_ms << "ms";
    return old_timeout_ms;
}

tl::expected<uint8_t, ErrorCode> MasterService::SetDfsFilterMode(
    uint8_t new_filter_mode) {
    if (new_filter_mode > 1) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const uint8_t old_value =
        dfs_filter_mode_.exchange(new_filter_mode, std::memory_order_acq_rel);
    LOG(INFO) << "action=set_dfs_filter_mode, old_value="
              << static_cast<unsigned int>(old_value)
              << ", new_value="
              << static_cast<unsigned int>(new_filter_mode);
    return old_value;
}

tl::expected<MasterService::DfsBucketTuning, ErrorCode>
MasterService::GetDfsBucketTuning() const {
    if (!bucket_allocator_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!bucket_allocator_->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto current = bucket_allocator_->GetRuntimeTuning();
    DfsBucketTuning tuning;
    tuning.ready_bucket_count = current.ready_bucket_target;
    tuning.bucket_allocation_timeout_ms = current.bucket_allocation_timeout_ms;
    tuning.eviction_high_watermark = current.eviction_high_watermark;
    tuning.eviction_low_watermark = current.eviction_low_watermark;
    tuning.eviction_check_interval_seconds =
        current.eviction_check_interval_seconds;
    return tuning;
}

tl::expected<MasterService::DfsBucketTuningResult, ErrorCode>
MasterService::SetDfsBucketTuning(
    const DfsBucketTuningUpdate& update) {
    std::lock_guard<std::mutex> runtime_tuning_lock(
        dfs_runtime_tuning_mutex_);
    if (!bucket_allocator_) {
        dfs_last_tuning_error_ = "DFS bucket allocator is not configured";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!bucket_allocator_->IsInitialized()) {
        dfs_last_tuning_error_ = "DFS bucket allocator is not initialized";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (!DfsReadAllowed()) {
        dfs_last_tuning_error_ = "DFS bucket allocator is not ready";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    ImmutableBucketAllocator::RuntimeTuningUpdate allocator_update;
    allocator_update.ready_bucket_target = update.ready_bucket_count;
    allocator_update.bucket_allocation_timeout_ms =
        update.bucket_allocation_timeout_ms;
    allocator_update.eviction_high_watermark = update.eviction_high_watermark;
    allocator_update.eviction_low_watermark = update.eviction_low_watermark;
    allocator_update.eviction_check_interval_seconds =
        update.eviction_check_interval_seconds;

    std::string error_message;
    auto result = bucket_allocator_->ApplyRuntimeTuning(
        allocator_update, &error_message);
    if (!result) {
        dfs_last_tuning_error_ = std::move(error_message);
        return tl::make_unexpected(result.error());
    }
    dfs_last_tuning_error_.clear();
    const bool maintenance_policy_changed =
        result->previous.eviction_high_watermark !=
            result->current.eviction_high_watermark ||
        result->previous.eviction_low_watermark !=
            result->current.eviction_low_watermark ||
        result->previous.eviction_check_interval_seconds !=
            result->current.eviction_check_interval_seconds;
    if (maintenance_policy_changed) {
        dfs_eviction_tuning_changed_.store(true, std::memory_order_release);
    }

    DfsBucketTuningResult tuning_result;
    tuning_result.previous.ready_bucket_count =
        result->previous.ready_bucket_target;
    tuning_result.previous.bucket_allocation_timeout_ms =
        result->previous.bucket_allocation_timeout_ms;
    tuning_result.previous.eviction_high_watermark =
        result->previous.eviction_high_watermark;
    tuning_result.previous.eviction_low_watermark =
        result->previous.eviction_low_watermark;
    tuning_result.previous.eviction_check_interval_seconds =
        result->previous.eviction_check_interval_seconds;
    tuning_result.current.ready_bucket_count = result->current.ready_bucket_target;
    tuning_result.current.bucket_allocation_timeout_ms =
        result->current.bucket_allocation_timeout_ms;
    tuning_result.current.eviction_high_watermark =
        result->current.eviction_high_watermark;
    tuning_result.current.eviction_low_watermark =
        result->current.eviction_low_watermark;
    tuning_result.current.eviction_check_interval_seconds =
        result->current.eviction_check_interval_seconds;
    dfs_runtime_tuning_ = tuning_result.current;
    dfs_last_tuning_error_.clear();
    return tuning_result;
}

std::string MasterService::GetLastDfsBucketTuningError() const {
    return dfs_last_tuning_error_;
}

bool MasterService::UsesDfsBucketCreateWorkers() const {
    return bucket_allocator_ && bucket_allocator_->HasBucketCreateWorkers();
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchPutEndWithGeneration(
    const UUID& client_id, const std::vector<ObjectMetaV2>& object_metas,
    const TenantId& tenant_id, ReplicaType replica_type) {
    ImmutableBucketAllocator::BatchScope scope(bucket_allocator_.get());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(object_metas.size());
    for (const auto& item : object_metas) {
        results.push_back(PutEndWithGeneration(
            client_id, ObjectMeta{item.key, item.object_checksum},
            item.dfs_generation == 0
                ? std::nullopt
                : std::optional<uint64_t>(item.dfs_generation),
            tenant_id, replica_type));
        scope.Checkpoint();  // The single-key method has released its accessor.
    }
    scope.Flush();
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchPutRevokeWithGeneration(
    const UUID& client_id, const std::vector<RevokeObjectMetaV2>& object_metas,
    const TenantId& tenant_id, ReplicaType replica_type) {
    ImmutableBucketAllocator::BatchScope scope(bucket_allocator_.get());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(object_metas.size());
    for (const auto& item : object_metas) {
        results.push_back(PutRevokeWithGeneration(
            client_id, item.key,
            item.dfs_generation == 0
                ? std::nullopt
                : std::optional<uint64_t>(item.dfs_generation),
            tenant_id, replica_type));
        scope.Checkpoint();
    }
    scope.Flush();
    return results;
}
bool MasterService::IsReplicaReadableForGet(const Replica& replica) const {
    if (!replica.is_completed() || !replica.is_available() ||
        IsAwaitingRemount(replica)) return false;
    return !replica.is_dfs_replica() || DfsReadAllowed();
}

std::unordered_map<std::string, MasterService::DfsBatchReservation>
MasterService::ReserveDfsSpaceForBatch(
    const std::vector<std::string>& keys,
    const std::vector<uint64_t>& value_lengths,
    const std::vector<bool>& needs_dfs,
    std::unordered_map<std::string, ErrorCode>& errors_out) {
    std::unordered_map<std::string, DfsBatchReservation> reservations;
    auto* source_allocator = bucket_allocator_.get();
    if (!DfsWriteAllowed() || source_allocator == nullptr ||
        !source_allocator->IsInitialized()) {
        for (size_t i = 0; i < keys.size(); ++i) {
            if (needs_dfs[i])
                errors_out[keys[i]] = ErrorCode::DFS_SERVICE_UNAVAILABLE;
        }
        return reservations;
    }

    std::vector<BatchAllocateRequest> requests;
    requests.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!needs_dfs[i]) continue;
        requests.push_back(BatchAllocateRequest{keys[i], value_lengths[i]});
    }
    if (requests.empty()) return reservations;

    auto results = source_allocator->BatchAllocate(requests);
    if (results.size() != requests.size()) {
        LOG(ERROR) << "DFS BatchAllocate returned " << results.size()
                   << " results for " << requests.size() << " requests";
        for (const auto& request : requests) {
            errors_out[request.key] = ErrorCode::INTERNAL_ERROR;
        }
        return reservations;
    }

    // Per-key outcome: the allocator rejects individual keys (for example one
    // that already holds a live allocation) without failing the whole batch, so
    // release only what was reserved when *nothing* usable came back.
    bool any_ok = false;
    for (const auto& result : results) {
        if (result.success) {
            any_ok = true;
            continue;
        }
        errors_out[result.key] = result.error == ErrorCode::OK
                                     ? ErrorCode::NO_AVAILABLE_HANDLE
                                     : result.error;
    }
    if (!any_ok) return reservations;

    for (auto& result : results) {
        if (!result.success) continue;
        reservations.emplace(
            result.key,
            DfsBatchReservation{std::move(result.descriptor), source_allocator});
    }
    return reservations;
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchInvalidateDfsBuckets(
    const UUID& client_id, const std::vector<DfsMissingBucketReport>& reports,
    const TenantId& tenant_id) {
    (void)client_id;
    assert(tenant_id.IsValid());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(reports.size());
    auto* allocator = bucket_allocator_.get();
    if (!allocator || !tenant_id.IsDefault()) {
        results.assign(reports.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        return results;
    }
    if (!allocator->IsInitialized() || !DfsReadAllowed()) {
        results.assign(reports.size(),
                       tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE));
        return results;
    }

    std::unordered_set<int64_t> bucket_ids;
    for (const auto& report : reports) {
        if (report.bucket_id < 0 || !allocator->HasBucket(report.bucket_id)) {
            results.emplace_back(tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }
        if (allocator->IsBucketEvicting(report.bucket_id)) {
            results.emplace_back();
            continue;
        }
        {
            std::lock_guard lock(invalidated_dfs_buckets_mutex_);
            auto queued = invalidated_dfs_buckets_.find(report.bucket_id);
            if (queued != invalidated_dfs_buckets_.end() &&
                queued->second.allocator == allocator) {
                results.emplace_back();
                continue;
            }
        }
        const auto file_present = allocator->IsBucketDataFilePresent(
            report.bucket_id, /*verify_recovery_root=*/true);
        if (!file_present) {
            LOG(WARNING) << "Cannot verify DFS bucket " << report.bucket_id
                         << " data file: " << file_present.error();
            results.emplace_back(tl::make_unexpected(file_present.error()));
            continue;
        }
        if (*file_present) {
            LOG(INFO) << "Ignoring DFS bucket invalidation report for bucket "
                      << report.bucket_id
                      << ": master data file is present";
            results.emplace_back();
            continue;
        }
        if (!allocator->IsBucketEvicting(report.bucket_id)) {
            bucket_ids.insert(report.bucket_id);
        }
        results.emplace_back();
    }

    if (!bucket_ids.empty()) {
        std::lock_guard<std::mutex> lock(invalidated_dfs_buckets_mutex_);
        if (allocator == bucket_allocator_.get()) {
            for (const auto id : bucket_ids) {
                auto [it, inserted] = invalidated_dfs_buckets_.try_emplace(
                    id, DfsBucketInvalidation{allocator});
                if (!inserted && it->second.allocator != allocator) {
                    it->second = DfsBucketInvalidation{allocator};
                }
            }
        }
    }
    return results;
}

void MasterService::ProcessInvalidatedDfsBuckets() {
    auto* allocator = bucket_allocator_.get();
    if (!allocator) return;
    decltype(invalidated_dfs_buckets_) pending;
    {
        std::lock_guard<std::mutex> lock(invalidated_dfs_buckets_mutex_);
        const auto now = std::chrono::steady_clock::now();
        for (auto it = invalidated_dfs_buckets_.begin();
             it != invalidated_dfs_buckets_.end();) {
            if (it->second.allocator != allocator) {
                it = invalidated_dfs_buckets_.erase(it);
            } else {
                if (it->second.retry_at <= now)
                    pending.emplace(it->first, it->second);
                ++it;
            }
        }
    }
    for (auto& [bucket_id, task] : pending) {
        if (allocator != bucket_allocator_.get()) break;
        bool finished = !allocator->HasBucket(bucket_id) ||
                        allocator->IsBucketEvicting(bucket_id);
        if (!finished) {
            const auto file_present = allocator->IsBucketDataFilePresent(
                bucket_id, /*verify_recovery_root=*/true);
            // A returned file cannot restore descriptors already withdrawn.
            // Finish logical eviction once outstanding discards are durable.
            if (file_present) {
                finished = (*file_present &&
                            !allocator->MissingReplicasUnpublished(bucket_id)) ||
                           RunBucketDfsEvictionInternal(
                               false, bucket_id, -1.0, -1, -1, allocator,
                               *file_present);
            }
        }
        if (finished) {
            std::lock_guard lock(invalidated_dfs_buckets_mutex_);
            auto queued = invalidated_dfs_buckets_.find(bucket_id);
            if (queued != invalidated_dfs_buckets_.end() &&
                queued->second.allocator == allocator) {
                invalidated_dfs_buckets_.erase(queued);
            }
            continue;
        }
        task.failures = std::min<uint8_t>(task.failures + 1, 7);
        task.retry_at =
            std::chrono::steady_clock::now() +
            std::chrono::seconds(std::min(1 << (task.failures - 1), 60));
        MasterMetricManager::instance().inc_dfs_bucket_invalidation_retries();
        static DfsLogLimiter log_limiter;
        if (auto suppressed = log_limiter.ShouldLog()) {
            LOG(WARNING) << "Deferring DFS bucket invalidation, bucket_id="
                         << bucket_id
                         << ", attempts=" << static_cast<int>(task.failures)
                         << ", suppressed=" << *suppressed;
        }
        std::lock_guard lock(invalidated_dfs_buckets_mutex_);
        auto queued = invalidated_dfs_buckets_.find(bucket_id);
        if (queued != invalidated_dfs_buckets_.end() &&
            queued->second.allocator == allocator) {
            queued->second = task;
        }
    }
}

struct MasterService::DfsBucketRecovery {
    static constexpr size_t kBatchSize = 512;
    DfsBucketRecovery(std::shared_ptr<ImmutableBucketAllocator> owner,
                      std::chrono::steady_clock::time_point started_at,
                      std::chrono::steady_clock::time_point deadline,
                      const DistributedStorageConfig& config, bool reinitialize)
        : allocator(std::move(owner)),
          started_at(started_at),
          deadline(deadline),
          config(config),
          reinitialize(reinitialize) {}

    const std::shared_ptr<ImmutableBucketAllocator> allocator;
    const std::chrono::steady_clock::time_point started_at;
    const std::chrono::steady_clock::time_point deadline;
    const DistributedStorageConfig config;
    const bool reinitialize;
    std::vector<ImmutableBucketAllocator::RecoveredReplica> candidates;
    std::optional<uint64_t> candidate_state_version;
    std::vector<size_t> completed_in_batch;
    size_t processed = 0;
    size_t restored = 0;
    size_t discarded = 0;
    std::atomic<bool> cancelled{false};
    std::mutex prepare_mutex;
    std::condition_variable_any prepared_cv;
    bool prepare_done = false;
    bool prepared = false;
    ErrorCode preparation_error = ErrorCode::OK;
};

void MasterService::SetDfsBucketRecoveryPhase(DfsRecoveryPhase phase) {
    dfs_recovery_phase_.store(phase, std::memory_order_release);
    MasterMetricManager::instance().set_dfs_bucket_recovery_phase(
        static_cast<uint8_t>(phase));
}

void MasterService::RecordDfsBucketRecoveryOutcome(ErrorCode error,
                                                   size_t skipped_at_deadline) {
    size_t failures = 0;
    if (error == ErrorCode::OK) {
        dfs_recovery_consecutive_failures_.store(0);
    } else {
        failures = dfs_recovery_consecutive_failures_.fetch_add(1) + 1;
    }
    MasterMetricManager::instance().set_dfs_bucket_recovery_outcome(
        failures, error, skipped_at_deadline);
}

bool MasterService::DfsBucketMetadataRecoveryPending() const {
    // Successful initialization publishes the new phase before clearing the
    // retry flag. If we see that clear, read the recovery state after it.
    const bool retry_needed = dfs_retry_needed_.load(std::memory_order_acquire);
    const auto phase = dfs_recovery_phase_.load(std::memory_order_acquire);
    // A replacement allocator must also fence its unpublished candidates
    // before a delete or overwrite can be acknowledged.
    if (phase == DfsRecoveryPhase::kPreparing ||
        phase == DfsRecoveryPhase::kRegistering ||
        (phase == DfsRecoveryPhase::kUnavailable && !retry_needed)) {
        return true;
    }
    if (!dfs_recovery_rebuild_metadata_.load(std::memory_order_acquire)) {
        return false;
    }
    if (phase == DfsRecoveryPhase::kInactive) {
        return retry_needed;
    }
    return phase != DfsRecoveryPhase::kComplete;
}

bool MasterService::DfsRecoveryDiscardPending(const std::string& key) const {
    const auto* allocator = bucket_allocator_.get();
    return allocator && allocator->HasPendingRecoveryDiscard(key);
}

namespace {

auto DfsRecoveryWritePositions(std::string_view key, size_t bit_count) {
    const uint64_t hash = XXH64(key.data(), key.size(), 0);
    // Use independent halves for the starting bit and an odd stride in this
    // power-of-two bitmap.
    const uint64_t stride = (hash >> 32) | 1;
    std::array<size_t, 4> positions;
    for (size_t i = 0; i < positions.size(); ++i) {
        positions[i] = (hash + i * stride) & (bit_count - 1);
    }
    return positions;
}

}  // namespace

void MasterService::RecordDfsRecoveryWrite(const ObjectIdentity& object_id) {
    if (!object_id.tenant_id.IsDefault() ||
        !DfsBucketMetadataRecoveryPending()) {
        return;
    }
    std::unique_lock lock(dfs_recovery_writes_mutex_);
    if (!DfsBucketMetadataRecoveryPending()) return;
    if (!dfs_recovery_write_filter_) {
        if (dfs_recovery_has_writes_.load(std::memory_order_relaxed)) return;
        dfs_recovery_write_filter_.reset(static_cast<uint64_t*>(
            std::calloc(kDfsRecoveryWriteFilterBytes / sizeof(uint64_t),
                        sizeof(uint64_t))));
        if (!dfs_recovery_write_filter_) {
            LOG(ERROR) << "Could not allocate DFS recovery write filter";
            // Keep serving writes. Treat all remaining old candidates as
            // possible conflicts for this recovery.
            dfs_recovery_has_writes_.store(true, std::memory_order_release);
            return;
        }
    }
    for (size_t bit : DfsRecoveryWritePositions(
             object_id.user_key, kDfsRecoveryWriteFilterBytes * 8)) {
        auto& word = dfs_recovery_write_filter_[bit / 64];
        const uint64_t mask = uint64_t{1} << (bit % 64);
        if ((word & mask) == 0) ++dfs_recovery_write_filter_bits_set_;
        word |= mask;
    }
    dfs_recovery_has_writes_.store(true, std::memory_order_release);
}

bool MasterService::MayHaveBeenWrittenDuringDfsRecovery(
    const std::string& key) const {
    if (!dfs_recovery_has_writes_.load(std::memory_order_acquire)) return false;
    std::shared_lock lock(dfs_recovery_writes_mutex_);
    if (!dfs_recovery_write_filter_) {
        return dfs_recovery_has_writes_.load(std::memory_order_relaxed);
    }
    for (size_t bit :
         DfsRecoveryWritePositions(key, kDfsRecoveryWriteFilterBytes * 8)) {
        if ((dfs_recovery_write_filter_[bit / 64] &
             (uint64_t{1} << (bit % 64))) == 0) {
            return false;
        }
    }
    return true;
}

void MasterService::ReleaseDfsRecoveryWritesIfFinished() {
    decltype(dfs_recovery_write_filter_) filter(nullptr, &std::free);
    size_t bits_set;
    {
        std::unique_lock lock(dfs_recovery_writes_mutex_);
        if (DfsBucketMetadataRecoveryPending()) return;
        dfs_recovery_has_writes_.store(false, std::memory_order_release);
        filter.swap(dfs_recovery_write_filter_);
        bits_set = std::exchange(dfs_recovery_write_filter_bits_set_, 0);
    }
    if (filter) {
        const double fill =
            static_cast<double>(bits_set) / (kDfsRecoveryWriteFilterBytes * 8);
        LOG(INFO) << "DFS recovery write filter released, bytes="
                  << kDfsRecoveryWriteFilterBytes << ", fill_ratio=" << fill
                  << ", estimated_false_positive_rate="
                  << fill * fill * fill * fill;
    }
}

bool MasterService::DfsRecoveryDiscardsPending() const {
    const auto* allocator = bucket_allocator_.get();
    return allocator && allocator->HasPendingRecoveryDiscards();
}

bool MasterService::DfsRecoveryCleanupUnsafe() const {
    const auto* allocator = bucket_allocator_.get();
    return allocator && allocator->RecoveryCleanupUnsafe();
}

uint8_t MasterService::DfsAccessMask() const {
    const auto phase = dfs_recovery_phase_.load(std::memory_order_acquire);
    if (!enable_dfs_.load(std::memory_order_acquire) ||
        dfs_root_recovery_in_progress_.load(std::memory_order_acquire)) {
        return 0;
    }
    switch (phase) {
        case DfsRecoveryPhase::kInactive:
        case DfsRecoveryPhase::kComplete:
            return 3;
        case DfsRecoveryPhase::kReadOnly:
            return 1;
        case DfsRecoveryPhase::kPreparing:
        case DfsRecoveryPhase::kRegistering:
        case DfsRecoveryPhase::kUnavailable:
            return 0;
    }
    return 0;
}

void MasterService::RetryDfsBucketRecovery() {
    std::shared_ptr<DfsBucketRecovery> previous;
    {
        std::lock_guard lock(dfs_recovery_lifecycle_mutex_);
        previous = dfs_bucket_recovery_;
    }
    auto allocator = std::static_pointer_cast<ImmutableBucketAllocator>(
        dfs_allocator_owner_);
    if (!allocator || allocator.get() != bucket_allocator_.get()) return;
    // A failed first attempt to create the recovery context has no snapshot.
    auto config = previous && previous->allocator == allocator
                      ? previous->config
                      : DistributedStorageConfig::FromEnvironment();
    config.bucket_recovery_enabled = enable_dfs_bucket_recovery_;
    static DfsLogLimiter retry_log_limiter;
    if (auto suppressed = retry_log_limiter.ShouldLog()) {
        LOG(INFO) << "Retrying DFS bucket recovery on the same root, root="
                  << config.fsdir << ", consecutive_failures="
                  << dfs_recovery_consecutive_failures_.load()
                  << ", suppressed=" << *suppressed;
    }
    StartDfsBucketRecovery(
        allocator, dfs_recovery_rebuild_metadata_.load(std::memory_order_acquire),
        config, !allocator->IsInitialized());
}

void MasterService::StartDfsBucketRecovery(
    std::shared_ptr<ImmutableBucketAllocator> allocator, bool rebuild_metadata,
    const DistributedStorageConfig& config, bool reinitialize) {
    std::lock_guard lifecycle_lock(dfs_recovery_lifecycle_mutex_);
    std::lock_guard lock(dfs_recovery_publish_mutex_);
    enable_dfs_.store(false, std::memory_order_release);
    dfs_recovery_rebuild_metadata_.store(rebuild_metadata,
                                         std::memory_order_release);
    SetDfsBucketRecoveryPhase(DfsRecoveryPhase::kPreparing);
    try {
        const bool resuming = dfs_bucket_recovery_ &&
                              dfs_bucket_recovery_->allocator == allocator;
        const auto started_at = resuming ? dfs_bucket_recovery_->started_at
                                         : std::chrono::steady_clock::now();
        const auto deadline =
            resuming ? dfs_bucket_recovery_->deadline
                     : started_at + std::chrono::milliseconds(
                                        config.bucket_recovery_timeout_ms);
        auto next = std::make_shared<DfsBucketRecovery>(
            allocator, started_at, deadline, config, reinitialize);
        if (resuming) {
            next->candidates = std::move(dfs_bucket_recovery_->candidates);
            next->candidate_state_version =
                dfs_bucket_recovery_->candidate_state_version;
            next->completed_in_batch =
                std::move(dfs_bucket_recovery_->completed_in_batch);
            next->processed = dfs_bucket_recovery_->processed;
            next->restored = dfs_bucket_recovery_->restored;
            next->discarded = dfs_bucket_recovery_->discarded;
        } else {
            RecordDfsBucketRecoveryOutcome(ErrorCode::OK);
            MasterMetricManager::instance().set_dfs_bucket_recovery_progress(0,
                                                                             0);
        }
        dfs_bucket_recovery_ = std::move(next);
        dfs_bucket_recovery_thread_ =
            std::jthread([this, recovery = dfs_bucket_recovery_,
                          rebuild_metadata](std::stop_token stop) {
                RunDfsBucketRecovery(recovery, stop, rebuild_metadata);
            });
    } catch (const std::exception& e) {
        if (dfs_bucket_recovery_) {
            std::lock_guard prepare_lock(dfs_bucket_recovery_->prepare_mutex);
            dfs_bucket_recovery_->prepare_done = true;
        }
        SetDfsBucketRecoveryPhase(DfsRecoveryPhase::kUnavailable);
        RecordDfsBucketRecoveryOutcome(ErrorCode::INTERNAL_ERROR);
        LOG(ERROR) << "Could not start DFS recovery: " << e.what();
    }
}

bool MasterService::StopDfsBucketRecovery(bool drain_preparation) {
    std::lock_guard lifecycle_lock(dfs_recovery_lifecycle_mutex_);
    auto recovery = dfs_bucket_recovery_;
    if (!recovery) return true;
    // RPCs have drained on shutdown. Stop registration immediately, but let
    // preparation discover historical keys that conflict with completed Puts.
    const bool finish_writes =
        drain_preparation && dfs_recovery_rebuild_metadata_.load() &&
        dfs_recovery_has_writes_.load() && !recovery->cancelled.load();
    {
        std::lock_guard lock(dfs_recovery_publish_mutex_);
        if (!finish_writes) recovery->cancelled.store(true);
        const auto phase = dfs_recovery_phase_.load(std::memory_order_acquire);
        dfs_bucket_recovery_thread_.request_stop();
        if (phase == DfsRecoveryPhase::kPreparing ||
            phase == DfsRecoveryPhase::kRegistering ||
            phase == DfsRecoveryPhase::kReadOnly) {
            SetDfsBucketRecoveryPhase(DfsRecoveryPhase::kUnavailable);
        }
    }
    if (dfs_bucket_recovery_thread_.joinable()) {
        dfs_bucket_recovery_thread_.join();
    }
    if (dfs_bucket_prepare_thread_.joinable()) {
        if (!drain_preparation) {
            std::lock_guard lock(recovery->prepare_mutex);
            if (!recovery->prepare_done) return false;
        }
        // Never wait with the publication or preparation mutex held. Once
        // destruction returns, a new instance may reuse this exact directory.
        dfs_bucket_prepare_thread_.join();
    }
    if (!drain_preparation || !dfs_recovery_rebuild_metadata_.load()) return true;
    auto& allocator = *recovery->allocator;
    if (!finish_writes && !allocator.HasPendingRecoveryDiscards()) return true;
    {
        std::lock_guard lock(dfs_root_guard_mutex_);
        if (!dfs_root_guard_ready_ || dfs_root_recovery_needed_ ||
            dfs_root_identity_repair_pending_) return true;
    }
    // Drain any in-flight snapshot before collecting dirty buckets again.
    dfs_metadata_flush_worker_->Stop();
    try {
        if (finish_writes && allocator.IsInitialized()) {
            auto& candidates = recovery->candidates;
            if (candidates.empty()) candidates = allocator.TakeRecoveredReplicas();
            // Registration swaps completed entries to each batch's prefix.
            // Leave unrelated unfinished entries recoverable on restart.
            constexpr auto size = DfsBucketRecovery::kBatchSize;
            for (size_t start = 0; start < candidates.size(); start += size) {
                const auto batch = start / size;
                const auto done = batch < recovery->completed_in_batch.size()
                                      ? recovery->completed_in_batch[batch]
                                      : 0;
                const auto end = std::min(start + size, candidates.size());
                for (size_t i = start + done; i < end; ++i) {
                    if (MayHaveBeenWrittenDuringDfsRecovery(candidates[i].key)) {
                        allocator.DiscardUnregisteredRecoveredReplicas(
                            std::span(candidates).subspan(i, 1));
                    }
                }
            }
        }
        if (!allocator.FlushRecoveryOnShutdown()) {
            LOG(ERROR) << "DFS recovery invalidation incomplete at shutdown";
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "DFS recovery shutdown flush failed: " << e.what();
    }
    return true;
}

void MasterService::RunDfsBucketRecovery(
    const std::shared_ptr<DfsBucketRecovery>& recovery, std::stop_token stop,
    bool rebuild_metadata) {
    bool registered = false;
    size_t skipped_at_deadline = 0;
    bool preparation_started = false;
    ErrorCode failure = ErrorCode::INTERNAL_ERROR;
    try {
        bool prepared = recovery->allocator->IsInitialized();
        if (!prepared && !recovery->cancelled.load()) {
            // Keep ownership even if cancellation wakes the coordinator before
            // an in-flight filesystem operation returns.
            dfs_bucket_prepare_thread_ = std::jthread([recovery, rebuild_metadata] {
                bool prepared = false;
                ErrorCode error = ErrorCode::INTERNAL_ERROR;
                try {
                    tl::expected<void, ErrorCode> result;
                    if (recovery->reinitialize &&
                        !recovery->cancelled.load(std::memory_order_acquire)) {
                        result = recovery->allocator->InitWithDeferredRecovery(
                            recovery->config);
                    }
                    if (result &&
                        !recovery->cancelled.load(std::memory_order_acquire)) {
                        result = recovery->allocator->PrepareRecovery(
                            recovery->cancelled, rebuild_metadata);
                    }
                    prepared = result && recovery->allocator->IsInitialized();
                    error =
                        !result
                            ? result.error()
                            : (prepared ? ErrorCode::OK
                                        : ErrorCode::DFS_SERVICE_UNAVAILABLE);
                    if (!result &&
                        !recovery->cancelled.load(std::memory_order_acquire)) {
                        static DfsLogLimiter preparation_log_limiter;
                        if (auto suppressed =
                                preparation_log_limiter.ShouldLog()) {
                            LOG(ERROR) << "DFS bucket preparation failed: "
                                       << result.error()
                                       << ", suppressed=" << *suppressed;
                        }
                    }
                } catch (const std::exception& e) {
                    LOG(ERROR) << "DFS bucket preparation failed: " << e.what();
                } catch (...) {
                    LOG(ERROR) << "DFS bucket preparation failed";
                }
                {
                    std::lock_guard lock(recovery->prepare_mutex);
                    recovery->prepared = prepared;
                    recovery->preparation_error = error;
                    recovery->prepare_done = true;
                }
                recovery->prepared_cv.notify_all();
            });
            preparation_started = true;

            std::unique_lock lock(recovery->prepare_mutex);
            const auto ready = [&] { return recovery->prepare_done; };
            if (!recovery->prepared_cv.wait_until(lock, stop,
                                                  recovery->deadline, ready) &&
                !stop.stop_requested()) {
                LOG(WARNING) << "DFS bucket preparation exceeded the recovery "
                                "deadline; waiting for the current scan";
                recovery->prepared_cv.wait(lock, stop, ready);
            }
            prepared = recovery->prepare_done && recovery->prepared;
            if (!prepared && recovery->prepare_done) {
                failure = recovery->preparation_error;
            }
        }
        {
            std::lock_guard lock(dfs_recovery_publish_mutex_);
            if (!stop.stop_requested() && prepared) {
                if (rebuild_metadata &&
                    std::chrono::steady_clock::now() >= recovery->deadline) {
                    std::lock_guard root_lock(dfs_root_guard_mutex_);
                    enable_dfs_.store(dfs_root_guard_ready_ &&
                                          !dfs_root_recovery_needed_ &&
                                          !dfs_root_identity_repair_pending_,
                                      std::memory_order_release);
                    SetDfsBucketRecoveryPhase(DfsRecoveryPhase::kReadOnly);
                    LOG(INFO) << "DFS bucket recovery preparing to finish "
                                 "after the deadline, processed="
                              << recovery->processed;
                } else {
                    SetDfsBucketRecoveryPhase(DfsRecoveryPhase::kRegistering);
                }
            }
        }
        if (prepared && !stop.stop_requested()) {
            if (recovery->allocator->HasPendingRecoveryDiscards()) {
                recovery->allocator->RequestMetadataFlush();
            }
            const auto skipped = RegisterRecoveredDfsReplicas(
                *recovery, stop, rebuild_metadata);
            if (skipped && rebuild_metadata && !stop.stop_requested()) {
                recovery->allocator->ScheduleEmptyRecoveryBuckets();
            }
            registered = skipped.has_value();
            skipped_at_deadline = skipped.value_or(0);
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "DFS bucket recovery failed: " << e.what();
    } catch (...) {
        LOG(ERROR) << "DFS bucket recovery failed";
    }

    if (!preparation_started) {
        std::lock_guard lock(recovery->prepare_mutex);
        recovery->prepare_done = true;
    }
    {
        std::lock_guard lock(dfs_recovery_publish_mutex_);
        if (stop.stop_requested() || dfs_bucket_recovery_ != recovery) return;
        std::lock_guard root_lock(dfs_root_guard_mutex_);
        enable_dfs_.store(registered && dfs_root_guard_ready_ &&
                              !dfs_root_recovery_needed_ &&
                              !dfs_root_identity_repair_pending_,
                          std::memory_order_release);
        RecordDfsBucketRecoveryOutcome(registered ? ErrorCode::OK : failure,
                                       skipped_at_deadline);
        SetDfsBucketRecoveryPhase(registered ? DfsRecoveryPhase::kComplete
                                             : DfsRecoveryPhase::kUnavailable);
        if (registered && recovery->allocator->HasPendingRecoveryDiscards()) {
            recovery->allocator->RequestMetadataFlush();
        }
    }
    if (registered) {
        ReleaseDfsRecoveryWritesIfFinished();
    } else {
        static DfsLogLimiter failure_log_limiter;
        if (auto suppressed = failure_log_limiter.ShouldLog()) {
            LOG(ERROR)
                << "DFS bucket recovery failed, DFS allocator unavailable"
                << ", will retry, error=" << failure
                << ", consecutive_failures="
                << dfs_recovery_consecutive_failures_.load()
                << ", suppressed=" << *suppressed;
        }
    }
}

std::optional<size_t> MasterService::RegisterRecoveredDfsReplicas(
    DfsBucketRecovery& recovery, std::stop_token stop, bool rebuild_metadata) {
    using Clock = std::chrono::steady_clock;
    const auto started = Clock::now();
    auto& allocator = *recovery.allocator;
    auto& candidates = recovery.candidates;
    if (candidates.empty()) {
        candidates =
            allocator.TakeRecoveredReplicas(&recovery.candidate_state_version);
    }
    constexpr size_t kKeysPerSharedLock = 32;
    const auto discard = [&](auto pending) {
        while (!pending.empty()) {
            if (stop.stop_requested() || recovery.cancelled.load()) return false;
            const auto group = pending.first(
                std::min(kKeysPerSharedLock, pending.size()));
            std::unique_lock lock(dfs_deadline_discard_mutex_);
            allocator.DiscardUnregisteredRecoveredReplicas(group);
            pending = pending.subspan(group.size());
        }
        return true;
    };
    if (!rebuild_metadata) {
        // A replacement root cannot supply authoritative objects. Invalidate
        // its candidates without reporting them as deadline skips.
        if (!discard(std::span(candidates))) return std::nullopt;
        allocator.FinishRecoveredReplicaRegistration();
        std::vector<ImmutableBucketAllocator::RecoveredReplica>{}.swap(candidates);
        return size_t{0};
    }
    const auto candidate_state_version = recovery.candidate_state_version;
    auto& metrics = MasterMetricManager::instance();
    metrics.set_dfs_bucket_recovery_progress(recovery.processed,
                                             candidates.size());
    struct RegistrationStats {
        size_t cached_state_groups = 0;
        size_t locked_state_groups = 0;
        size_t sampled_groups = 0;
        Clock::duration allocator_lock_wait{};
        Clock::duration allocator_check{};
        Clock::duration master_write{};
    };
    RegistrationStats registration_stats;
    Clock::duration reserve_time{};
    size_t reserved_stripes = 0;
    const auto log_summary = [&](size_t workers, size_t skipped) {
        const auto merged_at = allocator.RecoveryMergedAt();
        const auto finished = Clock::now();
        const auto elapsed_ms = [finished](Clock::time_point since) {
            return std::chrono::duration_cast<std::chrono::milliseconds>(
                       finished - since)
                .count();
        };
        std::ostringstream timing;
        timing << ", registration_ms=" << elapsed_ms(started);
        if (merged_at) {
            timing << ", merge_to_registration_ms=" << elapsed_ms(*merged_at);
        }
        timing << ", total_recovery_ms=" << elapsed_ms(recovery.started_at);
        timing << ", registration_reserve_ms="
               << std::chrono::duration_cast<std::chrono::milliseconds>(
                      reserve_time)
                      .count()
               << ", registration_reserved_stripes=" << reserved_stripes;
        timing << ", registration_cached_state_groups="
               << registration_stats.cached_state_groups
               << ", registration_locked_state_groups="
               << registration_stats.locked_state_groups
               << ", registration_sampled_groups="
               << registration_stats.sampled_groups;
        if (registration_stats.sampled_groups != 0) {
            // Cached groups contribute zero to the allocator timings.
            const auto average_us = [&](Clock::duration duration) {
                return std::chrono::duration<double, std::micro>(duration)
                           .count() /
                       static_cast<double>(registration_stats.sampled_groups);
            };
            timing << ", registration_avg_allocator_lock_wait_us="
                   << average_us(registration_stats.allocator_lock_wait)
                   << ", registration_avg_allocator_check_us="
                   << average_us(registration_stats.allocator_check)
                   << ", registration_avg_master_write_us="
                   << average_us(registration_stats.master_write);
        }
        LOG(INFO) << "DFS metadata recovery, candidates=" << candidates.size()
                  << ", workers=" << workers
                  << ", processed=" << recovery.processed
                  << ", restored=" << recovery.restored
                  << ", discarded=" << recovery.discarded
                  << ", skipped_at_deadline=" << skipped << timing.str()
                  << ", outcome=" << (skipped == 0 ? "complete" : "partial");
    };
    if (candidates.empty()) {
        allocator.FinishRecoveredReplicaRegistration();
        log_summary(0, 0);
        return size_t{0};
    }
    decltype(dfs_registration_group_hook_for_testing_) group_hook;
    {
        std::lock_guard lock(dfs_recovery_publish_mutex_);
        group_hook = dfs_registration_group_hook_for_testing_;
    }

    constexpr size_t kBatchSize = DfsBucketRecovery::kBatchSize;
    constexpr size_t kSampleInterval = 1024;
    const size_t batches = (candidates.size() - 1) / kBatchSize + 1;
    const size_t workers = std::min<size_t>(
        batches, recovery.config.bucket_recovery_register_threads);
    recovery.completed_in_batch.resize(batches);
    const TenantId tenant = TenantId::Default();
    std::mutex pending_batches_mutex;
    std::deque<size_t> pending_batches(batches);
    std::iota(pending_batches.begin(), pending_batches.end(), size_t{0});
    std::atomic<size_t> processed{recovery.processed};
    std::atomic<size_t> restored{recovery.restored};
    std::atomic<size_t> discarded{recovery.discarded};
    std::atomic<bool> failed{false};
    const auto can_register = [&] {
        return !stop.stop_requested() &&
               !recovery.cancelled.load(std::memory_order_acquire) &&
               !failed.load(std::memory_order_relaxed);
    };
    const auto can_start_registration = [&] {
        return can_register() &&
               std::chrono::steady_clock::now() < recovery.deadline;
    };
    if (can_start_registration()) {
        const auto reserve_started = Clock::now();
        reserved_stripes =
            namespaces_.GetOrCreate(tenant).objects.ReserveForRecovery(
                candidates.size() - recovery.processed, can_start_registration);
        reserve_time = Clock::now() - reserve_started;
    }
    const auto open_read_only_after_deadline = [&] {
        if (dfs_recovery_phase_.load(std::memory_order_acquire) !=
                DfsRecoveryPhase::kRegistering ||
            std::chrono::steady_clock::now() < recovery.deadline) {
            return;
        }
        std::lock_guard lock(dfs_recovery_publish_mutex_);
        if (!can_register() ||
            dfs_recovery_phase_.load(std::memory_order_relaxed) !=
                DfsRecoveryPhase::kRegistering) {
            return;
        }
        std::lock_guard root_lock(dfs_root_guard_mutex_);
        const bool root_ready = dfs_root_guard_ready_ &&
                                !dfs_root_recovery_needed_ &&
                                !dfs_root_identity_repair_pending_;
        enable_dfs_.store(root_ready, std::memory_order_release);
        SetDfsBucketRecoveryPhase(DfsRecoveryPhase::kReadOnly);
        LOG(WARNING) << "DFS bucket recovery deadline reached, finishing "
                        "admitted registration groups"
                     << ", processed=" << processed.load()
                     << ", candidates=" << candidates.size();
    };

    enum class RegistrationResult { kRetry, kExisting, kDiscarded, kRestored };
    using ReplicaState = ImmutableBucketAllocator::RecoveredReplicaState;
    const auto register_entry =
        [&](const ImmutableBucketAllocator::RecoveredReplica& entry,
            ReplicaState state, uint64_t state_version) {
            MetadataAccessorRW key(this, tenant, entry.key,
                                   MetadataAccessorRW::TryCreateKey{});
            if (!key.HoldsKey()) return RegistrationResult::kRetry;

            if (!allocator.IsRecoveredReplicaStateVersionCurrent(
                    state_version)) {
                state = allocator.GetRecoveredReplicaState(entry);
            }
            if (state == ReplicaState::kFrozen) {
                if (allocator.HasPendingRecoveryDiscard(entry.key)) {
                    // A duplicate winner stays fenced until older copies are
                    // durable, but must not hold up unrelated registration.
                    allocator.DiscardUnregisteredRecoveredReplicas(
                        std::span(&entry, 1));
                    return RegistrationResult::kDiscarded;
                }
                return RegistrationResult::kRetry;
            }
            if (state == ReplicaState::kMissing)
                return RegistrationResult::kDiscarded;
            if (key.IsPublished()) {
                const auto& metadata = key.Get();
                const auto& descriptor = entry.descriptor;
                const bool already_registered =
                    metadata.HasReplica([&descriptor](const Replica& replica) {
                        if (!replica.is_dfs_replica()) return false;
                        const auto& extent = replica.get_dfs_data();
                        return extent.shard_idx == descriptor.shard_idx &&
                               extent.offset == descriptor.offset &&
                               extent.allocation_generation ==
                                   descriptor.AllocationGeneration();
                    });
                if (already_registered) return RegistrationResult::kExisting;
            }
            if (MayHaveBeenWrittenDuringDfsRecovery(entry.key)) {
                allocator.DiscardUnregisteredRecoveredReplicas(
                    std::span(&entry, 1));
                return RegistrationResult::kDiscarded;
            }
            if (key.IsPublished()) {
                const auto& metadata = key.Get();
                if (!metadata.HasReplica(&Replica::fn_is_completed) &&
                    metadata.HasReplica(&Replica::fn_is_processing) &&
                    metadata.put_start_time + put_start_discard_timeout_sec_ >=
                        std::chrono::system_clock::now()) {
                    return RegistrationResult::kRetry;
                }
                allocator.DiscardUnregisteredRecoveredReplicas(
                    std::span(&entry, 1));
                return RegistrationResult::kDiscarded;
            }
            if (!key.Grow(0)) {
                allocator.DiscardUnregisteredRecoveredReplicas(
                    std::span(&entry, 1));
                return RegistrationResult::kDiscarded;
            }
            std::vector<Replica> replicas;
            replicas.emplace_back(entry.descriptor, ReplicaStatus::COMPLETE);
            key.Publish(UUID{}, std::chrono::system_clock::now(),
                        entry.descriptor.object_size, std::move(replicas),
                        std::nullopt, false, ObjectDataType::UNKNOWN,
                        std::string());
            return RegistrationResult::kRestored;
        };

    std::vector<RegistrationStats> worker_stats(workers);
    ThreadPool pool(workers);
    for (size_t worker = 0; worker < workers; ++worker) {
        pool.enqueue([&, worker] {
            size_t installed = 0;
            size_t stale = 0;
            // Stagger samples across workers and across positions in a batch.
            size_t groups_seen = worker;
            RegistrationStats stats;
            std::array<ReplicaState, kKeysPerSharedLock> group_states{};
            try {
                while (can_start_registration()) {
                    size_t batch;
                    {
                        std::lock_guard lock(pending_batches_mutex);
                        if (pending_batches.empty()) break;
                        batch = pending_batches.front();
                        pending_batches.pop_front();
                    }
                    const size_t start = batch * kBatchSize;
                    auto& completed = recovery.completed_in_batch[batch];
                    const size_t completed_before_pass = completed;
                    size_t i = start + completed;
                    const size_t end =
                        std::min(start + kBatchSize, candidates.size());
                    while (i < end && can_start_registration()) {
                        const size_t limit =
                            std::min(end, i + kKeysPerSharedLock);
                        const size_t completed_before_group = completed;
                        {
                            std::shared_lock state_lock(master_state_mutex_,
                                                        std::defer_lock);
                            // Check writer priority and the deadline at group
                            // admission. An admitted group can finish its
                            // current pass while a writer waits or after the
                            // deadline, without retrying contended keys.
                            if (master_state_waiting_writers_.load() == 0 &&
                                state_lock.try_lock() &&
                                master_state_waiting_writers_.load() == 0 &&
                                can_start_registration()) {
                                const size_t group_start = i;
                                const size_t group_size = limit - group_start;
                                const bool sample =
                                    ++groups_seen % kSampleInterval == 0;
                                // The allocator publishes this version with the
                                // committed entries. register_entry checks it
                                // again under the key lock.
                                const bool use_cached_states =
                                    candidate_state_version &&
                                    allocator
                                        .IsRecoveredReplicaStateVersionCurrent(
                                            *candidate_state_version);
                                uint64_t state_version;
                                if (use_cached_states) {
                                    state_version = *candidate_state_version;
                                    ++stats.cached_state_groups;
                                } else {
                                    const auto group =
                                        std::span(candidates)
                                            .subspan(group_start, group_size);
                                    const auto states = std::span(group_states)
                                                            .first(group_size);
                                    Clock::time_point lock_acquired_at;
                                    const auto check_started =
                                        sample ? Clock::now()
                                               : Clock::time_point{};
                                    state_version =
                                        allocator.GetRecoveredReplicaStates(
                                            group, states,
                                            sample ? &lock_acquired_at
                                                   : nullptr);
                                    ++stats.locked_state_groups;
                                    if (sample) {
                                        const auto check_finished =
                                            Clock::now();
                                        stats.allocator_lock_wait +=
                                            lock_acquired_at - check_started;
                                        stats.allocator_check +=
                                            check_finished - lock_acquired_at;
                                    }
                                }
                                if (group_hook) {
                                    group_hook(recovery.deadline,
                                               candidates[i].key);
                                }
                                const auto master_write_started =
                                    sample ? Clock::now() : Clock::time_point{};
                                for (; i < limit && can_register(); ++i) {
                                    const auto state =
                                        use_cached_states
                                            ? ReplicaState::kCommitted
                                            : group_states[i - group_start];
                                    const auto result = register_entry(
                                        candidates[i], state, state_version);
                                    if (result == RegistrationResult::kRetry)
                                        continue;
                                    // Keep completed entries at the front so
                                    // resume and timeout cleanup can use the
                                    // remaining suffix of this batch. This
                                    // leaves the unvisited snapshot entries in
                                    // their original order.
                                    if (i != start + completed) {
                                        std::swap(
                                            candidates[i],
                                            candidates[start + completed]);
                                    }
                                    ++completed;
                                    installed +=
                                        result == RegistrationResult::kRestored;
                                    stale += result ==
                                             RegistrationResult::kDiscarded;
                                }
                                if (sample) {
                                    ++stats.sampled_groups;
                                    stats.master_write +=
                                        Clock::now() - master_write_started;
                                }
                            }
                        }
                        if (completed != completed_before_group) {
                            const size_t group_count =
                                completed - completed_before_group;
                            processed.fetch_add(group_count,
                                                std::memory_order_relaxed);
                            metrics.add_dfs_bucket_recovery_processed(
                                group_count);
                        }
                        if (i < limit && can_start_registration()) {
                            std::this_thread::sleep_for(
                                std::chrono::milliseconds(1));
                        }
                    }
                    if (start + completed < end && can_start_registration()) {
                        if (completed == completed_before_pass) {
                            std::this_thread::sleep_for(
                                std::chrono::milliseconds(1));
                        }
                        // Try batches that are already queued before retrying
                        // this batch's contended keys.
                        std::lock_guard lock(pending_batches_mutex);
                        pending_batches.push_back(batch);
                    }
                }
                open_read_only_after_deadline();
            } catch (const std::exception& e) {
                failed.store(true);
                LOG(ERROR) << "DFS recovery registration worker failed: "
                           << e.what();
            } catch (...) {
                failed.store(true);
                LOG(ERROR) << "DFS recovery registration worker failed";
            }
            worker_stats[worker] = stats;
            restored.fetch_add(installed, std::memory_order_relaxed);
            discarded.fetch_add(stale, std::memory_order_relaxed);
        });
    }
    // No per-key publication can still be in flight when the gate opens.
    pool.stop();
    for (const auto& stats : worker_stats) {
        registration_stats.cached_state_groups += stats.cached_state_groups;
        registration_stats.locked_state_groups += stats.locked_state_groups;
        registration_stats.sampled_groups += stats.sampled_groups;
        registration_stats.allocator_lock_wait += stats.allocator_lock_wait;
        registration_stats.allocator_check += stats.allocator_check;
        registration_stats.master_write += stats.master_write;
    }
    recovery.processed =
        std::accumulate(recovery.completed_in_batch.begin(),
                        recovery.completed_in_batch.end(), size_t{0});
    recovery.restored = restored.load();
    recovery.discarded = discarded.load();
    metrics.set_dfs_bucket_recovery_progress(recovery.processed,
                                             candidates.size());
    if (!can_register()) return std::nullopt;
    const size_t skipped = candidates.size() - recovery.processed;
    if (skipped != 0) {
        // Fence unfinished keys before opening writes. The DFS metadata
        // thread durably removes them and releases each key fence.
        const auto pending =
            std::span<const ImmutableBucketAllocator::RecoveredReplica>(
                candidates);
        for (size_t batch = 0; batch < batches; ++batch) {
            if (!can_register()) return std::nullopt;
            const size_t start = batch * kBatchSize;
            const size_t count =
                std::min(kBatchSize, candidates.size() - start);
            const size_t done = recovery.completed_in_batch[batch];
            if (!discard(pending.subspan(start + done, count - done))) {
                return std::nullopt;
            }
        }
    }
    LOG_IF(WARNING, skipped != 0)
        << "DFS bucket recovery skipped replicas after the deadline, skipped="
        << skipped << ", candidates=" << candidates.size();
    allocator.FinishRecoveredReplicaRegistration();
    log_summary(workers, skipped);
    recovery.candidates =
        std::vector<ImmutableBucketAllocator::RecoveredReplica>{};
    recovery.candidate_state_version.reset();
    recovery.completed_in_batch = std::vector<size_t>{};
    return skipped;
}

UUID MasterService::GetDfsMasterEpoch() const {
    if (!DfsReadAllowed() || bucket_allocator_ == nullptr) {
        return {};
    }
    const auto* epoch = dfs_snapshot_epoch_.load(std::memory_order_acquire);
    // Acquiring a new snapshot also observes the root replacement barrier.
    // Check read access again so the recovery phase still gates this epoch.
    return epoch && DfsReadAllowed() ? *epoch : UUID{};
}

auto MasterService::GetDfsBucketSnapshot(
    const UUID& client_id, const UUID& last_epoch, uint64_t last_version)
    -> tl::expected<DfsBucketSnapshotResponse, ErrorCode> {
    (void)client_id;
    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    const UUID current_epoch = GetDfsMasterEpoch();
    if (current_epoch == UUID{} || bucket_allocator_ == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    auto snapshot = bucket_allocator_->GetBucketIdSnapshot();
    if (!snapshot) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    DfsBucketSnapshotResponse response;
    response.epoch = current_epoch;
    response.version = snapshot->version;
    response.heartbeat_interval_seconds =
        dfs_heartbeat_interval_seconds_.load(std::memory_order_acquire);
    response.batch_timeout_fixed_ms =
        dfs_batch_timeout_fixed_ms_.load(std::memory_order_acquire);
    response.unchanged = last_epoch == current_epoch &&
                         last_version == snapshot->version;
    if (!response.unchanged) response.bucket_ids = snapshot->bucket_ids;
    LOG(INFO) << "Returned DFS bucket snapshot, version=" << response.version
              << ", unchanged=" << response.unchanged
              << ", bucket_count=" << response.bucket_ids.size();
    return response;
}

bool MasterService::PrepareDfsRootForInitialization(
    const DistributedStorageConfig& dfs_config) {
    {
        const DfsIdentityRootFd root_fd(dfs_config.fsdir);
        const bool root_allowed =
            root_fd.get() >= 0 &&
            ValidateDfsRootFilesystem(dfs_config.fsdir, root_fd.get());
        if (root_allowed && dfs_root_identity_before_publish_hook_) {
            dfs_root_identity_before_publish_hook_();
        }
        if (!root_allowed ||
            !DfsRootMountMatches(dfs_config.fsdir, root_fd.get()) ||
            !EnsureDfsRootIdentity(dfs_config.fsdir, cluster_id_,
                                   dfs_root_identity_, root_fd.get()) ||
            !DfsRootMountMatches(dfs_config.fsdir, root_fd.get()) ||
            !ValidateDfsRootFilesystem(dfs_config.fsdir) ||
            ReadExpectedDfsRootFile(
                dfs_config.fsdir + "/" + kDfsRootIdentityFileName,
                dfs_root_identity_) != DfsRootFileStatus::kMatch) {
            enable_dfs_ = false;
            dfs_retry_needed_.store(true, std::memory_order_release);
            return false;
        }
    }

    std::string probe_error;
    if (!ProbeDfsRootWritable(dfs_config.fsdir, probe_error)) {
        static DfsLogLimiter probe_log_limiter;
        if (auto suppressed = probe_log_limiter.ShouldLog()) {
            LOG(ERROR) << "DFS root write preflight failed; skipping allocator "
                          "recovery, root="
                       << dfs_config.fsdir << ", error=" << probe_error
                       << ", suppressed=" << *suppressed;
        }
        enable_dfs_ = false;
        dfs_retry_needed_.store(true, std::memory_order_release);
        return false;
    }
    return true;
}

void MasterService::RunLowUtilizationDfsEviction() {
    const bool low_utilization_enabled =
        dfs_bucket_low_utilization_threshold_ > 0.0 &&
        dfs_bucket_low_utilization_evictions_per_tick_ > 0;
    if (low_utilization_enabled) {
        (void)RunBucketDfsEvictionInternal(
            /*force_one=*/false, std::nullopt,
            dfs_bucket_low_utilization_threshold_,
            dfs_bucket_low_utilization_evictions_per_tick_,
            dfs_bucket_low_utilization_attempts_per_tick_);
    }
}

}  // namespace mooncake
