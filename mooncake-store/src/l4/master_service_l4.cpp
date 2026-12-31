#include "master_service.h"
#include "master_metric_manager.h"
#include "l4/master/master_l4_extension.h"
#include "l4/master/dfs_root_guard_types.h"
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

using l4::MasterL4Extension;

thread_local std::string MasterService::dfs_last_tuning_error_;

bool MasterService::ValidateDfsRootFilesystem(const std::string& root,
                                              int root_fd) const {
    // Delegated to MasterDfsRootGuardRunner.
    return l4_ext_->ValidateDfsRootFilesystem(root, root_fd);
}

bool MasterService::PublishDfsRootIdentity(const std::string& root,
                                           const std::string& identity) {
    // Delegated to MasterDfsRootGuardRunner (function body migrated;
    // helpers promoted to l4/master/dfs_root_guard_types.h).
    return l4_ext_->PublishDfsRootIdentity(root, identity);
}

bool MasterService::InitializeDfsRootGuard(const std::string& root,
                                           const std::string& identity) {
    // Delegated to MasterDfsRootGuardRunner (function body migrated;
    // helpers SyncDfsRootDirectory/EnsureDfsProbeDirectory promoted to
    // dfs_root_guard_types.h).
    return l4_ext_->InitializeDfsRootGuard(root, identity);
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
    if (!l4_ext_->TryBeginDfsRootRecovery()) {
        return false;
    }
    enable_dfs_.store(false, std::memory_order_release);
    // RAII reset: release the flag on any return path (byte-identical to the
    // former inline atomic store in RecoveryFlagReset's destructor).
    struct RecoveryFlagReset {
        l4::MasterL4Extension* ext;
        ~RecoveryFlagReset() { ext->ResetDfsRootRecovery(); }
    } recovery_flag_reset{l4_ext_.get()};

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
        l4::ReadExpectedDfsRootFile(identity_path, identity);
    if (identity_status == l4::DfsRootFileStatus::kInvalid) {
        LOG(ERROR) << "Replacement DFS root carries a conflicting identity; "
                      "refusing recovery, root="
                   << root;
        return false;
    }
    if (identity_status == l4::DfsRootFileStatus::kIoError) {
        LOG(ERROR) << "Failed to inspect replacement DFS root identity, root="
                   << root;
        return false;
    }

    const std::string marker_path = root + "/" + kDfsRootMarkerFileName;
    const std::string marker_contents(kDfsRootMarkerPayload,
                                      sizeof(kDfsRootMarkerPayload) - 1);
    const auto marker_status =
        l4::ReadExpectedDfsRootFile(marker_path, marker_contents);
    if (marker_status == l4::DfsRootFileStatus::kInvalid) {
        LOG(ERROR) << "Replacement DFS root carries a conflicting marker; "
                      "refusing recovery, root="
                   << root;
        return false;
    }
    if (marker_status == l4::DfsRootFileStatus::kIoError) {
        LOG(ERROR) << "Failed to inspect replacement DFS root marker, root="
                   << root;
        return false;
    }

    // The root marker is created by the allocator, independently of the
    // identity. If only the identity was copied into a newly created root,
    // the missing marker proves that the old bucket generation is gone.
    bool root_lost_data = identity_status == l4::DfsRootFileStatus::kMissing ||
                          marker_status == l4::DfsRootFileStatus::kMissing;
    auto* current_allocator = l4_ext_->GetBucketAllocator();
    if (!root_lost_data && current_allocator &&
        current_allocator->IsInitialized()) {
        const auto snapshot = current_allocator->GetBucketIdSnapshot();
        if (!snapshot) {
            LOG(ERROR) << "Failed to inspect bucket generation while "
                          "recovering replacement DFS root, root="
                       << root;
            return false;
        }
        for (const int64_t bucket_id : snapshot->bucket_ids) {
            if (l4_ext_->GetBucketAllocator()->IsBucketEvicting(bucket_id)) continue;
            const auto present =
                l4_ext_->GetBucketAllocator()->IsBucketDataFilePresent(bucket_id);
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
                if (l4_ext_->GetBucketAllocator()->DiscardMissingBucketIfEmpty(bucket_id)) {
                    LOG(WARNING)
                        << "Replacement DFS root is missing empty bucket "
                        << bucket_id
                        << "; discarded it without invalidating live DFS "
                           "replicas, root="
                        << root;
                    continue;
                }
                // Logical eviction may have committed after the snapshot/check.
                if (l4_ext_->GetBucketAllocator()->IsBucketEvicting(bucket_id)) continue;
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
        std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
        root_lost_data =
            root_lost_data || l4_ext_->IsDfsRootReplacementLostData();
        l4_ext_->SetDfsRootReplacementLostData(root_lost_data);
    }
    if (identity_status == l4::DfsRootFileStatus::kMissing &&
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
                       << root << " role=master pid=" << ::getpid()
                       << ", config={" << config.FormatStr() << "}";
            return false;
        }
        // Root recovery already rejects tuning requests. Snapshot any tuning
        // completed before it closed access.
        std::optional<DfsBucketTuning> runtime_tuning;
        std::optional<int64_t> runtime_max_bucket_count;
        {
            std::lock_guard<std::mutex> lock(l4_ext_->DfsRuntimeTuningMutexRef());
            runtime_tuning = dfs_runtime_tuning_;
            runtime_max_bucket_count = l4_ext_->DfsRuntimeMaxBucketCountRef();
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
        auto& retired = l4_ext_->RetiredDfsAllocatorsRef();
        retired.reserve(retired.size() + 1);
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
            auto old_allocator = l4_ext_->TakeDfsAllocatorOwner();
            auto* replacement_ptr = replacement_allocator.get();
            // Copy (not move): replacement_allocator is consulted again below
            // to decide whether async bucket metadata recovery must start.
            l4_ext_->SetDfsAllocatorOwner(replacement_allocator);
            l4_ext_->SetBucketAllocator(replacement_ptr);
            l4_ext_->SetDfsAllocator(replacement_ptr);
            l4_ext_->RetiredDfsAllocatorsRef().push_back(
                std::move(old_allocator));
        }
        l4_ext_->SetDfsSnapshotEpoch(std::move(pending_epoch));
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
    if (l4_ext_->IsDfsRetryNeeded()) return;
    std::string root;
    std::string identity;
    uint64_t expected_device = 0;
    uint64_t expected_inode = 0;
    bool recovery_needed = false;
    bool identity_repair_pending = false;
    {
        std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
        if (!l4_ext_->IsDfsRootGuardReady() ||
            (!enable_dfs_.load(std::memory_order_acquire) &&
             dfs_recovery_phase_.load(std::memory_order_acquire) ==
                 DfsRecoveryPhase::kInactive &&
             !l4_ext_->IsDfsRootRecoveryNeeded() &&
             !l4_ext_->IsDfsRootIdentityRepairPending())) {
            return;
        }
        root = l4_ext_->GetDfsRootGuardPath();
        identity = l4_ext_->GetDfsRootGuardIdentity();
        expected_device = l4_ext_->GetDfsRootGuardDevice();
        expected_inode = l4_ext_->GetDfsRootGuardInode();
        recovery_needed = l4_ext_->IsDfsRootRecoveryNeeded();
        identity_repair_pending = l4_ext_->IsDfsRootIdentityRepairPending();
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
            std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
            l4_ext_->SetDfsRootRecoveryNeeded(true);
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
    if (actual_device != expected_device && !l4_ext_->HasBucketAllocator()) {
        enable_dfs_.store(false, std::memory_order_release);
        {
            std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
            l4_ext_->SetDfsRootRecoveryNeeded(true);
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
            std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
            l4_ext_->SetDfsRootRecoveryNeeded(true);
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
        switch (l4::ReadExpectedDfsRootFile(path, expected)) {
            case l4::DfsRootFileStatus::kMatch:
                return true;
            case l4::DfsRootFileStatus::kMissing:
                if (std::string_view(filename) == kDfsRootIdentityFileName
                        ? PublishDfsRootIdentity(parent, expected)
                        : l4::PublishExpectedDfsRootFile(parent, path, expected)) {
                    LOG(WARNING) << "Recreated missing DFS root file " << path;
                    return true;
                }
                LOG(ERROR) << "Failed to recreate missing DFS root file "
                           << path;
                return false;
            case l4::DfsRootFileStatus::kInvalid:
                LOG(ERROR) << "DFS root file has unexpected contents; "
                              "refusing to overwrite "
                           << path;
                return false;
            case l4::DfsRootFileStatus::kIoError:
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
          l4::ReadExpectedDfsRootFile(root + "/" + kDfsRootIdentityFileName,
                                  identity) != l4::DfsRootFileStatus::kMatch))) {
        std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
        enable_dfs_.store(false, std::memory_order_release);
        // A failed identity write does not prove that the bucket generation
        // was lost. Retry in place instead of entering replacement recovery.
        l4_ext_->SetDfsRootIdentityRepairPending(true);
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
        if (!l4::EnsureDfsProbeDirectory(root, directory_name)) {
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
        std::lock_guard lock(l4_ext_->DfsRootGuardMutexRef());
        l4_ext_->SetDfsRootIdentityRepairPending(false);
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
    if (cleanup_now >= l4_ext_->NextDfsHealthProbeCleanupRef()) {
        try {
            dfs_probe_gc::CleanupRound(root, l4_ext_->GetDfsHealthProbeTtl(),
                                      l4_ext_->DfsHealthProbeInitialScanPendingRef());
        } catch (const std::exception& e) {
            LOG(WARNING) << "DFS write-probe cleanup threw, root=" << root
                         << ", error=" << e.what();
        } catch (...) {
            LOG(WARNING) << "DFS write-probe cleanup threw, root=" << root
                         << ", error=unknown exception";
        }
        l4_ext_->NextDfsHealthProbeCleanupRef() =
            std::chrono::steady_clock::now() +
            l4_ext_->GetDfsHealthProbeCleanupInterval();
    }
}

void MasterService::RefreshDfsMetrics() const {
    uint64_t capacity = 0;
    uint64_t used = 0;
    if (l4_ext_->HasDfsAllocator() && l4_ext_->GetDfsAllocator()->IsInitialized()) {
        capacity = l4_ext_->GetDfsAllocator()->GetTotalCapacity();
        used = l4_ext_->GetDfsAllocator()->GetUsedBytes();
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

uint32_t MasterService::GetDfsHeartbeatInterval() const {
    return l4_ext_->GetDfsHeartbeatIntervalSeconds();
}

uint64_t MasterService::GetDfsBatchTimeoutFixedMs() const {
    return l4_ext_->GetDfsBatchTimeoutFixedMs();
}

tl::expected<int64_t, ErrorCode> MasterService::GetDfsMaxBucketCount() const {
    auto* allocator = l4_ext_->GetBucketAllocator();
    if (!allocator) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!DfsReadAllowed() || !allocator->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return allocator->GetMaxBucketCount();
}

tl::expected<int64_t, ErrorCode> MasterService::SetDfsMaxBucketCount(
    int64_t new_max_bucket_count) {
    std::unique_lock<std::mutex> runtime_tuning_lock(
        l4_ext_->DfsRuntimeTuningMutexRef());
    if (!l4_ext_->HasBucketAllocator()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!DfsReadAllowed() || !l4_ext_->GetBucketAllocator()->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto* allocator = l4_ext_->GetBucketAllocator();
    const auto result = allocator->SetMaxBucketCount(new_max_bucket_count);
    if (!result) {
        return tl::make_unexpected(result.error());
    }
    l4_ext_->DfsRuntimeMaxBucketCountRef() = new_max_bucket_count;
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
    return l4_ext_->ExchangeDfsHeartbeatIntervalSeconds(new_interval_seconds);
}

uint64_t MasterService::SetDfsBatchTimeoutFixedMs(uint64_t new_timeout_ms) {
    const uint64_t old_timeout_ms =
        l4_ext_->ExchangeDfsBatchTimeoutFixedMs(new_timeout_ms);
    LOG(INFO) << "Updated DFS batch timeout fixed budget from "
              << old_timeout_ms << "ms to " << new_timeout_ms
              << "ms role=master pid=" << ::getpid();
    return old_timeout_ms;
}

uint8_t MasterService::GetDfsFilterMode() const {
    return l4_ext_->GetDfsFilterMode();
}

tl::expected<uint8_t, ErrorCode> MasterService::SetDfsFilterMode(
    uint8_t new_filter_mode) {
    if (new_filter_mode > 1) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const uint8_t old_value =
        l4_ext_->ExchangeDfsFilterMode(new_filter_mode);
    LOG(INFO) << "action=set_dfs_filter_mode, old_value="
              << static_cast<unsigned int>(old_value)
              << ", new_value="
              << static_cast<unsigned int>(new_filter_mode);
    return old_value;
}

tl::expected<MasterService::DfsBucketTuning, ErrorCode>
MasterService::GetDfsBucketTuning() const {
    if (!l4_ext_->HasBucketAllocator()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!l4_ext_->GetBucketAllocator()->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto current = l4_ext_->GetBucketAllocator()->GetRuntimeTuning();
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
        l4_ext_->DfsRuntimeTuningMutexRef());
    if (!l4_ext_->HasBucketAllocator()) {
        dfs_last_tuning_error_ = "DFS bucket allocator is not configured";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (!l4_ext_->GetBucketAllocator()->IsInitialized()) {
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
    auto result = l4_ext_->GetBucketAllocator()->ApplyRuntimeTuning(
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
    return l4_ext_->HasBucketAllocator() && l4_ext_->GetBucketAllocator()->HasBucketCreateWorkers();
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchPutEndWithGeneration(
    const UUID& client_id, const std::vector<ObjectMetaV2>& object_metas,
    const TenantId& tenant_id, ReplicaType replica_type) {
    ImmutableBucketAllocator::BatchScope scope(l4_ext_->GetBucketAllocator());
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
    ImmutableBucketAllocator::BatchScope scope(l4_ext_->GetBucketAllocator());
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
    auto* source_allocator = l4_ext_->GetBucketAllocator();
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


tl::expected<bool, ErrorCode> MasterService::IsDfsBucketDataFilePresent(
    int64_t bucket_id) const {
    if (!l4_ext_->HasBucketAllocator()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return l4_ext_->GetBucketAllocator()->IsBucketDataFilePresent(bucket_id);
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchInvalidateDfsBuckets(
    const UUID& client_id, const std::vector<DfsMissingBucketReport>& reports,
    const TenantId& tenant_id) {
    (void)client_id;
    assert(tenant_id.IsValid());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(reports.size());
    auto* allocator = l4_ext_->GetBucketAllocator();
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
        if (allocator == l4_ext_->GetBucketAllocator()) {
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
    auto* allocator = l4_ext_->GetBucketAllocator();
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
        if (allocator != l4_ext_->GetBucketAllocator()) break;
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
    ImmutableBucketAllocator::RecoveryCandidates candidates;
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
    const bool retry_needed = l4_ext_->IsDfsRetryNeeded();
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
    const auto* allocator = l4_ext_->GetBucketAllocator();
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
    const auto* allocator = l4_ext_->GetBucketAllocator();
    return allocator && allocator->HasPendingRecoveryDiscards();
}

bool MasterService::DfsRecoveryCleanupUnsafe() const {
    const auto* allocator = l4_ext_->GetBucketAllocator();
    return allocator && allocator->RecoveryCleanupUnsafe();
}

uint8_t MasterService::DfsAccessMask() const {
    const auto phase = dfs_recovery_phase_.load(std::memory_order_acquire);
    if (!enable_dfs_.load(std::memory_order_acquire) ||
        l4_ext_->IsDfsRootRecoveryInProgress()) {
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
    if (!allocator || allocator.get() != l4_ext_->GetBucketAllocator()) return;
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
        if (!l4_ext_->IsDfsRootGuardReady() || dfs_root_recovery_needed_ ||
            l4_ext_->IsDfsRootIdentityRepairPending()) return true;
    }
    // Drain any in-flight snapshot before collecting dirty buckets again.
    dfs_metadata_flush_worker_->Stop();
    try {
        if (finish_writes && allocator.IsInitialized()) {
            if (recovery->candidates.Entries().empty()) {
                recovery->candidates = allocator.TakeRecoveryCandidates();
            }
            const auto candidates = recovery->candidates.Entries();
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
                    if (MayHaveBeenWrittenDuringDfsRecovery(candidates[i].Key())) {
                        allocator.DiscardUnregisteredRecoveredReplicas(
                            candidates.subspan(i, 1));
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
                    enable_dfs_.store(l4_ext_->IsDfsRootGuardReady() &&
                                          !dfs_root_recovery_needed_ &&
                                          !l4_ext_->IsDfsRootIdentityRepairPending(),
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
        enable_dfs_.store(registered && l4_ext_->IsDfsRootGuardReady() &&
                              !dfs_root_recovery_needed_ &&
                              !l4_ext_->IsDfsRootIdentityRepairPending(),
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
    if (recovery.candidates.Entries().empty()) {
        recovery.candidates =
            allocator.TakeRecoveryCandidates(&recovery.candidate_state_version);
    }
    auto candidates = recovery.candidates.Entries();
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
        if (!discard(candidates)) return std::nullopt;
        allocator.FinishRecoveredReplicaRegistration();
        recovery.candidates = {};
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
        recovery.candidates = {};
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
        const bool root_ready = l4_ext_->IsDfsRootGuardReady() &&
                                !dfs_root_recovery_needed_ &&
                                !l4_ext_->IsDfsRootIdentityRepairPending();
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
        [&](const ImmutableBucketAllocator::RecoveredReplicaRef& entry,
            ReplicaState state, uint64_t state_version) {
            MetadataAccessorRW key(this, tenant, entry.Key(),
                                   MetadataAccessorRW::TryCreateKey{});
            if (!key.HoldsKey()) return RegistrationResult::kRetry;

            if (!allocator.IsRecoveredReplicaStateVersionCurrent(
                    state_version)) {
                state = allocator.GetRecoveredReplicaState(entry);
            }
            if (state == ReplicaState::kFrozen) {
                if (allocator.HasPendingRecoveryDiscard(entry.Key())) {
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
            const auto descriptor = entry.Descriptor();
            if (key.IsPublished()) {
                const auto& metadata = key.Get();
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
            if (MayHaveBeenWrittenDuringDfsRecovery(entry.Key())) {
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
            replicas.emplace_back(descriptor, ReplicaStatus::COMPLETE);
            key.Publish(UUID{}, std::chrono::system_clock::now(),
                        descriptor.object_size, std::move(replicas),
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
                                    const auto group = candidates.subspan(
                                        group_start, group_size);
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
                                               candidates[i].Key());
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
        for (size_t batch = 0; batch < batches; ++batch) {
            if (!can_register()) return std::nullopt;
            const size_t start = batch * kBatchSize;
            const size_t count =
                std::min(kBatchSize, candidates.size() - start);
            const size_t done = recovery.completed_in_batch[batch];
            if (!discard(candidates.subspan(start + done, count - done))) {
                return std::nullopt;
            }
        }
    }
    LOG_IF(WARNING, skipped != 0)
        << "DFS bucket recovery skipped replicas after the deadline, skipped="
        << skipped << ", candidates=" << candidates.size();
    allocator.FinishRecoveredReplicaRegistration();
    log_summary(workers, skipped);
    recovery.candidates = {};
    recovery.candidate_state_version.reset();
    recovery.completed_in_batch = std::vector<size_t>{};
    return skipped;
}

UUID MasterService::GetDfsMasterEpoch() const {
    if (!DfsReadAllowed() || !l4_ext_->HasBucketAllocator()) {
        return {};
    }
    const auto* epoch = l4_ext_->LoadDfsSnapshotEpoch();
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
    if (current_epoch == UUID{} || !l4_ext_->HasBucketAllocator()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    auto snapshot = l4_ext_->GetBucketAllocator()->GetBucketIdSnapshot();
    if (!snapshot) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    DfsBucketSnapshotResponse response;
    response.epoch = current_epoch;
    response.version = snapshot->version;
    response.heartbeat_interval_seconds =
        l4_ext_->GetDfsHeartbeatIntervalSeconds();
    response.batch_timeout_fixed_ms =
        l4_ext_->GetDfsBatchTimeoutFixedMs();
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
    // Delegated to MasterDfsRootGuardRunner (function body migrated;
    // ProbeDfsRootWritable promoted to dfs_root_guard_types.h).
    return l4_ext_->PrepareDfsRootForInitialization(dfs_config);
}

void MasterService::RunLowUtilizationDfsEviction() {
    const bool low_utilization_enabled =
        l4_ext_->GetDfsBucketLowUtilizationThreshold() > 0.0 &&
        l4_ext_->GetDfsBucketLowUtilizationEvictionsPerTick() > 0;
    if (low_utilization_enabled) {
        (void)RunBucketDfsEvictionInternal(
            /*force_one=*/false, std::nullopt,
            l4_ext_->GetDfsBucketLowUtilizationThreshold(),
            l4_ext_->GetDfsBucketLowUtilizationEvictionsPerTick(),
            l4_ext_->GetDfsBucketLowUtilizationAttemptsPerTick());
    }
}

}  // namespace mooncake
