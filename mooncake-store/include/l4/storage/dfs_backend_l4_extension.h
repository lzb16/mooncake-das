#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <vector>

#include "types.h"
#include "ylt/util/tl/expected.hpp"

namespace mooncake {

class DistributedStorageBackend;
struct DfsReadRequest;
struct DfsRootBinding;
struct DfsWriteRequest;
struct DfsWriteStageTimings;

namespace l4::storage {

/**
 * @brief Single companion object owned by DistributedStorageBackend.
 *
 * Owns the bucket-mode DFS read pipeline: admission limiting, the backend-wide
 * timeout latch, timed asynchronous reads and the bucket epoch / root guarded
 * batch read.
 */
class DistributedStorageBackendL4Extension {
   public:
    explicit DistributedStorageBackendL4Extension(
        DistributedStorageBackend* backend, uint64_t batch_timeout_fixed_ms);
    ~DistributedStorageBackendL4Extension();

    DistributedStorageBackendL4Extension(
        const DistributedStorageBackendL4Extension&) = delete;
    DistributedStorageBackendL4Extension& operator=(
        const DistributedStorageBackendL4Extension&) = delete;

    void SetBatchTimeoutFixedMs(uint64_t timeout_ms);
    uint64_t GetBatchTimeoutFixedMs() const;

    /** @brief Sets or clears the backend-wide DFS read timeout latch. A
     * successful read probe clears the latch. */
    void SetDfsReadTimedOut(bool timed_out);

    /**
     * @brief Bucket-mode DFS read: admission control, timeout latch and the
     * timed / blocking / object-storage read paths.
     */
    std::vector<tl::expected<void, ErrorCode>> BucketBatchRead(
        const std::vector<DfsReadRequest>& requests);

    /**
     * @brief Bucket-mode / object-storage DFS write: initialization check,
     * object-storage branch, epoch acquisition, root identity fencing and the
     * bucket batch write (with stage timings).
     */
    std::vector<tl::expected<void, ErrorCode>> BucketBatchWrite(
        const std::vector<DfsWriteRequest>& requests,
        DfsWriteStageTimings* timings);

    /** @brief Observe an epoch before using its bucket locations; the
     * returned guard keeps a heartbeat or another request from changing
     * epochs during I/O. */
    tl::expected<std::shared_lock<std::shared_mutex>, ErrorCode>
    AcquireBucketEpoch(const UUID& epoch);

    /** @brief Root identity fencing (both overloads); forwarded from
     * DistributedStorageBackend::ValidateRootIdentity. */
    tl::expected<void, ErrorCode> ValidateRootIdentity(
        const UUID& guarded_epoch = {});
    tl::expected<void, ErrorCode> ValidateRootIdentity(
        const DfsRootBinding& binding, const std::string& root);

   private:
    std::vector<tl::expected<void, ErrorCode>> BatchReadInternal(
        const std::vector<DfsReadRequest>& requests);
    std::vector<tl::expected<void, ErrorCode>> BatchReadBlocking(
        const std::vector<DfsReadRequest>& requests);
    std::vector<tl::expected<void, ErrorCode>> BatchReadTimed(
        const std::vector<DfsReadRequest>& requests,
        std::chrono::steady_clock::time_point request_start,
        uint64_t total_bytes, uint64_t inflight_bytes, uint64_t timeout_ms,
        std::chrono::steady_clock::time_point deadline);
    void BatchReadBucket(
        const std::vector<DfsReadRequest>& requests,
        std::vector<tl::expected<void, ErrorCode>>& results,
        std::chrono::steady_clock::time_point timing_start);
    std::vector<tl::expected<void, ErrorCode>> BatchWriteBucket(
        const std::vector<DfsWriteRequest>& requests,
        DfsWriteStageTimings* timings);

    ErrorCode AcquireInflightReadUntil(
        uint64_t bytes, std::chrono::steady_clock::time_point deadline);
    void ReleaseInflightRead(uint64_t bytes);

    DistributedStorageBackend* backend_;  // non-owning

    // Read admission / timeout state migrated from DistributedStorageBackend.
    std::atomic<uint64_t> batch_timeout_fixed_ms_;
    std::atomic<bool> dfs_read_timed_out_{false};
    mutable std::mutex inflight_read_mutex_;
    std::condition_variable inflight_read_cv_;
    uint64_t inflight_read_batches_{0};
    uint64_t inflight_read_bytes_{0};
};

}  // namespace l4::storage
}  // namespace mooncake
