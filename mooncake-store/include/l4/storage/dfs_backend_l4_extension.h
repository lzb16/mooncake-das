#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

#include "types.h"
#include "ylt/util/tl/expected.hpp"

namespace mooncake {

class DistributedStorageBackend;
struct DfsReadRequest;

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
