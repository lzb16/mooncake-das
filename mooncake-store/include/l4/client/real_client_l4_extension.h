#pragma once

// Companion object for RealClient (L4 decoupling, pattern A: companion pimpl +
// single friend).
//
// The extension is created unconditionally at construction. It owns the bucket
// DFS read pipeline (session prefetch buffers, H2D stream pool, read chunk
// planning and the bucket range-read kernel) plus the L4-specific batch put,
// batch upsert and asynchronous DFS write state.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

// The cache member needs the complete PrefetchedSessionBuffer type
// (std::unordered_map does not admit incomplete value types), hence the
// dependency on the full RealClient declaration.
#include "real_client.h"
#include "types.h"

namespace mooncake {

namespace l4 {

class DfsH2dStreamPool;

/**
 * @brief Single companion object owned by RealClient.
 *
 * The real client delegates the bucket DFS read pipeline and L4-specific
 * write work through this object.
 */
class RealClientL4Extension {
   public:
    explicit RealClientL4Extension(RealClient* client);
    ~RealClientL4Extension();

    // Disable copy and move
    RealClientL4Extension(const RealClientL4Extension&) = delete;
    RealClientL4Extension& operator=(const RealClientL4Extension&) = delete;

    /**
     * @brief Shutdown hook invoked from RealClient's destructor.
     */
    void OnRealClientStop();

    // ---- DFS read lifecycle hooks (called from RealClient) ----

    /** @brief Installs the H2D stream pool and reopens the lifecycle region. */
    void OnRealClientSetup(int dfs_h2d_streams);

    /** @brief Records the DFS read chunk size and the prefetch arena state
     * once FileStorage has been configured. */
    void OnFileStorageConfigured(bool enable_dfs_prefetch,
                                 uint64_t read_chunk_size);

    /** @brief Marks the lifecycle region as shutting down, releases the H2D
     * stream pool, detaches every session prefetch buffer and returns the
     * exclusive lifecycle lock. The caller holds the lock until teardown
     * completes. */
    // Detaches the session prefetch buffers into \p detached (owned by the
    // caller, released when its teardown scope ends) and returns the
    // lifecycle lock held exclusively.
    std::unique_lock<std::shared_mutex> BeginDfsReadShutdown(
        std::vector<std::shared_ptr<BufferHandle>>& detached);

    /** @brief Lifecycle mutex taken in shared mode by DFS readers. */
    std::shared_mutex& DfsReadLifecycleMutex();

    /** @brief True once BeginDfsReadShutdown() has run (read while holding
     * the lifecycle mutex). */
    bool DfsReadShuttingDown() const;
    bool HasDfsReadStreamPool() const {
        return dfs_h2d_stream_pool_ != nullptr;
    }

    // ---- Session prefetch buffer hooks (session_mutex_ held by caller) ----
    void DetachSessionPrefetchBuffers(
        const std::vector<std::string>& keys,
        std::vector<std::shared_ptr<BufferHandle>>& detached);
    void CollectOrphanedSessionPrefetchBuffers(
        SessionRangeReadContext& context,
        std::vector<std::shared_ptr<BufferHandle>>& detached);

    // ---- Bucket DFS read entry (single Guard target) ----
    // The caller must hold DfsReadLifecycleMutex() (shared) and has already
    // rejected a closed or shutting-down client; the handler does not lock.
    // trace_id is minted by the range-read entry and shared by its summary
    // line and the chunk logs emitted here.
    // requests is non-const only because the chunk kernel indexes the batch
    // through non-const request pointers (the interface the session prefetch
    // path already uses); no request field is modified and the vector is
    // borrowed in place rather than copied under the lifecycle lock.
    void BucketDfsReadHandler(std::vector<SessionRangeReadRequest>& requests,
                              std::vector<int>& results, uint64_t trace_id);

    // ---- RealClient public API forwarding ----
    void SetDfsReadChunkSize(size_t chunk_size);
    bool PrefetchArenaAvailable() const;
    bool DisablePrefetch();
    std::shared_ptr<BufferHandle> AllocatePrefetchArenaRegion(size_t size,
                                                             size_t alignment);
    template <bool Grouped>
    std::vector<int> PrefetchSessionKeys(
        const std::vector<std::string>& keys,
        const std::vector<size_t>* request_ids);
    std::vector<std::vector<int>> BatchGetSessionPrefetchBatchInternal(
        const std::vector<std::vector<std::string>>& requests);

    /** @brief Session prefetch buffer cache; exposed for tests. */
    std::unordered_map<std::string, PrefetchedSessionBuffer>& prefetch_cache();

    /** @brief False when the prefetched buffer cached for key cannot be
     * paired with the refreshed session (session_mutex_ held by caller). */
    bool PrefetchedSessionBufferCompatible(
        const std::string& key, const QueryResult& current_session,
        const QueryResult& refreshed_session);

    // Test-only seam: invoked by session prefetch once before the read
    // lifecycle lock (after_snapshot=false) and once after its lifecycle-
    // locked mode snapshot (after_snapshot=true), both before the session
    // lock, so a test can hold a prefetch at either point while a teardown
    // runs concurrently.
    static void SetSessionPrefetchStageHookForTesting(
        std::function<void(bool after_snapshot)> hook);

   private:
    class DfsAsyncScatterContext;

    void ProcessSessionDiskDfsReads(
        const std::vector<SessionRangeReadRequest*>& entries,
        std::vector<int>& results);
    void DetachDfsPrefetchBuffers(
        std::vector<std::shared_ptr<BufferHandle>>& detached_prefetch_buffers);
    void CollectOrphanedDfsPrefetchBuffers(
        bool prefetch_cache_enabled, SessionRangeReadContext& context,
        std::vector<std::shared_ptr<BufferHandle>>& detached_prefetch_buffers);
    std::vector<std::vector<SessionRangeReadRequest*>> PlanDfsReadChunks(
        const std::vector<SessionRangeReadRequest*>& entries,
        size_t chunk_limit_bytes, size_t& request_planned_bytes);
    template <bool Grouped = false>
    ErrorCode execute_session_dfs_range_reads_batch(
        std::vector<SessionRangeReadRequest*>& entries,
        std::vector<int>& results, uint64_t trace_id, bool prefetch_only,
        size_t chunk_index, size_t chunk_count, size_t chunk_limit_bytes,
        size_t request_planned_bytes,
        const std::vector<size_t>* request_ids = nullptr,
        const std::vector<size_t>* key_indices = nullptr);

    RealClient* client_;  // non-owning

    // Bucket DFS read state migrated from RealClient.
    std::unordered_map<std::string, PrefetchedSessionBuffer>
        get_session_prefetch_cache_;
    std::atomic<bool> prefetch_arena_available_{false};
    size_t dfs_read_chunk_size_ = size_t{1} << 30;
    mutable std::shared_mutex dfs_read_lifecycle_mutex_;
    bool dfs_read_shutting_down_ = false;
    std::unique_ptr<DfsH2dStreamPool> dfs_h2d_stream_pool_;
};

}  // namespace l4
}  // namespace mooncake
