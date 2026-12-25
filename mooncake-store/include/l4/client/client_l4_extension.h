#pragma once

// Companion object for Client (L4 decoupling, pattern A: companion pimpl +
// single friend).
//
// The extension is created unconditionally at construction and owns L4-specific
// bucket put, batch write, asynchronous DFS write, and staging buffer state.

#include <functional>
#include <memory>
#include <vector>

#include "types.h"
#include "replica.h"
#include "ylt/util/tl/expected.hpp"

namespace mooncake {

class Client;
class QueryResult;
struct ReplicateConfig;

namespace l4 {

/**
 * @brief Single companion object owned by Client.
 *
 * The client delegates L4-specific write work through this object. It is the
 * only friend the extension uses to reach Client internals; no L4-specific
 * mutex/thread/map is added to the mainline class.
 */
class ClientL4Extension {
   public:
    explicit ClientL4Extension(Client* client);
    ~ClientL4Extension();

    // Disable copy and move
    ClientL4Extension(const ClientL4Extension&) = delete;
    ClientL4Extension& operator=(const ClientL4Extension&) = delete;

    /**
     * @brief Shutdown hook invoked from Client's destructor.
     *
     * Provides the shutdown hook for L4-owned client state before Client is
     * torn down.
     */
    void OnClientStop();

    /**
     * @brief Returns true when DFS writes take the L4 bucket path.
     *
     * True iff the client's DFS storage backend uses the bucket allocator.
     * Client::SubmitDfsWrites() and Client::SubmitDfsWriteChunk() query this
     * instead of inlining the allocator type check.
     */
    bool ShouldHandleDfsWrites() const;

    /**
     * @brief Whether a missing DFS allocation may degrade to memory-only
     * success.
     *
     * Bucket allocator policy: the master may hand out memory-only replicas
     * when DFS space is exhausted, so FinalizeBatchPut() must not fail such
     * writes. Mirrors the former inline bucket check at the FinalizeBatchPut()
     * call sites.
     */
    bool AllowMemoryOnlyDfsFallback() const;

    /**
     * @brief Whether BatchPut skips the foreground checksum so that the L4
     * write path can compute it from the DFS staging copy.
     *
     * Mirrors the former `reuse_dfs_staging` decision in
     * Client::BatchPutInternal().
     */
    bool ShouldDeferBatchChecksum(const ReplicateConfig& config) const;

   private:
    Client* client_;  // non-owning
};

}  // namespace l4
}  // namespace mooncake
