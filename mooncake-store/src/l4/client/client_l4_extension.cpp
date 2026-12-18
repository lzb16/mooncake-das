#include "l4/client/client_l4_extension.h"

#include "client_service.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {
namespace l4 {

ClientL4Extension::ClientL4Extension(Client* client) : client_(client) {}

ClientL4Extension::~ClientL4Extension() = default;

void ClientL4Extension::OnClientStop() {
    // Background write threads and asynchronous DFS queues are stopped by the
    // client lifecycle.
}

bool ClientL4Extension::ShouldHandleDfsWrites() const {
    // Snapshot the backend before inspecting it: the pointer may be swapped
    // concurrently by SetDfsStorageBackend().
    const auto backend = client_->dfs_storage_backend_;
    if (!backend) return false;
    return backend->GetAllocatorType() == DfsAllocatorType::BUCKET;
}

bool ClientL4Extension::AllowMemoryOnlyDfsFallback() const {
    // Memory-only fallback on DFS exhaustion is a bucket allocator policy.
    return ShouldHandleDfsWrites();
}

bool ClientL4Extension::ShouldDeferBatchChecksum(
    const ReplicateConfig& config) const {
    // Same condition as the former `reuse_dfs_staging` in
    // Client::BatchPutInternal().
    return client_->object_checksum_enabled_ &&
           !config.prefer_alloc_in_same_node && config.dfs_replica_num > 0 &&
           ShouldHandleDfsWrites();
}

}  // namespace l4
}  // namespace mooncake
