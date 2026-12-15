#include "l4/storage/dfs_backend_l4_extension.h"

#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {
namespace l4::storage {

DistributedStorageBackendL4Extension::DistributedStorageBackendL4Extension(
    DistributedStorageBackend* backend)
    : backend_(backend) {}

DistributedStorageBackendL4Extension::~DistributedStorageBackendL4Extension() =
default;

bool DistributedStorageBackendL4Extension::ShouldHandleBatchRead() const {
    // The backend guard only validates the allocator mode of an already
    // constructed DFS read; it is not a second GET router. BUCKET-mode DFS
    // reads are owned by L4, while SHARD and object-storage reads stay on the
    // mainline BatchReadInternal fallback.
    return backend_->GetAllocatorType() == DfsAllocatorType::BUCKET &&
           !backend_->UsesObjectStorage();
}

std::vector<tl::expected<void, ErrorCode>>
DistributedStorageBackendL4Extension::BatchRead(
    const std::vector<DfsReadRequest>& requests) {
    return backend_->BatchReadInternal(requests);
}

}  // namespace l4::storage
}  // namespace mooncake
