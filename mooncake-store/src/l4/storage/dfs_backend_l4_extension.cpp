#include "l4/storage/dfs_backend_l4_extension.h"

#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {
namespace l4::storage {

DistributedStorageBackendL4Extension::DistributedStorageBackendL4Extension(
    DistributedStorageBackend* backend, uint64_t batch_timeout_fixed_ms)
    : backend_(backend), batch_timeout_fixed_ms_(batch_timeout_fixed_ms) {}

DistributedStorageBackendL4Extension::~DistributedStorageBackendL4Extension() =
    default;

void DistributedStorageBackendL4Extension::SetBatchTimeoutFixedMs(
    uint64_t timeout_ms) {
    batch_timeout_fixed_ms_.store(timeout_ms, std::memory_order_release);
}

uint64_t DistributedStorageBackendL4Extension::GetBatchTimeoutFixedMs() const {
    return batch_timeout_fixed_ms_.load(std::memory_order_acquire);
}

}  // namespace l4::storage
}  // namespace mooncake
