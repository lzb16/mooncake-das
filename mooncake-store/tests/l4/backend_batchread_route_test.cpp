#include <gtest/gtest.h>

#include <memory>

#include "l4/storage/dfs_backend_l4_extension.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "storage_backend.h"

namespace mooncake {
namespace {

DistributedStorageConfig MakeRouteConfig(DfsAllocatorType allocator_type) {
    DistributedStorageConfig config;
    config.fs_adapter_type = "posix";
    config.allocator_type = allocator_type;
    config.shard_count = 1;
    config.shard_capacity = 1ULL << 30;
    return config;
}

std::unique_ptr<DistributedStorageBackend> MakeBackend(
    DfsAllocatorType allocator_type) {
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    return std::make_unique<DistributedStorageBackend>(
        file_config, MakeRouteConfig(allocator_type),
        std::make_unique<PosixFsAdapter>());
}

// BUCKET-mode DFS reads are the DFS-bucket replica path owned by L4.
TEST(DistributedStorageBackendL4RouteTest, BucketAllocatorEntersL4) {
    auto backend = MakeBackend(DfsAllocatorType::BUCKET);
    l4::storage::DistributedStorageBackendL4Extension ext(backend.get());
    EXPECT_TRUE(ext.ShouldHandleBatchRead());
}

// SHARD-mode DFS reads stay in mainline; the guard must not claim them.
TEST(DistributedStorageBackendL4RouteTest, ShardAllocatorStaysOnMainline) {
    auto backend = MakeBackend(DfsAllocatorType::SHARD);
    l4::storage::DistributedStorageBackendL4Extension ext(backend.get());
    EXPECT_FALSE(ext.ShouldHandleBatchRead());
}

}  // namespace
}  // namespace mooncake
