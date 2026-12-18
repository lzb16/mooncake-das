// L4 write-side decoupling contracts (T3 / P4).
//
// These cases pin the public routing that the shard (mainline) write path
// relies on:
//   - DistributedStorageBackend::BatchWrite() sends object-storage and bucket
//     requests to the L4 companion and everything else to BatchWriteShard();
//   - a shard instance never validates the DFS root identity on the write
//     path (W01), while Init() still does;
//   - a bucket instance validates the root identity before any I/O;
//   - the Client / Master companions route by the instance they are bound to,
//     never by a process-wide mode.
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "client_service.h"
#include "l4/client/client_l4_extension.h"
#include "l4/master/master_l4_extension.h"
#include "master_config.h"
#include "master_service.h"
#include "replica.h"
#include "storage/distributed/dfs_root_identity.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/immutable_bucket_allocator.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "storage/distributed/shard_allocator.h"
#include "storage_backend.h"
#include "test_server_helpers.h"
#include "../../src/config/client_object_checksum_config.h"

namespace mooncake::test {

namespace {

constexpr uint64_t kAlignment = 4096;
constexpr int kShardCount = 4;
constexpr uint64_t kShardCapacity = 64 * 1024 * 1024;
constexpr uint64_t kBucketCapacity = 1024 * 1024;

const std::string kTestDfsRootIdentity =
    SerializeDfsRootIdentity("l4_bucket_put_test", UUID{1, 2});
const std::string kForeignDfsRootIdentity =
    SerializeDfsRootIdentity("l4_bucket_put_test_foreign", UUID{3, 4});

void WriteRootIdentityMarker(const std::string& root,
                             const std::string& identity) {
    std::ofstream marker(std::filesystem::path(root) / kDfsRootIdentityFileName,
                         std::ios::binary | std::ios::trunc);
    marker.write(identity.data(),
                 static_cast<std::streamsize>(identity.size()));
}

class TestRootDir {
   public:
    explicit TestRootDir(const std::string& prefix) {
        static std::atomic<int64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                (prefix + "_" + std::to_string(::getpid()) + "_" +
                 std::to_string(++counter));
        std::filesystem::create_directories(path_);
        WriteRootIdentityMarker(path(), kTestDfsRootIdentity);
    }

    ~TestRootDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    TestRootDir(const TestRootDir&) = delete;
    TestRootDir& operator=(const TestRootDir&) = delete;

    std::string path() const { return path_.string(); }

   private:
    std::filesystem::path path_;
};

// The default allocator type selects the mainline shard implementation.
DistributedStorageConfig MakeShardConfig(const std::string& root) {
    DistributedStorageConfig config;
    config.fsdir = root;
    config.fs_adapter_type = "posix";
    config.shard_count = kShardCount;
    config.shard_capacity = kShardCapacity;
    config.alignment = kAlignment;
    return config;
}

// Mirrors the bucket configuration of dfs_immutable_bucket_backend_test.cpp.
DistributedStorageConfig MakeBucketConfig(const std::string& root) {
    DistributedStorageConfig config;
    config.fsdir = root;
    config.fs_adapter_type = "posix";
    config.allocator_type = DfsAllocatorType::BUCKET;
    config.bucket_capacity = kBucketCapacity;
    config.max_bucket_count = 16;
    config.alignment = kAlignment;
    config.bucket_recovery_enabled = true;
    config.single_tenant = true;
    config.eviction_enabled = false;
    config.deferred_free_duration = std::chrono::seconds(0);
    config.eviction_check_interval = std::chrono::seconds(1);
    config.shard_count = 1;
    config.shard_capacity = kBucketCapacity;
    config.direct_write_enabled = false;
    return config;
}

std::shared_ptr<DistributedStorageBackend> MakeBackend(
    const DistributedStorageConfig& config,
    const std::string& expected_identity = kTestDfsRootIdentity) {
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = config.fsdir;
    return std::make_shared<DistributedStorageBackend>(
        file_config, config, std::make_unique<PosixFsAdapter>(),
        expected_identity);
}

std::string ShardPath(const std::string& root, int shard_idx) {
    return (std::filesystem::path(root) /
            ("dfs_shard_" + ShardAllocator::FormatShardIdx(shard_idx, 4) +
             ".data"))
        .string();
}

std::vector<tl::expected<void, ErrorCode>> WriteShardObject(
    DistributedStorageBackend& backend, const std::string& key,
    const DistributedFSDescriptor& descriptor, const std::string& value) {
    std::vector<DfsWriteRequest> request{
        {key, descriptor, {{const_cast<char*>(value.data()), value.size()}}}};
    return backend.BatchWrite(request);
}

}  // namespace

// Shard (mainline) write baseline. The public BatchWrite() is a pure
// dispatcher here: no epoch, no root identity, straight to BatchWriteShard().
class DfsBackendShardWriteBaselineTest : public ::testing::Test {
   protected:
    void SetUp() override {
        root_ = std::make_unique<TestRootDir>("l4_shard_write");
        config_ = MakeShardConfig(root_->path());

        // The master prepares shard files; the client backend only opens them
        // lazily once a descriptor names one.
        PosixFsAdapter adapter;
        ASSERT_TRUE(adapter.Init(root_->path()));
        for (int i = 0; i < config_.shard_count; ++i) {
            ASSERT_TRUE(adapter.PreallocateFile(ShardPath(root_->path(), i),
                                                config_.shard_capacity));
        }

        backend_ = MakeBackend(config_);
        ASSERT_TRUE(backend_->Init().has_value());
        ASSERT_EQ(backend_->GetAllocatorType(), DfsAllocatorType::SHARD);
        ASSERT_FALSE(backend_->UsesObjectStorage());
    }

    void TearDown() override {
        backend_.reset();
        root_.reset();
    }

    std::string ReadBack(const DistributedFSDescriptor& descriptor) {
        std::string output(descriptor.object_size, '\0');
        auto reads = backend_->BatchRead(
            {{"shard_key", descriptor, {{output.data(), output.size()}}}});
        EXPECT_EQ(reads.size(), 1u);
        EXPECT_TRUE(reads[0].has_value());
        return output;
    }

    std::unique_ptr<TestRootDir> root_;
    DistributedStorageConfig config_;
    std::shared_ptr<DistributedStorageBackend> backend_;
};

// W01: a shard instance does not validate the root identity on the write
// path. After initialization the marker is replaced by a foreign identity and
// the public BatchWrite() must still succeed. The control shows that
// EnsureInitialized() rejects the same backend, so the marker really is stale
// and only the write path skips the check.
TEST_F(DfsBackendShardWriteBaselineTest,
       PublicBatchWriteSkipsRootIdentityValidation) {
    const std::string key = "shard_w01";
    const std::string value(4096, 'W');
    const DistributedFSDescriptor descriptor{{}, 0, value.size(), kAlignment,
                                             1};
    WriteRootIdentityMarker(root_->path(), kForeignDfsRootIdentity);

    auto writes = WriteShardObject(*backend_, key, descriptor, value);
    ASSERT_EQ(writes.size(), 1u);
    EXPECT_TRUE(writes[0].has_value());
    EXPECT_EQ(ReadBack(descriptor), value);

    auto revalidated = backend_->EnsureInitialized();
    ASSERT_FALSE(revalidated.has_value());
    EXPECT_EQ(revalidated.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);

    // Per-request validation and result order are unchanged by the routing.
    const DistributedFSDescriptor negative_index{{}, 0, value.size(),
                                                 kAlignment, -1};
    const std::vector<DfsWriteRequest> mixed{
        {key, descriptor,
         {{const_cast<char*>(value.data()), value.size()}}},
        {"shard_w01_invalid", negative_index,
         {{const_cast<char*>(value.data()), value.size()}}}};
    auto results = backend_->BatchWrite(mixed);
    ASSERT_EQ(results.size(), 2u);
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::INVALID_PARAMS);
}

// The Init()-period identity check is retained: a shard instance whose
// expected identity does not match the marker fails to initialize and the
// public write path reports an uninitialized backend.
TEST_F(DfsBackendShardWriteBaselineTest,
       InitStillRejectsMismatchedRootIdentity) {
    auto backend = MakeBackend(config_, kForeignDfsRootIdentity);
    auto initialized = backend->Init();
    ASSERT_FALSE(initialized.has_value());
    EXPECT_EQ(initialized.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);

    const std::string value(4096, 'I');
    const DistributedFSDescriptor descriptor{{}, 0, value.size(), kAlignment,
                                             0};
    auto writes = WriteShardObject(*backend, "shard_init", descriptor, value);
    ASSERT_EQ(writes.size(), 1u);
    ASSERT_FALSE(writes[0].has_value());
    EXPECT_EQ(writes[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

// Bucket write routing. The public BatchWrite() hands every request to the L4
// companion, which guards the batch with the root identity before any I/O.
class DfsBucketWriteGuardTest : public ::testing::Test {
   protected:
    void SetUp() override {
        root_ = std::make_unique<TestRootDir>("l4_bucket_write");
        config_ = MakeBucketConfig(root_->path());

        allocator_ = std::make_unique<ImmutableBucketAllocator>();
        ASSERT_TRUE(allocator_->Init(config_).has_value());

        backend_ = MakeBackend(config_);
        ASSERT_TRUE(backend_->Init().has_value());
        ASSERT_EQ(backend_->GetAllocatorType(), DfsAllocatorType::BUCKET);
        ASSERT_FALSE(backend_->UsesObjectStorage());
    }

    void TearDown() override {
        backend_.reset();
        allocator_.reset();
        root_.reset();
    }

    DistributedFSDescriptor Allocate(const std::string& key, size_t size) {
        auto descriptor = allocator_->Allocate(key, size);
        EXPECT_TRUE(descriptor.has_value());
        if (!descriptor) return {};
        return *descriptor;
    }

    std::unique_ptr<TestRootDir> root_;
    DistributedStorageConfig config_;
    std::unique_ptr<ImmutableBucketAllocator> allocator_;
    std::shared_ptr<DistributedStorageBackend> backend_;
};

TEST_F(DfsBucketWriteGuardTest,
       PublicBatchWriteRejectsStaleRootIdentityBeforeIo) {
    const std::string key = "bucket_identity";
    const std::string value(4096, 'B');
    const auto descriptor = Allocate(key, value.size());
    WriteRootIdentityMarker(root_->path(), kForeignDfsRootIdentity);

    DfsWriteStageTimings timings;
    auto rejected = backend_->BatchWrite(
        {{key, descriptor,
          {{const_cast<char*>(value.data()), value.size()}}}},
        &timings);
    ASSERT_EQ(rejected.size(), 1u);
    ASSERT_FALSE(rejected[0].has_value());
    EXPECT_EQ(rejected[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_TRUE(timings.aborted_before_io);
    EXPECT_EQ(timings.io_request_count, 0u);

    // Restoring the marker lets the very same descriptor through, proving the
    // rejection came from the identity check and not from a broken layout.
    WriteRootIdentityMarker(root_->path(), kTestDfsRootIdentity);
    auto accepted = backend_->BatchWrite(
        {{key, descriptor,
          {{const_cast<char*>(value.data()), value.size()}}}});
    ASSERT_EQ(accepted.size(), 1u);
    EXPECT_TRUE(accepted[0].has_value());
}

// The Client write predicates follow the DFS backend installed on the bound
// client instance; they never consult a process-wide mode.
class ClientL4WritePredicateTest : public ::testing::Test {
   protected:
    void SetUp() override {
        root_ = std::make_unique<TestRootDir>("l4_client_predicate");
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
        auto client = Client::Create("127.0.0.1:18301", "P2PHANDSHAKE", "tcp",
                                     std::nullopt, master_.master_address());
        ASSERT_TRUE(client.has_value());
        client_ = *client;
        ASSERT_NE(client_, nullptr);
        extension_ = std::make_unique<l4::ClientL4Extension>(client_.get());
    }

    void TearDown() override {
        extension_.reset();
        client_.reset();
        backend_.reset();
        master_.Stop();
        root_.reset();
    }

    void InstallBackend(const DistributedStorageConfig& config) {
        backend_ = MakeBackend(config);
        ASSERT_TRUE(backend_->Init().has_value());
        client_->SetDfsStorageBackend(backend_);
    }

    static ReplicateConfig DfsReplicaConfig() {
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;
        return config;
    }

    testing::InProcMaster master_;
    std::shared_ptr<Client> client_;
    std::unique_ptr<l4::ClientL4Extension> extension_;
    std::shared_ptr<DistributedStorageBackend> backend_;
    std::unique_ptr<TestRootDir> root_;
};

TEST_F(ClientL4WritePredicateTest, ShardBackendNeverTakesTheL4WritePath) {
    InstallBackend(MakeShardConfig(root_->path()));
    const auto config = DfsReplicaConfig();
    EXPECT_FALSE(extension_->ShouldHandleDfsWrites());
    EXPECT_FALSE(extension_->AllowMemoryOnlyDfsFallback());
    EXPECT_FALSE(extension_->ShouldDeferBatchChecksum(config));
}

TEST_F(ClientL4WritePredicateTest, MissingBackendNeverTakesTheL4WritePath) {
    const auto config = DfsReplicaConfig();
    EXPECT_FALSE(extension_->ShouldHandleDfsWrites());
    EXPECT_FALSE(extension_->AllowMemoryOnlyDfsFallback());
    EXPECT_FALSE(extension_->ShouldDeferBatchChecksum(config));
}

TEST_F(ClientL4WritePredicateTest, BucketBackendTakesTheL4WritePath) {
    InstallBackend(MakeBucketConfig(root_->path()));
    EXPECT_TRUE(extension_->ShouldHandleDfsWrites());
    EXPECT_TRUE(extension_->AllowMemoryOnlyDfsFallback());

    // The deferred checksum reuses the bucket staging copy only when the
    // client computes checksums and the config asks for DFS replicas.
    const bool checksum_enabled =
        ClientObjectChecksumConfig::IsEnabledAtFirstUse();
    auto config = DfsReplicaConfig();
    EXPECT_EQ(extension_->ShouldDeferBatchChecksum(config), checksum_enabled);
    config.prefer_alloc_in_same_node = true;
    EXPECT_FALSE(extension_->ShouldDeferBatchChecksum(config));
    config.prefer_alloc_in_same_node = false;
    config.dfs_replica_num = 0;
    EXPECT_FALSE(extension_->ShouldDeferBatchChecksum(config));
}

// A master without a bucket allocator never routes BatchPutStart to the L4
// batch reservation path, whatever the replicate config asks for.
TEST(MasterL4WriteGuardTest, ShardMasterNeverTakesTheBatchReservationPath) {
    MasterService service;
    l4::MasterL4Extension extension(&service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 1;
    EXPECT_FALSE(extension.HasBucketAllocator());
    EXPECT_FALSE(extension.ShouldHandleBatchPutStart(config));
    config.dfs_replica_num = 0;
    EXPECT_FALSE(extension.ShouldHandleBatchPutStart(config));
}

}  // namespace mooncake::test
