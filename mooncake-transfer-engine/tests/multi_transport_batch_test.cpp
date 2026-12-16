// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>
#include <optional>
#include <cstdlib>

#include <atomic>
#include <barrier>

#include "common.h"
#include "config.h"
#include "multi_transport.h"
#include "transfer_metadata.h"
#include "transfer_metadata_plugin.h"

namespace mooncake {
class MultiTransportBatchTestPeer {
   public:
    static void install(MultiTransport &multi, const std::string &name,
                        std::shared_ptr<Transport> transport) {
        multi.transport_map_[name] = std::move(transport);
    }
};
namespace {
class RecordingTransport : public Transport {
   public:
    std::vector<uint64_t> addresses;
    Status submitTransfer(BatchID,
                          const std::vector<TransferRequest> &) override {
        return Status::OK();
    }
    Status submitTransferTask(
        const std::vector<TransferTask *> &tasks) override {
        for (auto *task : tasks) {
            addresses.push_back(task->request->target_offset);
            task->is_finished = true;
        }
        return Status::OK();
    }
    Status getTransferStatus(BatchID, size_t, TransferStatus &) override {
        return Status::OK();
    }

   private:
    int registerLocalMemory(void *, size_t, const std::string &, bool,
                            bool) override {
        return 0;
    }
    int unregisterLocalMemory(void *, bool) override { return 0; }
    int registerLocalMemoryBatch(const std::vector<BufferEntry> &,
                                 const std::string &) override {
        return 0;
    }
    int unregisterLocalMemoryBatch(const std::vector<void *> &) override {
        return 0;
    }
    const char *getName() const override { return "recording"; }
};
struct ScopedMetacache {
    bool old;
    uint64_t interval = globalConfig().te_metadata_refresh_interval_seconds;
    explicit ScopedMetacache(bool enabled) : old(globalConfig().metacache) {
        globalConfig().metacache = enabled;
        globalConfig().te_metadata_refresh_interval_seconds = 0;
    }
    ~ScopedMetacache() {
        globalConfig().metacache = old;
        globalConfig().te_metadata_refresh_interval_seconds = interval;
    }
};
class BatchRouting : public ::testing::Test {
   protected:
    std::string local = "local:1";
    std::shared_ptr<TransferMetadata> md =
        std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    MultiTransport multi{md, local};
    std::shared_ptr<RecordingTransport> rdma =
        std::make_shared<RecordingTransport>();
    std::shared_ptr<RecordingTransport> tcp =
        std::make_shared<RecordingTransport>();
    void SetUp() override {
        MultiTransportBatchTestPeer::install(multi, "rdma", rdma);
        MultiTransportBatchTestPeer::install(multi, "tcp", tcp);
    }
    std::shared_ptr<TransferMetadata::SegmentDesc> add(uint64_t id,
                                                       std::string proto) {
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = "remote:" + std::to_string(id);
        desc->protocol = proto;
        auto held = desc;
        md->addLocalSegment(id, desc->name, std::move(held));
        return desc;
    }
    Status submit(
        std::initializer_list<std::pair<uint64_t, uint64_t>> targets) {
        std::vector<Transport::TransferRequest> entries;
        for (auto [id, addr] : targets) {
            Transport::TransferRequest entry{};
            entry.target_id = id;
            entry.target_offset = addr;
            entry.length = 16;
            entries.push_back(entry);
        }
        auto batch = multi.allocateBatchID(entries.size());
        auto status = multi.submitTransfer(batch, entries);
        EXPECT_TRUE(multi.freeBatchID(batch).ok());
        return status;
    }
};
TEST_F(BatchRouting, RepeatedAndAlternatingTargetsReachCorrectTransport) {
    add(1, "rdma");
    add(2, "tcp");
    ASSERT_TRUE(
        submit({{1, 100}, {1, 200}, {2, 300}, {1, 400}, {2, 500}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 200, 400}));
    EXPECT_EQ(tcp->addresses, (std::vector<uint64_t>{300, 500}));
}
TEST_F(BatchRouting, NextBatchObservesMetadataReplacement) {
    add(1, "rdma");
    ASSERT_TRUE(submit({{1, 100}, {1, 200}}).ok());
    add(1, "tcp");
    ASSERT_TRUE(submit({{1, 300}, {1, 400}}).ok());
    EXPECT_EQ(rdma->addresses.size(), 2u);
    EXPECT_EQ(tcp->addresses.size(), 2u);
}
TEST_F(BatchRouting, UnsupportedTargetDoesNotPartiallySubmit) {
    add(1, "rdma");
    add(2, "not-installed");
    ASSERT_FALSE(submit({{1, 100}, {2, 200}}).ok());
    EXPECT_TRUE(rdma->addresses.empty());
}
TEST_F(BatchRouting, TwoSidedFallbackIsRetained) {
    auto other = std::make_shared<RecordingTransport>();
    MultiTransport second(md, local);
    MultiTransportBatchTestPeer::install(second, "rdma_twosided", other);
    add(1, "rdma");
    auto batch = second.allocateBatchID(2);
    Transport::TransferRequest request{};
    request.target_id = 1;
    request.length = 16;
    ASSERT_TRUE(second.submitTransfer(batch, {request, request}).ok());
    EXPECT_EQ(other->addresses.size(), 2u);
    EXPECT_TRUE(second.freeBatchID(batch).ok());
}
TEST_F(BatchRouting, DisabledMetacacheStillRoutesLocalSegment) {
    ScopedMetacache disable(false);
    // LOCAL_SEGMENT_ID is excluded from getSegmentDescByID's metacache-off
    // refresh (segment_id != LOCAL_SEGMENT_ID). This only checks that
    // MC_DISABLE_METACACHE=1 still routes a local segment; it does not
    // verify per-request remote refresh.
    add(LOCAL_SEGMENT_ID, "rdma");
    ASSERT_TRUE(
        submit({{LOCAL_SEGMENT_ID, 100}, {LOCAL_SEGMENT_ID, 200}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 200}));
}
#ifdef ENABLE_MULTI_PROTOCOL
class RoutingBackend : public MetadataStoragePlugin {
   public:
    std::atomic<int> fetches{0};
    bool fail = false;
    int version = 2;
    int data_port = 0;
    std::string host = "127.0.0.1";
    int port = 15059;
    bool get(const std::string &key, Json::Value &value) override {
        if (key == "mooncake/rpc_meta/peer") {
            value["ip_or_host_name"] = host;
            value["rpc_port"] = port;
            return true;
        }
        if (key != "mooncake/ram/peer") return false;
        ++fetches;
        if (fail) return false;
        value["metadata_version"] = version;
        value["tcp_data_port"] = data_port;
        value["name"] = "peer";
        value["protocol"].append("tcp");
        value["protocol"].append("hip");
        auto &buffer = value["buffers"][0];
        buffer["name"] = "cpu:0";
        buffer["protocol"] = "tcp";
        buffer["addr"] = 300;
        buffer["length"] = 100;
        return true;
    }
    bool set(const std::string &, const Json::Value &) override {
        return false;
    }
    bool remove(const std::string &) override { return false; }
};

class RoutingMetadata : public TransferMetadata {
   public:
    explicit RoutingMetadata(std::shared_ptr<RoutingBackend> backend)
        : TransferMetadata(std::move(backend)) {}
};

class RestartRouting : public BatchRouting {
   protected:
    ScopedMetacache cache{true};
    std::shared_ptr<RoutingBackend> backend =
        std::make_shared<RoutingBackend>();
    std::shared_ptr<RoutingMetadata> metadata =
        std::make_shared<RoutingMetadata>(backend);
    MultiTransport router{metadata, local};
    std::shared_ptr<TransferMetadata::SegmentDesc> old =
        std::make_shared<TransferMetadata::SegmentDesc>();
    TransferMetadata::RpcMetaDesc rpc{};
    Transport::TransferRequest request{};

    void SetUp() override {
        MultiTransportBatchTestPeer::install(router, "tcp", tcp);
        old->name = "peer";
        old->protocol = "tcp,hip";
        old->metadata_version = 1;
        auto &buffer = old->buffers.emplace_back();
        buffer.addr = 100;
        buffer.length = 100;
        buffer.protocol = "tcp";
        auto held = old;
        metadata->addLocalSegment(1, "peer", std::move(held));
        ASSERT_EQ(metadata->getRpcMetaEntry("peer", rpc), 0);
        backend->port = 15798;
        backend->host = "127.0.0.2";
        request.target_id = 1;
        request.target_offset = 300;
        request.length = 16;
    }

    void expectMiss(std::vector<Transport::TransferRequest> entries) {
        auto batch = router.allocateBatchID(entries.size());
        EXPECT_TRUE(router.submitTransfer(batch, entries).IsInvalidArgument());
        EXPECT_TRUE(router.freeBatchID(batch).ok());
    }

    void expectUnchanged() {
        EXPECT_EQ(metadata->getSegmentDescByID(1), old);
        ASSERT_EQ(metadata->getRpcMetaEntry("peer", rpc), 0);
        EXPECT_EQ(rpc.rpc_port, 15059);
    }
};

TEST_F(RestartRouting, ConcurrentFailedFetchBacksOffAndRecovers) {
    backend->fail = true;
    constexpr int count = 8;
    std::barrier start(count);
    std::vector<std::thread> threads;
    for (int i = 0; i < count; ++i) {
        threads.emplace_back([&] {
            start.arrive_and_wait();
            expectMiss({request});
        });
    }
    for (auto &thread : threads) thread.join();
    EXPECT_EQ(backend->fetches.load(), 1);
    expectUnchanged();
    backend->fail = false;
    std::this_thread::sleep_for(std::chrono::milliseconds(120));
    auto batch = router.allocateBatchID(1);
    EXPECT_TRUE(router.submitTransfer(batch, {request}).ok());
    EXPECT_TRUE(router.freeBatchID(batch).ok());
    EXPECT_EQ(backend->fetches.load(), 2);
}

TEST_F(RestartRouting, PersistentMissAfterRefreshBacksOff) {
    request.target_offset = 500;
    expectMiss({request});
    expectMiss({request});
    EXPECT_EQ(backend->fetches.load(), 1);
    EXPECT_TRUE(tcp->addresses.empty());
}

TEST_F(RestartRouting, OlderVersionKeepsRpcAndBacksOff) {
    old->metadata_version = 3;
    expectMiss({request});
    expectMiss({request});
    EXPECT_EQ(backend->fetches.load(), 1);
    expectUnchanged();
}

TEST_F(RestartRouting, ConflictingLegacyVersionKeepsRpcAndBacksOff) {
    backend->version = 1;
    backend->data_port = 1234;
    expectMiss({request});
    expectMiss({request});
    EXPECT_EQ(backend->fetches.load(), 1);
    expectUnchanged();
}

TEST_F(RestartRouting, ForcedLegacyRefreshUsesFreshHostByIdAndName) {
    backend->data_port = 1234;
    auto desc = metadata->getSegmentDescByID(1, true);
    ASSERT_NE(desc, nullptr);
    EXPECT_EQ(desc->tcp_data_host, backend->host);
    ASSERT_EQ(metadata->getRpcMetaEntry("peer", rpc), 0);
    EXPECT_EQ(rpc.rpc_port, 15798);
    backend->host = "127.0.0.3";
    backend->port = 15799;
    ++backend->version;
    desc = metadata->getSegmentDescByName("peer", true);
    ASSERT_NE(desc, nullptr);
    EXPECT_EQ(desc->tcp_data_host, backend->host);
    ASSERT_EQ(metadata->getRpcMetaEntry("peer", rpc), 0);
    EXPECT_EQ(rpc.rpc_port, 15799);
}

TEST_F(RestartRouting, OldThenNewCannotSubmitStalePrefix) {
    auto stale = request;
    stale.target_offset = 100;
    expectMiss({stale, request});
    EXPECT_EQ(backend->fetches.load(), 1);
    EXPECT_TRUE(tcp->addresses.empty());
}

TEST_F(RestartRouting, NewThenOldCannotSubmitValidPrefix) {
    auto stale = request;
    stale.target_offset = 100;
    expectMiss({request, stale});
    EXPECT_EQ(backend->fetches.load(), 1);
    EXPECT_TRUE(tcp->addresses.empty());
}

TEST_F(BatchRouting, RemoteMissRefreshesRouteAndRpcOnceBeforeSubmission) {
    ScopedMetacache enable(true);
    auto backend = std::make_shared<RoutingBackend>();
    auto metadata = std::make_shared<RoutingMetadata>(backend);
    MultiTransport router(metadata, local);
    MultiTransportBatchTestPeer::install(router, "tcp", tcp);
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "peer";
    desc->protocol = "tcp,hip";
    metadata->addLocalSegment(1, "peer", std::move(desc));
    TransferMetadata::RpcMetaDesc rpc{};
    ASSERT_EQ(metadata->getRpcMetaEntry("peer", rpc), 0);
    ASSERT_EQ(rpc.rpc_port, 15059);
    backend->port = 15798;

    Transport::TransferRequest request{};
    request.target_id = 1;
    request.target_offset = 300;
    request.length = 16;
    auto batch = router.allocateBatchID(2);
    ASSERT_TRUE(router.submitTransfer(batch, {request, request}).ok());
    EXPECT_TRUE(router.freeBatchID(batch).ok());
    EXPECT_EQ(backend->fetches.load(), 1);
    EXPECT_EQ(tcp->addresses, (std::vector<uint64_t>{300, 300}));
    ASSERT_EQ(metadata->getRpcMetaEntry("peer", rpc), 0);
    EXPECT_EQ(rpc.rpc_port, 15798);

    // A persistent miss must not loop or submit the valid prefix.
    auto invalid = request;
    invalid.target_offset = 500;
    batch = router.allocateBatchID(2);
    EXPECT_TRUE(
        router.submitTransfer(batch, {request, invalid}).IsInvalidArgument());
    EXPECT_TRUE(router.freeBatchID(batch).ok());
    EXPECT_EQ(backend->fetches.load(), 1);
    EXPECT_EQ(tcp->addresses.size(), 2u);
}

TEST_F(BatchRouting, MixedProtocolSameTargetStillRoutesByAddress) {
    auto desc = add(1, "rdma,tcp");
    TransferMetadata::BufferDesc a;
    a.addr = 100;
    a.length = 100;
    a.protocol = "rdma";
    TransferMetadata::BufferDesc b;
    b.addr = 300;
    b.length = 100;
    b.protocol = "tcp";
    desc->buffers = {a, b};
    ASSERT_TRUE(submit({{1, 100}, {1, 300}, {1, 116}, {1, 316}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 116}));
    EXPECT_EQ(tcp->addresses, (std::vector<uint64_t>{300, 316}));
}
#endif

#ifdef ENABLE_MULTI_PROTOCOL
TEST_F(BatchRouting, ExplicitHipPriorityOverridesEnvironmentPerInstance) {
    const char *previous = std::getenv("MC_DISABLE_HIP");
    const std::optional<std::string> saved =
        previous ? std::make_optional<std::string>(previous) : std::nullopt;
    setenv("MC_DISABLE_HIP", "1", 1);
    auto desc = add(8, "hip,rdma");
    desc->name = local;
    for (const auto &protocol : {"hip", "rdma"}) {
        TransferMetadata::BufferDesc buffer;
        buffer.addr = 1000;
        buffer.length = 64;
        buffer.protocol = protocol;
        desc->buffers.push_back(buffer);
    }
    for (bool disable : {false, true}) {
        TransferEngineOptions options;
        options.disable_hip = disable;
        MultiTransport candidate(md, local, options);
        auto hip = std::make_shared<RecordingTransport>();
        auto rdma = std::make_shared<RecordingTransport>();
        MultiTransportBatchTestPeer::install(candidate, "hip", hip);
        MultiTransportBatchTestPeer::install(candidate, "rdma", rdma);
        auto batch = candidate.allocateBatchID(1);
        Transport::TransferRequest request{};
        request.target_id = 8;
        request.target_offset = 1000;
        request.length = 16;
        EXPECT_TRUE(candidate.submitTransfer(batch, {request}).ok());
        EXPECT_EQ(hip->addresses.size(), disable ? 0u : 1u);
        EXPECT_EQ(rdma->addresses.size(), disable ? 1u : 0u);
        EXPECT_TRUE(candidate.freeBatchID(batch).ok());
    }
    EXPECT_TRUE(TransferEngineOptions::FromEnvironment().disable_hip);
    if (saved)
        setenv("MC_DISABLE_HIP", saved->c_str(), 1);
    else
        unsetenv("MC_DISABLE_HIP");
}
#endif

}  // namespace
}  // namespace mooncake
