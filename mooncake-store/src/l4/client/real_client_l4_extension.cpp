#include "l4/client/real_client_l4_extension.h"

#include <chrono>
#include <mutex>
#include <utility>

#include "client_service.h"
#include "l4/real_client_read_internal.h"
#include "real_client.h"
#include "storage/distributed/dfs_allocator_interface.h"
#include "utils.h"

namespace mooncake {
namespace l4 {

RealClientL4Extension::RealClientL4Extension(RealClient* client) : client_(client) {}

RealClientL4Extension::~RealClientL4Extension() = default;

void RealClientL4Extension::OnRealClientStop() {
    // Background write threads and asynchronous DFS queues are stopped by the
    // client lifecycle.
}

bool RealClientL4Extension::DfsBucketReadCapable() const {
    if (!client_->client_) return false;
    if (!client_->client_->DfsReadAllowed()) return false;
    const auto& config = client_->client_->GetEffectiveDfsConfig();
    if (!config.has_value()) return false;
    return config->distributed_storage_config.allocator_type ==
           DfsAllocatorType::BUCKET;
}

bool RealClientL4Extension::ShouldHandleBatchGetInto(
    const std::vector<std::string>& keys) const {
    // Cheap capability gate only (no BatchQuery RPC here). The mainline
    // execute_timed_operation wraps both true/false branches, so timed
    // operation, metrics and liveness are preserved regardless. L4's
    // BatchGetInto forwards to the same multi-source internal, which performs
    // exactly one BatchQuery and classifies memory / local-disk / disk / DFS
    // per key. This guard only establishes the L4 routing point so that the
    // DFS file-backed execution can later be migrated into L4 without
    // touching the mainline entry.
    (void)keys;
    return DfsBucketReadCapable();
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClientL4Extension::BatchGetInto(
    const std::vector<std::string>& keys, const std::vector<void*>& buffers,
    const std::vector<size_t>& sizes) {
    return client_->batch_get_into_internal(keys, buffers, sizes);
}

bool RealClientL4Extension::ShouldHandleBatchGetIntoMultiBuffers(
    const std::vector<std::string>& keys) const {
    // Same cheap capability gate as BatchGetInto; no per-key RPC here.
    (void)keys;
    return DfsBucketReadCapable();
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClientL4Extension::BatchGetIntoMultiBuffers(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    bool prefer_alloc_in_same_node) {
    return client_->batch_get_into_multi_buffers_internal(
        keys, all_buffers, all_sizes, prefer_alloc_in_same_node);
}

bool RealClientL4Extension::ShouldHandleBatchGetIntoMultiBufferRanges(
    const std::vector<std::string>& keys) const {
    // Reuse only caller-owned facts; no new switch, no extra query.
    // The session cache was populated by batch_get_session_start and stores
    // each key's selected replica (see prepare_session_range_read_requests).
    if (keys.empty()) return false;
    if (!client_->client_) return false;
    if (!client_->client_->DfsReadAllowed()) return false;
    const auto& config = client_->client_->GetEffectiveDfsConfig();
    if (!config.has_value()) return false;
    if (config->distributed_storage_config.allocator_type !=
        DfsAllocatorType::BUCKET) {
        return false;
    }
    std::lock_guard<std::mutex> lock(client_->session_mutex_);
    for (const auto& key : keys) {
        auto it = client_->get_sessions_.find(key);
        if (it == client_->get_sessions_.end()) return false;
        if (it->second.replicas.empty()) return false;
        if (!it->second.replicas.front().is_dfs_replica()) return false;
    }
    return true;
}

std::vector<int> RealClientL4Extension::BatchGetIntoMultiBufferRanges(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    const std::vector<std::vector<size_t>>& all_src_offsets) {
    // Self-contained DFS-bucket orchestration. Guard guarantees the whole
    // batch is DFS bucket replicas, so no memory/local-disk/disk routing is
    // needed here; mixed batches stay on the mainline internal path.
    std::vector<int> results(
        keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    if (!client_->validate_session_range_batch_arguments(
            keys, all_buffers, all_sizes, all_src_offsets)) {
        return results;
    }

    SessionRangeReadContext context;
    context.timing_start = std::chrono::steady_clock::now();
    context.cache_gc_done = context.timing_start;
    context.trace_id = dfs_read_trace_enabled() ? NextDfsReadTraceId() : uint64_t{0};
    context.record_access = client_->client_->MetricsEnabled();

    auto requests = client_->prepare_session_range_read_requests(
        keys, all_buffers, all_sizes, all_src_offsets, results, context);
    auto plan =
        client_->classify_session_range_read_requests(std::move(requests), results);
    // Mirror the mainline executor sequence so behavior and trace timings stay
    // identical. Guard makes the non-DFS vectors empty in the steady state;
    // keep the calls so a session change between Guard and prepare (TOCTOU)
    // cannot strand requests with INVALID_PARAMS.
    client_->execute_session_memory_range_reads(plan.memory_requests, results);
    context.memory_done = std::chrono::steady_clock::now();
    client_->execute_session_dfs_range_reads(plan.dfs_requests, results,
                                             context.trace_id);
    client_->execute_session_local_disk_range_reads(plan.local_disk_requests,
                                                    results);
    client_->execute_session_disk_range_reads(plan.disk_requests, results);
    client_->record_session_range_accesses(keys, all_buffers, all_sizes,
                                           all_src_offsets, results, context);
    context.access_done = std::chrono::steady_clock::now();
    client_->trace_session_range_reads(keys, all_sizes,
                                       plan.memory_requests.size(),
                                       plan.dfs_requests.size(), context);
    return results;
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionStartWithPolicy() const {
    return DfsBucketReadCapable();
}

GetSessionStartResult RealClientL4Extension::BatchGetSessionStartWithPolicy(
    const std::vector<std::string>& keys, ReadSourcePolicy source_policy) {
    return client_->batch_get_session_start_with_policy_internal(keys,
                                                                  source_policy);
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionRefresh() const {
    return DfsBucketReadCapable();
}

std::vector<int> RealClientL4Extension::BatchGetSessionRefresh(
    const std::vector<std::string>& keys, ReadSourcePolicy policy) {
    return client_->batch_get_session_refresh_internal(keys, policy);
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionPrefetch() const {
    return DfsBucketReadCapable();
}

std::vector<int> RealClientL4Extension::BatchGetSessionPrefetch(
    const std::vector<std::string>& keys) {
    return client_->PrefetchSessionKeys<false>(keys, nullptr);
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionPrefetchBatch() const {
    return DfsBucketReadCapable();
}

std::vector<std::vector<int>>
RealClientL4Extension::BatchGetSessionPrefetchBatch(
    const std::vector<std::vector<std::string>>& requests) {
    return client_->BatchGetSessionPrefetchBatchInternal(requests);
}

bool RealClientL4Extension::ShouldHandleAllGetSessionsMemory() const {
    return DfsBucketReadCapable();
}

bool RealClientL4Extension::AllGetSessionsMemory(
    const std::vector<std::string>& keys) const {
    return client_->all_get_sessions_memory_internal(keys);
}

bool RealClientL4Extension::ShouldHandleBatchGetSessionEnd() const {
    return DfsBucketReadCapable();
}

int RealClientL4Extension::BatchGetSessionEnd(
    const std::vector<std::string>& keys) {
    return client_->batch_get_session_end_internal(keys);
}

}  // namespace l4
}  // namespace mooncake
