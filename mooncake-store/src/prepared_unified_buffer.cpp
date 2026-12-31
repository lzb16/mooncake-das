#include "prepared_unified_buffer.h"

#include <glog/logging.h>

#include <map>
#include <mutex>
#include <utility>

#include "device/accelerator_registry.h"
#include "config/distributed_storage_config.h"
#include "config/dfs_enablement_config.h"
#include "storage_backend.h"

namespace mooncake {
namespace {

struct Entry {
    PinnedBufferPool::Buffer buffer;
    size_t requested_size = 0;
};

// Process-wide and never destroyed, so a buffer still inside the table at exit
// releases through the runtime after the static destructors that own the HIP
// deleter have already run.
std::map<int32_t, Entry> &PreparedBuffers() {
    static auto *table = new std::map<int32_t, Entry>();
    return *table;
}

std::mutex &PreparedMutex() {
    static auto *mutex = new std::mutex();
    return *mutex;
}

}  // namespace

int PreparedUnifiedBuffer::Prepare(int32_t device_id, size_t size) {
    if (device_id < 0) {
        LOG(WARNING) << "prepare_dfs_unified_buffer: invalid device id "
                     << device_id;
        return -1;
    }
    if (size == 0) {
        LOG(WARNING) << "prepare_dfs_unified_buffer: size must be positive";
        return -1;
    }
    PinnedBufferPool::Buffer replaced;
    {
        std::lock_guard<std::mutex> lock(PreparedMutex());
        auto it = PreparedBuffers().find(device_id);
        if (it != PreparedBuffers().end()) {
            if (it->second.requested_size >= size) {
                LOG(INFO) << "prepare_dfs_unified_buffer: device " << device_id
                          << " already prepared, size="
                          << it->second.requested_size;
                return 0;
            }
            LOG(WARNING) << "prepare_dfs_unified_buffer: device " << device_id
                         << " is prepared with " << it->second.requested_size
                         << " bytes, smaller than the requested " << size
                         << "; replacing it";
            replaced = std::move(it->second.buffer);
            PreparedBuffers().erase(it);
        }
    }
    // Release any replaced buffer outside the table lock before allocating.
    replaced = {};

    // Allocate outside the lock: the pool may block in the runtime.
    auto buffer = PinnedBufferPool::AllocatePinned(size, /*mapped=*/true);
    if (!buffer.pinned_host.addr || !buffer.mapped ||
        buffer.device_data == nullptr) {
        LOG(ERROR) << "prepare_dfs_unified_buffer: mapped allocation failed, "
                      "device="
                   << device_id << " size=" << size;
        return -1;
    }

    PinnedBufferPool::Buffer discarded;
    {
        std::lock_guard<std::mutex> lock(PreparedMutex());
        auto it = PreparedBuffers().find(device_id);
        if (it != PreparedBuffers().end() && it->second.requested_size >= size) {
            // Another thread prepared an adequate buffer first; keep it and
            // release ours outside the lock.
            LOG(INFO) << "prepare_dfs_unified_buffer: device " << device_id
                      << " prepared concurrently; keeping the existing buffer";
            discarded = std::move(buffer);
        } else {
            if (it != PreparedBuffers().end()) {
                // The concurrent entry is smaller than this request. Replace it
                // with the buffer just allocated, releasing the smaller one
                // outside the lock.
                discarded = std::move(it->second.buffer);
                PreparedBuffers().erase(it);
            }
            Entry entry;
            entry.buffer = std::move(buffer);
            entry.requested_size = size;
            PreparedBuffers()[device_id] = std::move(entry);
            LOG(INFO) << "prepare_dfs_unified_buffer: device " << device_id
                      << " size=" << size << " ready";
        }
    }
    return 0;
}

std::optional<PinnedBufferPool::Buffer> PreparedUnifiedBuffer::Claim(
    int32_t device_id, size_t size) {
    PinnedBufferPool::Buffer stale;
    size_t stale_size = 0;
    {
        std::lock_guard<std::mutex> lock(PreparedMutex());
        auto it = PreparedBuffers().find(device_id);
        if (it == PreparedBuffers().end()) return std::nullopt;
        if (it->second.requested_size < size) {
            stale_size = it->second.requested_size;
            stale = std::move(it->second.buffer);
            PreparedBuffers().erase(it);
        } else {
            // Ownership leaves the table: the caller frees the buffer through
            // its deleter, so a second Claim for the same device must not see
            // it again.
            PinnedBufferPool::Buffer buffer = std::move(it->second.buffer);
            PreparedBuffers().erase(it);
            return buffer;
        }
    }
    LOG(WARNING) << "prepare_dfs_unified_buffer: discarding undersized "
                    "prepared buffer for device "
                 << device_id << " (prepared=" << stale_size
                 << ", requested=" << size << ")";
    return std::nullopt;
}

void PreparedUnifiedBuffer::Discard(int32_t device_id) {
    if (device_id < 0) return;
    PinnedBufferPool::Buffer discarded;
    size_t discarded_size = 0;
    {
        std::lock_guard<std::mutex> lock(PreparedMutex());
        auto it = PreparedBuffers().find(device_id);
        if (it == PreparedBuffers().end()) return;
        discarded_size = it->second.requested_size;
        discarded = std::move(it->second.buffer);
        PreparedBuffers().erase(it);
    }
    LOG(INFO) << "prepare_dfs_unified_buffer: discarded unused prepared buffer "
                 "for device "
              << device_id << " (size=" << discarded_size << ")";
}

int PrepareDfsUnifiedBuffer(int32_t device_id, int64_t size_bytes) {
    const auto file_storage_config = FileStorageConfig::FromEnvironment();
    const auto distributed_config =
        DistributedStorageConfig::FromEnvironment();
    const bool distributed_dfs =
        file_storage_config.storage_backend_type ==
            StorageBackendType::kDistributed &&
        (!distributed_config.UsesObjectStorage() ||
         distributed_config.UsesKvcs());
    const bool dfs_available =
        DfsEnablementConfig::FromEnvironment().enabled || distributed_dfs;
    if (!dfs_available) {
        LOG(INFO) << "prepare_dfs_unified_buffer: DFS is disabled, skipping";
        return 0;
    }

    size_t request = 0;
    if (size_bytes > 0) {
        request = static_cast<size_t>(size_bytes);
    } else {
        if (file_storage_config.unified_buffer_size < 0) return -1;
        request = static_cast<size_t>(file_storage_config.unified_buffer_size);
    }
    if (request == 0) {
        LOG(INFO) << "prepare_dfs_unified_buffer: unified buffer is disabled "
                     "(size 0), nothing to prepare";
        return 0;
    }

    // A failed device switch must not cache a mapping under the wrong key.
    const auto *hip = device::GetAcceleratorRegistry().GetDevice(
        device::AcceleratorVendor::kHip);
    if (!hip || !hip->Available(true)) return -1;
    if (device_id < 0) {
        device_id = hip->CurrentDeviceId();
    } else {
        hip->SetContext(device_id);
        if (hip->CurrentDeviceId() != device_id) return -1;
    }
    return PreparedUnifiedBuffer::Prepare(device_id, request);
}

}  // namespace mooncake
