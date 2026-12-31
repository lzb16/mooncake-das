#pragma once

#include "real_client.h"
#include "device/accelerator_registry.h"
#include "ext/ahe_loader.h"
#include "ext/mooncake_private_ext_abi.h"

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>

namespace mooncake {

// Public façade over the accelerator host-to-device extension.
//
// AHE owns its streams. Without AHE, native CUDA batches use one lazily
// created stream per device; per-range copies use the implicit stream. The
// device lease serializes submission and synchronization with shutdown.
class RealClient::DfsH2dStreamPool {
   private:
    struct DeviceKey {
        const device::AcceleratorDevice *device = nullptr;
        int32_t device_id = -1;

        bool operator<(const DeviceKey &other) const {
            if (device != other.device) {
                return std::less<const device::AcceleratorDevice *>{}(
                    device, other.device);
            }
            return device_id < other.device_id;
        }
    };

    struct DeviceState {
        DeviceState(const device::AcceleratorDevice *device, int32_t device_id)
            : device(device), device_id(device_id) {}

        const device::AcceleratorDevice *device;
        int32_t device_id;
        std::mutex mutex;
        // Opaque provider handle; nullptr when the extension is unavailable.
        void *handle = nullptr;
        void *batch_stream = nullptr;
        uint32_t stream_count = 0;
        bool initialized = false;
        bool shut_down = false;
    };

   public:
    class Lease {
       public:
        Lease(std::shared_ptr<DeviceState> state,
              std::unique_lock<std::mutex> lock)
            : state_(std::move(state)), lock_(std::move(lock)) {}

        const device::AcceleratorDevice *device() const {
            return state_->device;
        }
        int32_t device_id() const { return state_->device_id; }
        bool accelerated() const { return state_->handle != nullptr; }
        uint32_t stream_count() const {
            return state_->handle != nullptr ? state_->stream_count : 0;
        }

        bool Submit(const mooncake_ahe_copy_range *ranges, size_t range_count,
                    uint32_t stream_key) {
            if (state_->handle == nullptr) return false;
            return ext::AheProvider::Instance().Submit(
                state_->handle, ranges, range_count, stream_key);
        }

        // Called before submitting any work under this lease. A failed create
        // leaves this lease on the implicit stream for per-range fallback.
        void *AcquireBatchStream() {
            if (accelerated()) return nullptr;
            if (!state_->batch_stream) {
                void *stream = nullptr;
                if (!state_->device->CreateStream(&stream)) return nullptr;
                state_->batch_stream = stream;
            }
            submission_stream_ = state_->batch_stream;
            return submission_stream_;
        }

        bool Synchronize() {
            if (state_->handle == nullptr) {
                // Another device may have been selected since submission.
                state_->device->SetContext(state_->device_id);
                return state_->device->SynchronizeStream(submission_stream_);
            }
            return ext::AheProvider::Instance().Sync(state_->handle);
        }

       private:
        // A later small batch may use nullptr even if the device has a stream.
        void *submission_stream_ = nullptr;
        std::shared_ptr<DeviceState> state_;
        std::unique_lock<std::mutex> lock_;
    };

    explicit DfsH2dStreamPool(size_t streams_per_device)
        : streams_per_device_(streams_per_device) {}

    ~DfsH2dStreamPool() {
        if (!Shutdown()) {
            LOG(ERROR)
                << "Failed to synchronize a DFS H2D stream during shutdown";
        }
    }

    std::unique_ptr<Lease> Acquire(
        const device::AcceleratorDevice *accelerator, int32_t device_id) {
        std::shared_ptr<DeviceState> state;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (shutting_down_) return nullptr;
            DeviceKey key{accelerator, device_id};
            auto it = states_.find(key);
            if (it == states_.end()) {
                auto created =
                    std::make_shared<DeviceState>(accelerator, device_id);
                it = states_.emplace(key, std::move(created)).first;
            }
            state = it->second;
        }

        // Wait on state->mutex only after dropping mutex_ so a multi-device
        // caller holding device A and acquiring device B cannot deadlock
        // against another caller waiting on device A while holding mutex_.
        std::unique_lock<std::mutex> state_lock(state->mutex);
        if (state->shut_down) return nullptr;
        state->device->SetContext(state->device_id);
        if (!state->initialized) {
            InitializeDevice(*state);
            state->initialized = true;
        }
        return std::make_unique<Lease>(state, std::move(state_lock));
    }

    bool Shutdown() {
        std::map<DeviceKey, std::shared_ptr<DeviceState>> states;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (shutting_down_) {
                shutdown_cv_.wait(lock,
                                  [this] { return shutdown_complete_; });
                return shutdown_succeeded_;
            }
            shutting_down_ = true;
            states.swap(states_);
        }

        bool succeeded = true;
        for (auto &[_, state] : states) {
            std::lock_guard<std::mutex> state_lock(state->mutex);
            state->shut_down = true;
            state->device->SetContext(state->device_id);
            if (state->handle != nullptr) {
                if (!ext::AheProvider::Instance().Sync(state->handle)) {
                    succeeded = false;
                }
                ext::AheProvider::Instance().Destroy(state->handle);
                state->handle = nullptr;
            }
            if (state->batch_stream) {
                if (!state->device->SynchronizeStream(state->batch_stream)) {
                    succeeded = false;
                }
                state->device->DestroyStream(state->batch_stream);
                state->batch_stream = nullptr;
            }
            state->stream_count = 0;
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            shutdown_succeeded_ = succeeded;
            shutdown_complete_ = true;
        }
        shutdown_cv_.notify_all();
        return succeeded;
    }

   private:
    void InitializeDevice(DeviceState &state) {
        ext::AheProvider &provider = ext::AheProvider::Instance();
        if (!provider.available()) return;
        const uint32_t count = static_cast<uint32_t>(streams_per_device_);
        if (count == 0) return;
        void *handle = provider.Create(state.device_id, count);
        if (handle == nullptr) return;
        state.handle = handle;
        state.stream_count = count;
    }

    const size_t streams_per_device_;
    std::mutex mutex_;
    std::condition_variable shutdown_cv_;
    std::map<DeviceKey, std::shared_ptr<DeviceState>> states_;
    bool shutting_down_ = false;
    bool shutdown_complete_ = false;
    bool shutdown_succeeded_ = true;
};

}  // namespace mooncake
