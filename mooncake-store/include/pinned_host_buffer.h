#pragma once

#include <cstddef>
#include <utility>

namespace mooncake {

using PinnedHostBufferDeleter = void (*)(void* addr);

struct PinnedHostBuffer {
    void* addr = nullptr;
    size_t size = 0;
    PinnedHostBufferDeleter deleter = nullptr;
    // Device-visible alias for mapped host allocations.
    void* device_addr = nullptr;
    // Set when an accelerator provider explicitly rejected a mapped allocation
    // due to configuration or policy so callers refuse silent unmapped fallback.
    bool policy_rejected = false;

    PinnedHostBuffer() = default;
    PinnedHostBuffer(void* addr, size_t size, PinnedHostBufferDeleter deleter,
                     void* device_addr = nullptr)
        : addr(addr), size(size), deleter(deleter), device_addr(device_addr) {}

    PinnedHostBuffer(const PinnedHostBuffer&) = delete;
    PinnedHostBuffer& operator=(const PinnedHostBuffer&) = delete;

    PinnedHostBuffer(PinnedHostBuffer&& other) noexcept
        : addr(other.addr),
          size(other.size),
          deleter(other.deleter),
          device_addr(other.device_addr),
          policy_rejected(other.policy_rejected) {
        other.addr = nullptr;
        other.size = 0;
        other.deleter = nullptr;
        other.device_addr = nullptr;
        other.policy_rejected = false;
    }
    PinnedHostBuffer& operator=(PinnedHostBuffer&& other) noexcept {
        if (this != &other) {
            reset();
            addr = other.addr;
            size = other.size;
            deleter = other.deleter;
            device_addr = other.device_addr;
            policy_rejected = other.policy_rejected;
            other.addr = nullptr;
            other.size = 0;
            other.deleter = nullptr;
            other.device_addr = nullptr;
            other.policy_rejected = false;
        }
        return *this;
    }

    ~PinnedHostBuffer() { reset(); }

    void reset() {
        if (addr && deleter) deleter(addr);
        addr = nullptr;
        size = 0;
        deleter = nullptr;
        device_addr = nullptr;
        policy_rejected = false;
    }
};

}  // namespace mooncake
