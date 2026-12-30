#pragma once

#include "device/accelerator_device.h"

#ifdef USE_CUDA
#include <cuda_runtime.h>
#endif

namespace mooncake::device {

// Keep scatter's choice of error granularity in sync with the CUDA backend.
// Only a native batch loses per-range submission status.
inline bool UseNativeCudaHostBatch(AcceleratorVendor vendor, size_t count) {
#if defined(USE_CUDA) && CUDART_VERSION >= 13000
    return vendor == AcceleratorVendor::kNvidia && count >= 32;
#else
    (void)vendor;
    (void)count;
    return false;
#endif
}

}  // namespace mooncake::device
