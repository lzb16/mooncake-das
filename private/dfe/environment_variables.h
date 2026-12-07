#pragma once

#include <cstdint>

#include "ext/mooncake_private_ext_abi.h"

namespace mooncake::private_dfe {

struct EnvironmentConfig {
    uint64_t bucket_batch_alignment = 512ULL * 1024;
    bool batch_read_merge_enabled = true;
    uint32_t batch_read_threads = 32;
    uint32_t batch_read_stride = 2;
    bool write_context_enabled = true;
    uint64_t read_protection_chunks = 4;
    uint64_t write_protection_chunks = 1;
    double prefetch_capacity_ratio = 0.5;
};

int InitializeEnvironment(const mooncake_ext_env* environment,
                          EnvironmentConfig* config);

}  // namespace mooncake::private_dfe
