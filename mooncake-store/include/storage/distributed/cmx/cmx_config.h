#pragma once

#include <cstdint>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

// Aligned with CMX_BURST_GIN_IOCTX_MAX_PAYLOAD_BYTES (64 MiB - 4 KiB).
inline constexpr uint64_t kCmxDefaultMaxValueSize =
    64ULL * 1024 * 1024 - 4096ULL;
inline constexpr uint32_t kCmxDefaultMaxKeySize = 1024;
inline constexpr uint32_t kCmxMaxKeySize = 1024;
// "mc1:" (4 bytes) + hex encoding of a minimum 1-byte logical key (2 bytes).
inline constexpr size_t kCmxMinEncodedKeyBytes = 6;

struct CmxConfig {
    uint32_t io_depth = 16;
    bool enable_direct_dram_io = false;
    bool enable_shared_window = false;
    uint32_t max_active_batchgets = 4;
    bool enable_fg_priority = false;
    uint32_t max_consecutive_fg_chunks = 4;
    uint32_t chunks_per_dispatch = 1;
    uint32_t submit_batch_size = 1;
    uint32_t max_inflight_batches = 0;  // Zero preserves legacy object-based chunks.

    std::string key_prefix;
    uint64_t max_value_size = kCmxDefaultMaxValueSize;
    uint32_t max_key_size = kCmxDefaultMaxKeySize;
    uint64_t operation_timeout_ms = 30000;

    // CMX Client C ABI v1 CPU + DRAM settings.
    std::string sdk_library_path = "libcmx_sdk.so";
    std::string deployment_config_path;
    std::string bucket_name = "default";
    std::string instance_key;
    std::string worker_id;
    uint64_t staging_buffer_bytes = 64ULL * 1024 * 1024;
    uint32_t close_timeout_ms = 5000;
    uint32_t poll_interval_us = 50;

    bool Validate() const;
};

// Loads CMX configuration from environment variables and optionally overlays
// YAML settings from `config_path` when non-empty.
tl::expected<CmxConfig, ErrorCode> LoadCmxConfig(
    const std::string& config_path = {});

}  // namespace mooncake
