#include "storage/distributed/cmx/cmx_config.h"

#include <algorithm>
#include <array>
#include <limits>
#include <string_view>
#include <string>

#include <glog/logging.h>
#include <yaml-cpp/yaml.h>

#include "environ.h"
#include "environment_variables.h"

namespace mooncake {
namespace {

void OverlayString(const YAML::Node& node, const char* key, std::string& out) {
    if (node[key] && !node[key].IsNull()) {
        out = node[key].as<std::string>();
    }
}

template <typename T>
void OverlayValue(const YAML::Node& node, const char* key, T& out) {
    if (node[key] && !node[key].IsNull()) {
        out = node[key].as<T>();
    }
}

tl::expected<void, ErrorCode> OverlayFromYaml(const std::string& path,
                                              CmxConfig& config) {
    const YAML::Node root = YAML::LoadFile(path);
    if (!root || !root.IsMap()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Reject removed interface options instead of silently accepting old
    // profiles.
    constexpr std::array<std::string_view, 21> keys{
        "io_depth",
        "enable_direct_dram_io",
        "enable_shared_window",
        "max_active_batchgets",
        "enable_fg_priority",
        "max_consecutive_fg_chunks",
        "chunks_per_dispatch",
        "submit_batch_size",
        "max_inflight_batches",
        "key_prefix",
        "max_value_size",
        "max_key_size",
        "operation_timeout_ms",
        "sdk_library_path",
        "deployment_config_path",
        "bucket_name",
        "instance_key",
        "worker_id",
        "staging_buffer_bytes",
        "close_timeout_ms",
        "poll_interval_us",
    };
    for (const auto& entry : root) {
        const auto key = entry.first.as<std::string>();
        if (std::find(keys.begin(), keys.end(), key) == keys.end()) {
            LOG(ERROR) << "Unknown CMX adapter setting '" << key << "'";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    OverlayValue(root, "io_depth", config.io_depth);
    OverlayValue(root, "enable_direct_dram_io", config.enable_direct_dram_io);
    OverlayValue(root, "enable_shared_window", config.enable_shared_window);
    OverlayValue(root, "max_active_batchgets", config.max_active_batchgets);
    OverlayValue(root, "enable_fg_priority", config.enable_fg_priority);
    OverlayValue(root, "max_consecutive_fg_chunks", config.max_consecutive_fg_chunks);
    OverlayValue(root, "chunks_per_dispatch", config.chunks_per_dispatch);
    OverlayValue(root, "submit_batch_size", config.submit_batch_size);
    OverlayValue(root, "max_inflight_batches", config.max_inflight_batches);

    OverlayString(root, "key_prefix", config.key_prefix);
    OverlayValue(root, "max_value_size", config.max_value_size);
    OverlayValue(root, "max_key_size", config.max_key_size);
    OverlayValue(root, "operation_timeout_ms", config.operation_timeout_ms);
    OverlayString(root, "sdk_library_path", config.sdk_library_path);
    OverlayString(root, "deployment_config_path",
                  config.deployment_config_path);
    OverlayString(root, "bucket_name", config.bucket_name);
    OverlayString(root, "instance_key", config.instance_key);
    OverlayString(root, "worker_id", config.worker_id);
    OverlayValue(root, "staging_buffer_bytes", config.staging_buffer_bytes);
    OverlayValue(root, "close_timeout_ms", config.close_timeout_ms);
    OverlayValue(root, "poll_interval_us", config.poll_interval_us);
    return {};
}

}  // namespace

bool CmxConfig::Validate() const {
    if (max_value_size == 0 || max_value_size > kCmxDefaultMaxValueSize) {
        return false;
    }
    if (max_key_size < kCmxMinEncodedKeyBytes ||
        max_key_size > kCmxMaxKeySize) {
        return false;
    }
    if (key_prefix.find('\0') != std::string::npos ||
        key_prefix.size() > max_key_size - kCmxMinEncodedKeyBytes) {
        return false;
    }
    if (!io_depth || !max_consecutive_fg_chunks || !chunks_per_dispatch ||
        !submit_batch_size || !max_active_batchgets) return false;
    const uint64_t timeout_limit =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / 1000000);
    if (operation_timeout_ms == 0 || operation_timeout_ms > timeout_limit) {
        return false;
    }
    if (staging_buffer_bytes < 4096 ||
        (staging_buffer_bytes % 4096) != 0 || close_timeout_ms == 0 ||
        poll_interval_us == 0) {
        return false;
    }
    if (bucket_name.find('\0') != std::string::npos ||
        instance_key.find('\0') != std::string::npos ||
        worker_id.find('\0') != std::string::npos ||
        deployment_config_path.find('\0') != std::string::npos ||
        sdk_library_path.find('\0') != std::string::npos) {
        return false;
    }
    return true;
}

tl::expected<CmxConfig, ErrorCode> LoadCmxConfig(
    const std::string& config_path) {
    CmxConfig config;
    using Variables = CmxEnvironmentVariables;

    config.max_inflight_batches = Environ::ReadOr(
        Variables::MOONCAKE_CMX_MAX_INFLIGHT_BATCHES,
        config.max_inflight_batches);
    config.submit_batch_size = Environ::ReadOr(
        Variables::MOONCAKE_CMX_SUBMIT_BATCH_SIZE, config.submit_batch_size);
    config.chunks_per_dispatch = Environ::ReadOr(
        Variables::MOONCAKE_CMX_CHUNKS_PER_DISPATCH, config.chunks_per_dispatch);
    config.max_consecutive_fg_chunks = Environ::ReadOr(
        Variables::MOONCAKE_CMX_MAX_CONSECUTIVE_FG_CHUNKS, config.max_consecutive_fg_chunks);
    config.enable_shared_window = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ENABLE_SHARED_WINDOW, config.enable_shared_window);
    config.max_active_batchgets = Environ::ReadOr(
        Variables::MOONCAKE_CMX_MAX_ACTIVE_BATCHGETS, config.max_active_batchgets);
    config.enable_direct_dram_io = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ENABLE_DIRECT_DRAM_IO,
        config.enable_direct_dram_io);
    config.enable_fg_priority = Environ::ReadOr(
        Variables::MOONCAKE_CMX_ENABLE_FG_PRIORITY, config.enable_fg_priority);
    config.io_depth =
        Environ::ReadOr(Variables::MOONCAKE_CMX_IO_DEPTH, config.io_depth);

    config.key_prefix = Environ::ReadOr(Variables::MOONCAKE_CMX_KEY_PREFIX,
                                        config.key_prefix);
    config.max_value_size = Environ::ReadOr(
        Variables::MOONCAKE_CMX_MAX_VALUE_SIZE, config.max_value_size);
    const int max_key_size = Environ::ReadOr(
        Variables::MOONCAKE_CMX_MAX_KEY_SIZE,
        static_cast<int>(config.max_key_size));
    if (max_key_size <= 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.max_key_size = static_cast<uint32_t>(max_key_size);
    config.operation_timeout_ms = Environ::ReadOr(
        Variables::MOONCAKE_CMX_OPERATION_TIMEOUT_MS,
        config.operation_timeout_ms);
    config.sdk_library_path = Environ::ReadOr(
        Variables::MOONCAKE_CMX_SDK_LIBRARY, config.sdk_library_path);
    config.deployment_config_path = Environ::ReadOr(
        Variables::MOONCAKE_CMX_DEPLOYMENT_CONFIG,
        config.deployment_config_path);
    config.bucket_name =
        Environ::ReadOr(Variables::MOONCAKE_CMX_BUCKET_NAME, config.bucket_name);
    config.instance_key = Environ::ReadOr(
        Variables::MOONCAKE_CMX_INSTANCE_KEY, config.instance_key);
    config.worker_id =
        Environ::ReadOr(Variables::MOONCAKE_CMX_WORKER_ID, config.worker_id);
    config.staging_buffer_bytes = Environ::ReadOr(
        Variables::MOONCAKE_CMX_STAGING_BUFFER_BYTES,
        config.staging_buffer_bytes);
    config.close_timeout_ms = Environ::ReadOr(
        Variables::MOONCAKE_CMX_CLOSE_TIMEOUT_MS, config.close_timeout_ms);
    config.poll_interval_us = Environ::ReadOr(
        Variables::MOONCAKE_CMX_POLL_INTERVAL_US, config.poll_interval_us);

    if (!config_path.empty()) {
        try {
            auto overlaid = OverlayFromYaml(config_path, config);
            if (!overlaid) return tl::make_unexpected(overlaid.error());
        } catch (const std::exception& error) {
            LOG(ERROR) << "Invalid CMX configuration file '" << config_path
                       << "': " << error.what();
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    if (!config.Validate()) {
        LOG(ERROR) << "CMX configuration validation failed";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return config;
}

}  // namespace mooncake
