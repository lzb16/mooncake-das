#include "environment_variables.h"

#include <cctype>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string_view>

namespace mooncake::private_dfe {
namespace {

const char* Get(const mooncake_ext_env* environment, const char* name) {
    const char* value = environment != nullptr && environment->get != nullptr
                            ? environment->get(environment->context, name)
                            : nullptr;
    return value;
}

std::optional<bool> ParseBool(std::string_view value) {
    while (!value.empty() &&
           std::isspace(static_cast<unsigned char>(value.front()))) {
        value.remove_prefix(1);
    }
    while (!value.empty() &&
           std::isspace(static_cast<unsigned char>(value.back()))) {
        value.remove_suffix(1);
    }
    auto equal_ci = [value](std::string_view token) {
        if (value.size() != token.size()) return false;
        for (size_t i = 0; i < value.size(); ++i) {
            const char lhs = value[i] >= 'A' && value[i] <= 'Z'
                                 ? static_cast<char>(value[i] - 'A' + 'a')
                                 : value[i];
            const char rhs = token[i] >= 'A' && token[i] <= 'Z'
                                 ? static_cast<char>(token[i] - 'A' + 'a')
                                 : token[i];
            if (lhs != rhs) return false;
        }
        return true;
    };
    if (equal_ci("1") || equal_ci("true") || equal_ci("yes") ||
        equal_ci("on") || equal_ci("enable")) return true;
    if (equal_ci("0") || equal_ci("false") || equal_ci("no") ||
        equal_ci("off") || equal_ci("disable")) return false;
    return std::nullopt;
}

template <typename T>
std::optional<T> ParseUnsigned(const char* raw) {
    if (raw == nullptr || *raw == '\0' || raw[0] == '-') return std::nullopt;
    errno = 0;
    char* end = nullptr;
    const unsigned long long value = std::strtoull(raw, &end, 10);
    if (errno != 0 || end == raw || *end != '\0' ||
        value > std::numeric_limits<T>::max()) return std::nullopt;
    return static_cast<T>(value);
}

std::optional<double> ParseRatio(const char* raw) {
    if (raw == nullptr || *raw == '\0') return std::nullopt;
    errno = 0;
    char* end = nullptr;
    const double value = std::strtod(raw, &end);
    if (errno != 0 || end == raw || *end != '\0' || !std::isfinite(value) ||
        value < 0.0 || value > 1.0) return std::nullopt;
    return value;
}

template <typename T>
T ReadPositive(const mooncake_ext_env* environment, const char* name, T value,
              T minimum, T maximum) {
    const auto parsed = ParseUnsigned<T>(Get(environment, name));
    return parsed.has_value() && *parsed >= minimum && *parsed <= maximum
               ? *parsed
               : value;
}

bool ReadBool(const mooncake_ext_env* environment, const char* name, bool value) {
    const char* raw = Get(environment, name);
    if (raw == nullptr) return value;
    const auto parsed = ParseBool(std::string_view(raw));
    return parsed.value_or(value);
}

}  // namespace

int InitializeEnvironment(const mooncake_ext_env* environment,
                          EnvironmentConfig* config) {
    if (config == nullptr || environment == nullptr || environment->get == nullptr) {
        return MOONCAKE_EXT_STATUS_INVALID_ARGUMENT;
    }
    config->bucket_batch_alignment = ReadPositive<uint64_t>(
        environment, "MOONCAKE_DFS_BUCKET_BATCH_ALIGNMENT",
        config->bucket_batch_alignment, 0, std::numeric_limits<uint64_t>::max());
    config->batch_read_merge_enabled = ReadBool(
        environment, "MOONCAKE_DFS_BATCH_READ_MERGE_ENABLED",
        config->batch_read_merge_enabled);
    config->batch_read_threads = ReadPositive<uint32_t>(
        environment, "MOONCAKE_DFS_BATCH_READ_THREADS", config->batch_read_threads,
        1, 256);
    config->batch_read_stride = ReadPositive<uint32_t>(
        environment, "MOONCAKE_DFS_BATCH_READ_STRIDE", config->batch_read_stride,
        1, 256);
    config->write_context_enabled = ReadBool(
        environment, "MOONCAKE_DFS_POSIX_WRITE_CONTEXT_ENABLED",
        config->write_context_enabled);
    config->read_protection_chunks = ReadPositive<uint64_t>(
        environment, "MC_STORE_DFS_READ_PROTECTION_CHUNKS",
        config->read_protection_chunks, 1, std::numeric_limits<uint64_t>::max());
    config->write_protection_chunks = ReadPositive<uint64_t>(
        environment, "MC_STORE_DFS_WRITE_PROTECTION_CHUNKS",
        config->write_protection_chunks, 1, std::numeric_limits<uint64_t>::max());
    const char* raw = Get(environment, "MC_STORE_DFS_PREFETCH_CAPACITY_RATIO");
    const auto ratio = ParseRatio(raw);
    if (ratio.has_value()) config->prefetch_capacity_ratio = *ratio;
    return MOONCAKE_EXT_STATUS_OK;
}

}  // namespace mooncake::private_dfe
