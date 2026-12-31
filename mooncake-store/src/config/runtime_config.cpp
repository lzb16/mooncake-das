#include "config/runtime_config.h"

#include <cmath>
#include <limits>
#include <optional>
#include <string>
#include <utility>

#include "config/distributed_storage_config.h"
#include "l4/master/master_l4_extension.h"
#include "rpc_service.h"

namespace mooncake {
namespace {

using Tuning = MasterService::DfsBucketTuning;
using Update = MasterService::DfsBucketTuningUpdate;
using Result = RuntimeConfigManager::Result;

constexpr char kMaxBuckets[] = "MOONCAKE_DFS_MAX_BUCKET_COUNT";
constexpr char kHeartbeat[] = "MOONCAKE_OFFLOAD_DFS_HEARTBEAT_INTERVAL_SECONDS";
constexpr char kFixedTimeout[] = "MOONCAKE_DFS_BATCH_TIMEOUT_FIXED_MS";
constexpr char kFilter[] = "DFS_FILTER_MODE";

// Bind the read and partial-update fields together. Watermark ordering,
// allocation bounds and worker availability are validated by the allocator.
template <typename T>
struct TuningField {
    const char* name;
    T Tuning::*read;
    std::optional<T> Update::*write;
    T initial;
};

const DistributedStorageConfig defaults{};
const TuningField<int64_t> counts[] = {
    {"MOONCAKE_DFS_READY_BUCKET_COUNT", &Tuning::ready_bucket_count,
     &Update::ready_bucket_count, defaults.ready_bucket_target},
    {"MOONCAKE_DFS_BUCKET_ALLOCATION_TIMEOUT_MS",
     &Tuning::bucket_allocation_timeout_ms, &Update::bucket_allocation_timeout_ms,
     defaults.bucket_allocation_timeout_ms},
    {"MOONCAKE_DFS_EVICTION_CHECK_INTERVAL",
     &Tuning::eviction_check_interval_seconds,
     &Update::eviction_check_interval_seconds, defaults.eviction_check_interval.count()},
};
const TuningField<double> ratios[] = {
    {"MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", &Tuning::eviction_high_watermark,
     &Update::eviction_high_watermark, defaults.eviction_high_watermark},
    {"MOONCAKE_DFS_EVICTION_LOW_WATERMARK", &Tuning::eviction_low_watermark,
     &Update::eviction_low_watermark, defaults.eviction_low_watermark},
};

Json::Value Number(double v) { return Json::Value(v); }

template <typename T>
Json::Value Number(T v) {
    return Json::Value(static_cast<Json::UInt64>(v));
}

Json::Value Changed(std::string_view name, Json::Value previous,
                    Json::Value current) {
    Json::Value result;
    result["name"] = std::string(name);
    result["previous"] = std::move(previous);
    result["current"] = std::move(current);
    result["persistent"] = false;
    result["success"] = true;
    return result;
}

template <typename T>
Result Apply(WrappedMasterService& service, const TuningField<T>& field, T v) {
    Update update;
    update.*field.write = v;
    auto result = service.SetDfsBucketTuning(update);
    if (!result) return tl::make_unexpected(result.error());
    return Changed(field.name, Number(result->previous.*field.read),
                   Number(result->current.*field.read));
}

}  // namespace

RuntimeConfigManager::Result RuntimeConfigManager::Get(std::string_view name) const {
    Json::Value rows(Json::arrayValue);
    auto add = [&](const char* key, const char* type, auto initial, auto current,
                   bool writable = true) {
        if (!name.empty() && name != key) return;
        Json::Value row;
        row["name"] = key;
        row["backend"] = "l4";
        row["type"] = type;
        row["default"] = Number(initial);
        row["current"] = Number(current);
        row["mutable"] = writable;
        rows.append(row);
    };

    add(kHeartbeat, "uint32", l4::MasterL4Extension::kDefaultDfsHeartbeatSeconds,
        service_.GetDfsHeartbeatInterval());
    add(kFixedTimeout, "uint64", kDefaultDfsBatchTimeoutFixedMs,
        service_.GetDfsBatchTimeoutFixedMs());
    add(kFilter, "uint8", l4::MasterL4Extension::kDefaultDfsFilterMode,
        service_.GetDfsFilterMode());

    // A non-bucket Master still has the three global DFS controls above.
    // Do not report startup defaults as live allocator values.
    if (name.empty() || name == kMaxBuckets) {
        auto limit = service_.GetDfsMaxBucketCount();
        if (limit) {
            add(kMaxBuckets, "int64", defaults.max_bucket_count, *limit);
        } else if (!name.empty()) {
            return tl::make_unexpected(limit.error());
        }
    }
    if (name.empty() || rows.empty()) {
        bool known = name.empty();
        for (const auto& f : counts) known |= name == f.name;
        for (const auto& f : ratios) known |= name == f.name;
        if (!known) return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        auto snapshot = service_.GetDfsBucketTuning();
        if (snapshot) {
            const auto& tuning = snapshot.value();
            for (const auto& f : counts) {
                add(f.name, "int64", f.initial, tuning.*f.read,
                    f.read != &Tuning::ready_bucket_count ||
                        service_.UsesDfsBucketCreateWorkers());
            }
            for (const auto& f : ratios) {
                add(f.name, "double", f.initial, tuning.*f.read);
            }
        } else if (!name.empty()) {
            return tl::make_unexpected(snapshot.error());
        }
    }
    Json::Value result;
    result["success"] = true;
    result["role"] = "master";
    result["configs"] = std::move(rows);
    return result;
}

RuntimeConfigManager::Result RuntimeConfigManager::Put(
    std::string_view name, const Json::Value& value) {
    const auto invalid = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    for (const auto& f : ratios) {
        if (name != f.name) continue;
        if (!value.isNumeric() || !std::isfinite(value.asDouble())) return invalid;
        return Apply(service_, f, value.asDouble());
    }
    // Do not silently coerce booleans, floating-point numbers or strings.
    if ((value.type() != Json::intValue && value.type() != Json::uintValue) ||
        !value.isUInt64()) {
        return invalid;
    }
    const uint64_t v = value.asUInt64();
    if (name == kFixedTimeout) {
        return Changed(name, Number(service_.SetDfsBatchTimeoutFixedMs(v)), value);
    }
    if (name == kHeartbeat) {
        if (v > std::numeric_limits<uint32_t>::max()) return invalid;
        auto old = service_.SetDfsHeartbeatInterval(static_cast<uint32_t>(v));
        if (!old) return tl::make_unexpected(old.error());
        return Changed(name, Number(*old), value);
    }
    if (name == kFilter) {
        if (v > 1) return invalid;
        auto old = service_.SetDfsFilterMode(static_cast<uint8_t>(v));
        if (!old) return tl::make_unexpected(old.error());
        return Changed(name, Number(*old), value);
    }
    if (name == kMaxBuckets) {
        if (!v || v > std::numeric_limits<int32_t>::max()) return invalid;
        auto old = service_.SetDfsMaxBucketCount(static_cast<int64_t>(v));
        if (!old) return tl::make_unexpected(old.error());
        return Changed(name, Number(*old), value);
    }
    for (const auto& f : counts) {
        if (name != f.name) continue;
        if (!value.isInt64()) return invalid;
        return Apply(service_, f, static_cast<int64_t>(v));
    }
    return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
}

}  // namespace mooncake
