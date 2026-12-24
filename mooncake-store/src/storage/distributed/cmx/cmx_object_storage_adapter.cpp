#include "storage/distributed/cmx/cmx_io_perf.h"
#include "storage/distributed/cmx/cmx_object_storage_adapter.h"

#include <array>
#include <unordered_set>
#include <utility>

#include <glog/logging.h>

#include "storage/distributed/cmx/cmx_config.h"
#include "storage/distributed/cmx/cmx_sdk_driver.h"

namespace mooncake {
namespace {

template <typename T>
std::vector<tl::expected<T, ErrorCode>> Errors(size_t count, ErrorCode error) {
    std::vector<tl::expected<T, ErrorCode>> results;
    results.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        results.emplace_back(tl::make_unexpected(error));
    }
    return results;
}

template <typename T, typename Call, typename Convert>
void RunCmxBatch(const std::vector<size_t>& request_indices,
                 std::vector<tl::expected<T, ErrorCode>>& results, Call&& call,
                 Convert&& convert) {
    if (request_indices.empty()) return;
    try {
        auto driver_results = call();
        if (driver_results.size() != request_indices.size()) {
            for (size_t index : request_indices) {
                results[index] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            return;
        }
        for (size_t i = 0; i < driver_results.size(); ++i) {
            results[request_indices[i]] =
                convert(std::move(driver_results[i]), request_indices[i]);
        }
    } catch (...) {
        for (size_t index : request_indices) {
            results[index] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
}

}  // namespace

CmxObjectStorageAdapter::CmxObjectStorageAdapter(std::string config_path)
    : config_path_(std::move(config_path)) {}

CmxObjectStorageAdapter::CmxObjectStorageAdapter(
    std::unique_ptr<CmxDriver> driver)
    : driver_(std::move(driver)) {}

CmxObjectStorageAdapter::~CmxObjectStorageAdapter() {
    if (initialized_ && driver_) {
        driver_->Shutdown();
    }
}

tl::expected<ObjectKey, ErrorCode> CmxObjectStorageAdapter::EncodeKey(
    std::string_view logical_key) const {
    if (logical_key.empty() || !driver_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto encoded = EncodeCmxKey(logical_key, driver_->KeyPrefix());
    if (!IsCmxKeyStringSafe(encoded, driver_->MaxKeySize())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return encoded;
}

tl::expected<void, ErrorCode> CmxObjectStorageAdapter::Init() {
    if (initialized_) return {};
    if (!driver_) {
        auto config = LoadCmxConfig(config_path_);
        if (!config) return tl::make_unexpected(config.error());
        auto driver = CreateCmxSdkDriver(*config);
        if (!driver) return tl::make_unexpected(driver.error());
        driver_ = std::move(*driver);
    }
    if (!driver_) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    auto init = driver_->Init();
    if (!init) return init;
    if (driver_->MaxValueSize() == 0 ||
        driver_->MaxKeySize() < kCmxMinEncodedKeyBytes ||
        driver_->MaxKeySize() > kCmxMaxKeySize ||
        driver_->KeyPrefix().find('\0') != std::string::npos ||
        driver_->KeyPrefix().size() >
            driver_->MaxKeySize() - kCmxMinEncodedKeyBytes) {
        driver_->Shutdown();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    initialized_ = true;
    LOG(INFO) << "CMX ObjectStorageAdapter initialized, max_value_size="
              << driver_->MaxValueSize()
              << ", max_key_size=" << driver_->MaxKeySize();
    return {};
}

tl::expected<void, ErrorCode> CmxObjectStorageAdapter::CheckHealth() {
    if (!initialized_ || !driver_) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return driver_->CheckHealth();
}

tl::expected<void, ErrorCode> CmxObjectStorageAdapter::Put(
    const std::string& logical_key, std::span<const char> data) {
    iovec iov{const_cast<char*>(data.data()), data.size()};
    return PutV(logical_key, &iov, 1);
}

tl::expected<void, ErrorCode> CmxObjectStorageAdapter::PutV(
    const std::string& logical_key, const iovec* iov, int iovcnt) {
    auto results = PutBatch({{logical_key, iov, iovcnt}});
    return std::move(results.front());
}

std::vector<tl::expected<void, ErrorCode>> CmxObjectStorageAdapter::PutBatch(
    const std::vector<ObjectPutRequest>& requests) {
    if (!initialized_) {
        return Errors<void>(requests.size(), ErrorCode::INTERNAL_ERROR);
    }
    ObjectStorageIoResults results(requests.size());
    std::vector<CmxIoRequest> puts;
    std::vector<size_t> put_indices;
    puts.reserve(requests.size());
    put_indices.reserve(requests.size());
    std::unordered_set<std::string> keys;
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        if (!request.iov || request.iovcnt <= 0) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        auto key = EncodeKey(request.logical_key);
        if (!key) {
            results[i] = tl::make_unexpected(key.error());
            continue;
        }
        std::vector<Slice> slices;
        slices.reserve(static_cast<size_t>(request.iovcnt));
        uint64_t size = 0;
        bool valid = true;
        for (int j = 0; j < request.iovcnt; ++j) {
            const auto& iov = request.iov[j];
            if (!iov.iov_base || iov.iov_len == 0 ||
                iov.iov_len > driver_->MaxValueSize() - size) {
                valid = false;
                break;
            }
            size += iov.iov_len;
            slices.push_back({iov.iov_base, iov.iov_len});
        }
        if (!valid || size == 0) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        if (!keys.insert(*key).second) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        puts.push_back({std::move(*key), std::move(slices), size});
        put_indices.push_back(i);
    }

    if (puts.empty()) return results;

    RunCmxBatch<void>(
        put_indices, results, [&] { return driver_->BatchPut(puts); },
        [](auto result, size_t) { return result; });
    return results;
}

tl::expected<size_t, ErrorCode> CmxObjectStorageAdapter::Get(
    const std::string& logical_key, void* buf, size_t len) {
    auto results = GetBatch({{logical_key, buf, len}});
    return std::move(results.front());
}

std::vector<tl::expected<size_t, ErrorCode>> CmxObjectStorageAdapter::GetBatch(
    const std::vector<ObjectGetRequest>& requests) {
    if (!initialized_) {
        return Errors<size_t>(requests.size(), ErrorCode::INTERNAL_ERROR);
    }
    const auto perf_start = cmx_perf::Level() ? cmx_perf::Now() : 0;
    std::vector<tl::expected<size_t, ErrorCode>> results(requests.size());
    std::vector<CmxIoRequest> gets;
    std::vector<size_t> get_indices;
    gets.reserve(requests.size());
    get_indices.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        auto key = EncodeKey(request.logical_key);
        if (!key || !request.buffer || request.size == 0 ||
            request.size > driver_->MaxValueSize()) {
            results[i] = tl::make_unexpected(key ? ErrorCode::INVALID_PARAMS
                                                 : key.error());
            continue;
        }
        gets.push_back(
            {std::move(*key), {{request.buffer, request.size}}, request.size});
        get_indices.push_back(i);
    }
    cmx_perf::AdapterScope perf_scope(perf_start, requests.size());
    RunCmxBatch<size_t>(
        get_indices, results, [&] { return driver_->BatchGet(gets); },
        [&](auto result,
            size_t request_index) -> tl::expected<size_t, ErrorCode> {
            if (!result) return tl::make_unexpected(result.error());
            return requests[request_index].size;
        });
    return results;
}

tl::expected<bool, ErrorCode> CmxObjectStorageAdapter::Exists(
    const std::string& logical_key) {
    if (!initialized_ || !driver_) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto key = EncodeKey(logical_key);
    if (!key) return tl::make_unexpected(key.error());
    return driver_->Exists(*key);
}

tl::expected<void, ErrorCode> CmxObjectStorageAdapter::Delete(
    const std::string& logical_key) {
    const std::array<std::string, 1> keys{logical_key};
    auto result = DeleteBatch(keys);
    return std::move(result.front());
}

ObjectStorageIoResults CmxObjectStorageAdapter::DeleteBatch(
    std::span<const std::string> logical_keys) {
    if (!initialized_) {
        return Errors<void>(logical_keys.size(), ErrorCode::INTERNAL_ERROR);
    }
    return Errors<void>(logical_keys.size(), ErrorCode::NOT_SUPPORTED);
}

tl::expected<std::vector<KeyInfo>, ErrorCode>
CmxObjectStorageAdapter::ListKeys() {
    if (!initialized_ || !driver_) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
}

}  // namespace mooncake
