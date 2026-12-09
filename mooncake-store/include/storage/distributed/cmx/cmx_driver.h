#pragma once

#include <array>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "storage/distributed/object_storage_adapter.h"
#include "storage/distributed/cmx/cmx_config.h"
#include "types.h"

namespace mooncake {

inline bool IsCmxKeyStringSafe(std::string_view key,
                               size_t max_key_size = kCmxDefaultMaxKeySize) {
    return !key.empty() && key.size() <= max_key_size &&
           key.find('\0') == std::string_view::npos;
}

// Reversibly encodes an arbitrary Mooncake logical key into a printable,
// NUL-free provider key with optional cluster prefix.
inline ObjectKey EncodeCmxKey(std::string_view logical_key,
                              std::string_view prefix = {}) {
    std::string encoded;
    encoded.reserve(prefix.size() + 4 + logical_key.size() * 2);
    encoded.append(prefix);
    encoded.append("mc1:");
    constexpr char kHexDigits[] = "0123456789abcdef";
    for (unsigned char byte : logical_key) {
        encoded.push_back(kHexDigits[byte >> 4]);
        encoded.push_back(kHexDigits[byte & 0x0f]);
    }
    return encoded;
}

// Derives the deterministic 128-bit digest used by CmxKvbIdC::akey.
inline std::array<uint8_t, 16> DeriveCmxAkey16(std::string_view provider_key) {
    uint64_t h1 = 14695981039346656037ULL;
    uint64_t h2 = 0x9e3779b97f4a7c15ULL;
    for (unsigned char ch : provider_key) {
        h1 ^= ch;
        h1 *= 1099511628211ULL;
        h2 ^= static_cast<uint64_t>(ch) + 0x9e3779b97f4a7c15ULL;
        h2 *= 0xff51afd7ed558ccdULL;
        h2 ^= (h2 >> 33);
    }
    h1 ^= h1 >> 33;
    h1 *= 0xff51afd7ed558ccdULL;
    h1 ^= h1 >> 33;
    h2 ^= h2 >> 33;
    h2 *= 0xc4ceb9fe1a85ec53ULL;
    h2 ^= h2 >> 33;

    std::array<uint8_t, 16> out{};
    for (int i = 0; i < 8; ++i) {
        out[i] = static_cast<uint8_t>((h1 >> (i * 8)) & 0xffU);
        out[8 + i] = static_cast<uint8_t>((h2 >> (i * 8)) & 0xffU);
    }
    return out;
}

struct CmxIoRequest {
    ObjectKey provider_key;
    std::vector<Slice> slices;
    uint64_t size = 0;
};

using CmxIoResults = std::vector<tl::expected<void, ErrorCode>>;

/**
 * @brief Pure virtual abstraction over CMX Client SDK so the
 *        Mooncake adapter and unit tests build independently of vendor headers.
 */
class CmxDriver {
   public:
    virtual ~CmxDriver() = default;

    virtual tl::expected<void, ErrorCode> Init() = 0;
    virtual void Shutdown() {}
    virtual tl::expected<void, ErrorCode> CheckHealth() {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    virtual uint64_t MaxValueSize() const = 0;
    virtual uint32_t MaxKeySize() const { return kCmxDefaultMaxKeySize; }
    virtual const std::string& KeyPrefix() const {
        static const std::string kEmpty;
        return kEmpty;
    }
    virtual CmxIoResults BatchPut(std::span<const CmxIoRequest> requests) = 0;
    virtual CmxIoResults BatchGet(std::span<const CmxIoRequest> requests) = 0;
    virtual tl::expected<bool, ErrorCode> Exists(
        const ObjectKey& provider_key) = 0;
};

}  // namespace mooncake
