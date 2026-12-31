#pragma once

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <string_view>

namespace mooncake {

// Master memory pressure eviction: when the Master process RSS exceeds the
// configured threshold, evict whole DFS-only objects until it drops back
// under it.
//
//   MOONCAKE_MASTER_MEMORY_EVICT_THRESHOLD_BYTES  trigger threshold, 0 = off
//   MOONCAKE_MASTER_MEMORY_EVICT_RATIO            per-round target as a
//                                                 fraction of the key count,
//                                                 decimal only, default 0.10
struct KeyPressureConfig {
    uint64_t threshold_bytes = 0;
    uint64_t numerator = 1;
    uint64_t denominator = 10;

    bool Enabled() const { return threshold_bytes > 0; }

    bool OverRss(uint64_t rss_bytes) const {
        return Enabled() && rss_bytes > threshold_bytes;
    }

    // ceil(count * numerator / denominator). Uses 128-bit math so that a
    // hundred-million key table cannot overflow.
    uint64_t Target(uint64_t count) const {
        if (!Enabled() || count == 0) return 0;
        using Wide = __uint128_t;
        return static_cast<uint64_t>((Wide(count) * numerator + denominator - 1) /
                                     denominator);
    }

    void Validate() const {
        if (!numerator || !denominator || numerator > denominator) {
            throw std::invalid_argument(
                "Invalid MOONCAKE_MASTER_MEMORY_EVICT_RATIO");
        }
    }

    static KeyPressureConfig FromEnvironment() {
        KeyPressureConfig config;
        constexpr auto threshold_name =
            "MOONCAKE_MASTER_MEMORY_EVICT_THRESHOLD_BYTES";
        constexpr auto ratio_name = "MOONCAKE_MASTER_MEMORY_EVICT_RATIO";
        if (auto value = std::getenv(threshold_name)) {
            config.threshold_bytes = ParseUnsigned(value, threshold_name);
        }
        if (auto value = std::getenv(ratio_name)) {
            ParseRatio(value, ratio_name, config);
        }
        return config;
    }

   private:
    static uint64_t ParseUnsigned(std::string_view value, const char* name) {
        uint64_t number = 0;
        const auto end = value.data() + value.size();
        const auto result = std::from_chars(value.data(), end, number);
        if (value.empty() || result.ec != std::errc{} || result.ptr != end) {
            throw std::invalid_argument(std::string("Invalid ") + name);
        }
        return number;
    }

    // Decimal fractions only: "1", "0.1", "0.10". Rejects "1/10", signs,
    // exponents, empty strings, more than one dot, a trailing dot, and more
    // than 18 fractional digits.
    static void ParseRatio(std::string_view value, const char* name,
                           KeyPressureConfig& config) {
        if (value.empty()) {
            throw std::invalid_argument(std::string("Invalid ") + name);
        }
        std::string digits(value);
        const auto dot = digits.find('.');
        if (dot == std::string::npos) {
            config.denominator = 1;
        } else {
            const auto decimals = digits.size() - dot - 1;
            if (decimals == 0 || decimals > 18 ||
                digits.find('.', dot + 1) != std::string::npos) {
                throw std::invalid_argument(std::string("Invalid ") + name);
            }
            digits.erase(dot, 1);
            uint64_t denominator = 1;
            for (size_t i = 0; i < decimals; ++i) denominator *= 10;
            config.denominator = denominator;
        }
        config.numerator = ParseUnsigned(digits, name);
        config.Validate();
    }
};

}  // namespace mooncake
