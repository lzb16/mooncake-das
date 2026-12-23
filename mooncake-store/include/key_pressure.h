#pragma once

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace mooncake {

struct KeyPressureConfig {
    uint64_t keys = 0;
    uint64_t rss_bytes = 0;
    uint64_t numerator = 1;
    uint64_t denominator = 10;

    bool Enabled() const { return keys || rss_bytes; }

    void Validate() const {
        if (!numerator || numerator > denominator) {
            throw std::invalid_argument(
                "Invalid MOONCAKE_MASTER_KEY_EVICT_RATIO");
        }
    }

    bool OverKeys(uint64_t count) const { return keys && count > keys; }

    bool OverRss(std::optional<uint64_t> rss) const {
        return rss_bytes && rss && *rss > rss_bytes;
    }

    static KeyPressureConfig FromEnvironment() {
        KeyPressureConfig config;
        constexpr auto key_name = "MOONCAKE_MASTER_KEY_EVICT_THRESHOLD";
        constexpr auto rss_name = "MOONCAKE_MASTER_RSS_EVICT_THRESHOLD_BYTES";
        constexpr auto ratio_name = "MOONCAKE_MASTER_KEY_EVICT_RATIO";
        if (auto value = std::getenv(key_name)) {
            config.keys = ParseUnsigned(value, key_name);
        }
        if (auto value = std::getenv(rss_name)) {
            config.rss_bytes = ParseUnsigned(value, rss_name);
        }
        if (auto value = std::getenv(ratio_name)) {
            std::string digits(value);
            auto dot = digits.find('.');
            config.denominator = 1;
            if (dot != std::string::npos) {
                auto decimals = digits.size() - dot - 1;
                if (!decimals || decimals > 18) {
                    throw std::invalid_argument(ratio_name);
                }
                digits.erase(dot, 1);
                for (size_t i = 0; i < decimals; ++i) {
                    config.denominator *= 10;
                }
            }
            config.numerator = ParseUnsigned(digits, ratio_name);
            config.Validate();
        }
        return config;
    }

    struct Quota {
        uint64_t cpu;
        uint64_t dfs;
        bool Empty() const { return !cpu && !dfs; }
    };

    Quota Plan(uint64_t count, uint64_t cpu, uint64_t dfs) const {
        if (!dfs || !count) return {};
        Validate();
        using Wide = __uint128_t;
        const auto target = static_cast<uint64_t>(
            (Wide(count) * numerator + denominator - 1) / denominator);
        const auto memory =
            static_cast<uint64_t>(Wide(target) * cpu / (Wide(cpu) + dfs));
        return {memory, target - memory};
    }

   private:
    static uint64_t ParseUnsigned(std::string_view value, const char* name) {
        uint64_t number = 0;
        const auto end = value.data() + value.size();
        auto result = std::from_chars(value.data(), end, number);
        if (result.ec != std::errc{} || result.ptr != end) {
            throw std::invalid_argument(std::string("Invalid ") + name);
        }
        return number;
    }
};

}  // namespace mooncake
