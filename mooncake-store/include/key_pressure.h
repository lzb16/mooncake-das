#pragma once

#include <algorithm>
#include <charconv>
#include <chrono>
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

    bool ValidateDeployment(bool dfs_enabled, bool ha, bool oplog,
                            bool kvcs) const {
        Validate();
        if (!Enabled() || !dfs_enabled) return false;
        if (oplog) {
            throw std::invalid_argument(
                "DFS key pressure eviction cannot safely replay OpLog deletes");
        }
        if (ha && kvcs) {
            throw std::invalid_argument(
                "HA KVCS key pressure eviction requires generation-fenced "
                "deletes");
        }
        return true;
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

    Quota Plan(uint64_t count, uint64_t cpu, uint64_t dfs,
               uint64_t budget = UINT64_MAX) const {
        if (!dfs || !count) return {};
        Validate();
        using Wide = __uint128_t;
        const auto target = std::min(
            budget,
            static_cast<uint64_t>((Wide(count) * numerator + denominator - 1) /
                                  denominator));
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

// One episode lasts until a valid RSS sample returns to the threshold.
// The independent key limit remains actionable throughout the episode.
struct RssEvictionGuard {
    using Clock = std::chrono::steady_clock;
    static constexpr unsigned kMaxMisses = 3;
    unsigned misses = 0;
    std::optional<uint64_t> floor;
    Clock::time_point retry{};

    uint64_t Budget(uint64_t count, Clock::time_point now) {
        if (!floor) floor = count / 2;
        if (misses >= kMaxMisses || now < retry || count <= *floor) return 0;
        return count - *floor;
    }

    void Observe(uint64_t before, std::optional<uint64_t> after,
                 Clock::time_point now) {
        if (after && *after < before &&
            before - *after >= std::max<uint64_t>(1, before / 100)) {
            misses = 0;
            retry = {};
            return;
        }
        ++misses;
        retry = now + std::chrono::seconds(misses == 1 ? 5 : 15);
    }
};

}  // namespace mooncake
