#include "key_pressure.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <optional>
#include <stdexcept>
#include <string>

namespace mooncake::test {
namespace {

class ScopedEnvVar {
   public:
    explicit ScopedEnvVar(const char* name) : name_(name) {
        if (const char* value = std::getenv(name)) {
            original_ = value;
        }
        unsetenv(name);
    }

    ~ScopedEnvVar() {
        if (original_.has_value()) {
            setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

    void Set(const char* value) { setenv(name_.c_str(), value, 1); }

   private:
    std::string name_;
    std::optional<std::string> original_;
};

class KeyPressureConfigTest : public ::testing::Test {
   protected:
    ScopedEnvVar threshold{"MOONCAKE_MASTER_MEMORY_EVICT_THRESHOLD_BYTES"};
    ScopedEnvVar ratio{"MOONCAKE_MASTER_MEMORY_EVICT_RATIO"};
};

TEST_F(KeyPressureConfigTest, DefaultsToDisabled) {
    const auto config = KeyPressureConfig::FromEnvironment();
    EXPECT_FALSE(config.Enabled());
    EXPECT_FALSE(config.OverRss(0));
    EXPECT_EQ(config.Target(1000), 0u);
}

TEST_F(KeyPressureConfigTest, ThresholdEnablesAndComparesRss) {
    threshold.Set("1073741824");
    const auto config = KeyPressureConfig::FromEnvironment();
    ASSERT_TRUE(config.Enabled());
    EXPECT_EQ(config.threshold_bytes, 1073741824u);
    EXPECT_FALSE(config.OverRss(1073741824));
    EXPECT_TRUE(config.OverRss(1073741825));
}

TEST_F(KeyPressureConfigTest, RatioDefaultsToTenPercentRoundedUp) {
    threshold.Set("1024");
    const auto config = KeyPressureConfig::FromEnvironment();
    EXPECT_EQ(config.numerator, 1u);
    EXPECT_EQ(config.denominator, 10u);
    EXPECT_EQ(config.Target(0), 0u);
    EXPECT_EQ(config.Target(1), 1u);
    EXPECT_EQ(config.Target(10), 1u);
    EXPECT_EQ(config.Target(11), 2u);
    EXPECT_EQ(config.Target(100000000), 10000000u);
}

TEST_F(KeyPressureConfigTest, ParsesDecimalRatio) {
    threshold.Set("1024");
    ratio.Set("0.5");
    const auto config = KeyPressureConfig::FromEnvironment();
    EXPECT_EQ(config.numerator, 5u);
    EXPECT_EQ(config.denominator, 10u);
    EXPECT_EQ(config.Target(5), 3u);
}

TEST_F(KeyPressureConfigTest, ParsesLongDecimalRatio) {
    threshold.Set("1024");
    ratio.Set("0.333");
    const auto config = KeyPressureConfig::FromEnvironment();
    EXPECT_EQ(config.numerator, 333u);
    EXPECT_EQ(config.denominator, 1000u);
    EXPECT_EQ(config.Target(1000), 333u);
    EXPECT_EQ(config.Target(1001), 334u);
}

TEST_F(KeyPressureConfigTest, AcceptsOneAndTrailingZeros) {
    threshold.Set("1024");
    ratio.Set("1");
    auto config = KeyPressureConfig::FromEnvironment();
    EXPECT_EQ(config.numerator, 1u);
    EXPECT_EQ(config.denominator, 1u);
    EXPECT_EQ(config.Target(7), 7u);

    ratio.Set("1.00");
    config = KeyPressureConfig::FromEnvironment();
    EXPECT_EQ(config.numerator, 100u);
    EXPECT_EQ(config.denominator, 100u);
    EXPECT_EQ(config.Target(7), 7u);

    ratio.Set("0.10");
    config = KeyPressureConfig::FromEnvironment();
    EXPECT_EQ(config.numerator, 10u);
    EXPECT_EQ(config.denominator, 100u);
}

TEST_F(KeyPressureConfigTest, RejectsInvalidRatio) {
    threshold.Set("1024");
    for (const char* value : {"0", "0.0", "1.01", "1/10", "1.2.3", "", "5.",
                              "-0.1", "1e-1", "0.0000000000000000001"}) {
        ratio.Set(value);
        EXPECT_THROW(KeyPressureConfig::FromEnvironment(),
                     std::invalid_argument)
            << value;
    }
}

TEST_F(KeyPressureConfigTest, RejectsInvalidThreshold) {
    for (const char* value : {"", "abc", "-1", "1.5", "18446744073709551616"}) {
        threshold.Set(value);
        EXPECT_THROW(KeyPressureConfig::FromEnvironment(),
                     std::invalid_argument)
            << value;
    }
}

TEST_F(KeyPressureConfigTest, RatioWithoutThresholdStaysDisabled) {
    ratio.Set("0.5");
    const auto config = KeyPressureConfig::FromEnvironment();
    EXPECT_FALSE(config.Enabled());
    EXPECT_EQ(config.Target(100), 0u);
}

TEST_F(KeyPressureConfigTest, ValidateRejectsZeroNumerator) {
    KeyPressureConfig config;
    config.threshold_bytes = 1;
    config.numerator = 0;
    EXPECT_THROW(config.Validate(), std::invalid_argument);
}

}  // namespace
}  // namespace mooncake::test
