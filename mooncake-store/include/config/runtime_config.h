#pragma once

#include <string_view>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif
#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

class WrappedMasterService;

// Request-scoped facade over the active Master. Never cache effective values:
// legacy administration endpoints may change them between requests.
class RuntimeConfigManager {
   public:
    explicit RuntimeConfigManager(WrappedMasterService& service)
        : service_(service) {}

    using Result = tl::expected<Json::Value, ErrorCode>;
    Result Get(std::string_view name) const;
    Result Put(std::string_view name, const Json::Value& value);

   private:
    WrappedMasterService& service_;
};

}  // namespace mooncake
