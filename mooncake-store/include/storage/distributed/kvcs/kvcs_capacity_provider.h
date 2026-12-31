#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "segment/usage.h"
#include "types.h"

namespace mooncake {

class KvcsDriver;
struct KvcsEfcTarget;

class KvcsCapacityProvider {
   public:
    KvcsCapacityProvider(uint32_t mountpoint_index, std::string mountpoint_id,
                         std::unique_ptr<KvcsDriver> driver);
    ~KvcsCapacityProvider();

    tl::expected<DfsUsageSnapshot, ErrorCode> GetCapacity();
    tl::expected<void, ErrorCode> DeleteObject(const std::string& logical_key);

   private:
    uint32_t mountpoint_index_;
    std::string mountpoint_id_;
    // Capacity refresh and object deletion are issued from different workers;
    // the DFS watermark reclaimer may call DeleteObject while holding a Master
    // key lock, so a delete must never queue behind a slow capacity query.
    std::mutex driver_mutex_;
    std::unique_ptr<KvcsDriver> driver_;
};

tl::expected<std::unique_ptr<KvcsCapacityProvider>, ErrorCode>
CreateKvcsCapacityProvider(const KvcsEfcTarget& target);

}  // namespace mooncake
