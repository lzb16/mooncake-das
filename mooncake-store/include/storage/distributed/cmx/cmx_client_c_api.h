#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

inline constexpr uint32_t kCmxClientAbiVersionV1 = 1u;

enum CmxResultCode : int32_t {
    CMX_OK = 0,
    CMX_E_INVALID_ARGUMENT = -1,
    CMX_E_ABI_MISMATCH = -2,
    CMX_E_UNSUPPORTED = -3,
    CMX_E_STALE_HANDLE = -4,
    CMX_E_BUSY = -5,
    CMX_E_IO = -6,
    CMX_E_INTERNAL = -7,
    CMX_E_TIMEOUT = -8,
    CMX_E_CANCELLED = -9,
    CMX_E_INDETERMINATE = -10,
    CMX_E_CLIENT_QUARANTINED = -11,
    CMX_E_NOT_READY = -12,
};

enum CmxClientStateCode : uint32_t {
    CMX_CLIENT_READY = 1,
    CMX_CLIENT_QUIESCING = 2,
    CMX_CLIENT_DRAINED = 3,
    CMX_CLIENT_FAILED = 4,
    CMX_CLIENT_QUARANTINED = 5,
    CMX_CLIENT_CLOSED = 6,
};

enum CmxKvbQueryStatusCode : uint32_t {
    CMX_KVB_COMMITTED = 1,
    CMX_KVB_MISSING = 2,
    CMX_KVB_QUERY_FAILED = 3,
};

struct CmxWorkerContextC {
    const char* instance_key;
    const char* worker_id;
    int32_t visible_device_ordinal;
    uint32_t reserved;
};

struct CmxMemRegionC {
    uint64_t address;
    uint64_t length;
};

struct CmxKvbIdC {
    uint8_t dkey[16];
    uint8_t akey[16];
};

struct CmxKvbQueryResultC {
    uint32_t status;
    uint32_t stable_error_code;
    uint64_t length;
};

struct CmxKvbIoDescC {
    CmxKvbIdC kvb;
    uint64_t memory;
    uint64_t memory_offset;
    uint64_t object_offset;
    uint64_t length;
    uint64_t kvb_length;
};

struct CmxKvbCompletionC {
    uint64_t op_id;
    int32_t result;
    uint32_t reserved;
};

static_assert(sizeof(CmxWorkerContextC) == 24,
              "CmxWorkerContextC size must match cmx_worker_context");
static_assert(offsetof(CmxWorkerContextC, instance_key) == 0);
static_assert(offsetof(CmxWorkerContextC, worker_id) == 8);
static_assert(offsetof(CmxWorkerContextC, visible_device_ordinal) == 16);
static_assert(offsetof(CmxWorkerContextC, reserved) == 20);

static_assert(sizeof(CmxMemRegionC) == 16,
              "CmxMemRegionC size must match v1 cmx_mem_region");
static_assert(offsetof(CmxMemRegionC, length) == 8);

static_assert(sizeof(CmxKvbIdC) == 32,
              "CmxKvbIdC size must match cmx_kvb_id");
static_assert(offsetof(CmxKvbIdC, akey) == 16);

static_assert(sizeof(CmxKvbQueryResultC) == 16,
              "CmxKvbQueryResultC size must match cmx_kvb_query_result");
static_assert(offsetof(CmxKvbQueryResultC, stable_error_code) == 4);
static_assert(offsetof(CmxKvbQueryResultC, length) == 8);

static_assert(sizeof(CmxKvbIoDescC) == 72,
              "CmxKvbIoDescC size must match cmx_kvb_io_desc");
static_assert(offsetof(CmxKvbIoDescC, memory) == 32);
static_assert(offsetof(CmxKvbIoDescC, memory_offset) == 40);
static_assert(offsetof(CmxKvbIoDescC, object_offset) == 48);
static_assert(offsetof(CmxKvbIoDescC, length) == 56);
static_assert(offsetof(CmxKvbIoDescC, kvb_length) == 64);

static_assert(sizeof(CmxKvbCompletionC) == 16,
              "CmxKvbCompletionC size must match cmx_kvb_completion");
static_assert(offsetof(CmxKvbCompletionC, result) == 8);
static_assert(offsetof(CmxKvbCompletionC, reserved) == 12);

struct CmxClientApi {
    uint32_t abi_version = 0;
    std::function<int32_t(const char*, const char*, const CmxWorkerContextC*,
                          uint64_t*)>
        client_open;
    std::function<int32_t(uint64_t, const CmxMemRegionC*, uint64_t*)>
        mem_register_dram_v1;
    std::function<int32_t(uint64_t, uint64_t)> mem_unregister;
    std::function<int32_t(uint64_t, const CmxKvbIdC*, uint32_t, uint32_t,
                          CmxKvbQueryResultC*)>
        kvb_query;
    // Optional immutable-KV extension. A null receipt requests presence only.
    std::function<int32_t(uint64_t, const CmxKvbIdC*, const uint32_t*, uint32_t,
                          uint32_t, CmxKvbQueryResultC*, uint64_t*)>
        kvb_query_known_layout;
    std::function<int32_t(uint64_t, const CmxKvbIoDescC*, uint32_t, uint32_t,
                          uint64_t*)>
        kvb_load_v1;
    std::function<int32_t(uint64_t, const CmxKvbIoDescC*, uint32_t, uint32_t,
                          uint64_t*)>
        kvb_save_v1;
    std::function<int32_t(uint64_t, CmxKvbCompletionC*, uint32_t, uint32_t*)>
        client_poll;
    std::function<int32_t(uint64_t, uint64_t)> kvb_cancel;
    std::function<int32_t(uint64_t, uint32_t*)> client_status;
    std::function<int32_t(uint64_t, uint32_t)> client_close;
};

struct CmxMemoryOps {
    std::function<tl::expected<void*, ErrorCode>(size_t)> alloc_dram;
    std::function<void(void*)> free_dram;
};

tl::expected<CmxClientApi, ErrorCode> LoadCmxClientApi(
    const std::string& library_path);

tl::expected<CmxMemoryOps, ErrorCode> CreateDefaultCmxMemoryOps();

}  // namespace mooncake
