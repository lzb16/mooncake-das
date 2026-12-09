#pragma once

#include <functional>
#include <memory>

#include <ylt/util/tl/expected.hpp>

#include "storage/distributed/cmx/cmx_client_c_api.h"
#include "storage/distributed/cmx/cmx_config.h"
#include "types.h"

namespace mooncake {

class CmxDriver;

using CmxDriverFactory =
    std::function<tl::expected<std::unique_ptr<CmxDriver>, ErrorCode>(
        const CmxConfig&)>;

tl::expected<std::unique_ptr<CmxDriver>, ErrorCode> CreateCmxSdkDriver(
    const CmxConfig& config);

// Creates a CmxClientSdkDriver with injected C ABI callbacks and memory ops for
// unit/integration tests.
tl::expected<std::unique_ptr<CmxDriver>, ErrorCode>
CreateCmxClientDriverWithApiForTesting(const CmxConfig& config,
                                       CmxClientApi api,
                                       CmxMemoryOps mem_ops);

// Installs a process-wide driver factory for tests (pass nullptr to restore).
void SetCmxDriverFactoryForTesting(CmxDriverFactory factory);

}  // namespace mooncake
