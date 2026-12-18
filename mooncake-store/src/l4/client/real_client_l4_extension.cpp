#include "l4/client/real_client_l4_extension.h"

#include "l4/dfs_h2d_stream_pool.h"
#include "real_client.h"

namespace mooncake {
namespace l4 {

RealClientL4Extension::RealClientL4Extension(RealClient* client) : client_(client) {}

RealClientL4Extension::~RealClientL4Extension() = default;

void RealClientL4Extension::OnRealClientStop() {
    // Background write threads and asynchronous DFS queues are stopped by the
    // client lifecycle.
}

}  // namespace l4
}  // namespace mooncake
