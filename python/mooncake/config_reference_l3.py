"""CPU replicas: Master, RDMA storage nodes and the embedded store client."""

from .config_reference import (
    BOTH_CLIENTS_OPTIONAL,
    CLIENT_OPTIONAL,
    CLIENT_REQUIRED,
    EMBEDDED_OPTIONAL,
    EMBEDDED_REQUIRED,
    MASTER_OPTIONAL,
    MASTER_REQUIRED,
    Config,
)

L3_CONFIGS = (
    Config(
        "--rpc_address", "string", "0.0.0.0", MASTER_REQUIRED,
        "Set to the Master RPC bind address. Advertise a reachable host to "
        "both clients. An explicit --rpc_interface overrides this address.",
    ),
    Config(
        "--rpc_port", "int32", "0", MASTER_REQUIRED,
        "Set to 50156 for the reference RPC endpoint. Zero uses --port. "
        "Match --master_server_address and MOONCAKE_MASTER to this endpoint.",
    ),
    Config(
        "--metrics_port", "int32", "9003", MASTER_REQUIRED,
        "Set to 9014 for the reference deployment. The embedded client uses "
        "this port to query registered memory segments during startup checks.",
    ),
    Config(
        "--enable_http_metadata_server", "bool", "false", MASTER_REQUIRED,
        "Set to true to host Transfer Engine metadata on Master instead of "
        "running a separate metadata service.",
    ),
    Config(
        "--http_metadata_server_host", "string", "0.0.0.0", MASTER_REQUIRED,
        "Set to the local bind address for the embedded HTTP metadata server. "
        "Use a reachable host in client metadata URLs.",
    ),
    Config(
        "--http_metadata_server_port", "int32", "8080", MASTER_REQUIRED,
        "Set to 8095 for the reference HTTP metadata service. Both clients "
        "must use this port in their /metadata URLs, not the RPC port.",
    ),
    Config(
        "--enable_metadata_cleanup_on_timeout", "bool", "false", MASTER_OPTIONAL,
        "Recommended: true. Remove stale memory and RPC metadata from the "
        "HTTP metadata service after a client heartbeat timeout.",
    ),
    Config(
        "--client_active_ttl_sec", "int64", "10", MASTER_OPTIONAL,
        "Recommended: 60. Seconds a client stays active after its last "
        "liveness update. --client_ttl is the deprecated alias.",
    ),
    Config(
        "--host", "string", "0.0.0.0", CLIENT_REQUIRED,
        "Set to the storage node address reachable by other clients. "
        "Used for the standalone client RPC listener.",
    ),
    Config(
        "--port", "int32", "50052", CLIENT_REQUIRED,
        "Set to 50052 or another available port for the standalone client "
        "RPC service. This is not the Master RPC port.",
    ),
    Config(
        "--master_server_address", "string", "127.0.0.1:50051", CLIENT_REQUIRED,
        "Set to the Master RPC endpoint as host:port. Use the same endpoint "
        "as MOONCAKE_MASTER on the embedded client.",
    ),
    Config(
        "--metadata_server", "string", "http://127.0.0.1:8080/metadata", CLIENT_REQUIRED,
        "Set to the shared Transfer Engine metadata URL, including /metadata. "
        "Use the same service as MOONCAKE_TE_META_DATA_SERVER.",
    ),
    Config(
        "--protocol", "string", "tcp", CLIENT_REQUIRED,
        "Set to rdma for RDMA transfers to and from the CPU replica pool. "
        "Match the embedded client's MOONCAKE_PROTOCOL.",
    ),
    Config(
        "--device_names", "string", "(empty)", CLIENT_REQUIRED,
        "Set to a comma-separated list of local RDMA devices for the store. "
        "Check MC_MS_AUTO_DISC when selecting devices explicitly.",
    ),
    Config(
        "--global_segment_size", "string", "4 GB", CLIENT_REQUIRED,
        "Set to the host memory this storage process contributes to the "
        "shared pool. Size per node, for example 256gb, leaving room for "
        "the OS and other processes.",
    ),
    Config(
        "MC_MS_AUTO_DISC", "bool", "auto", CLIENT_OPTIONAL,
        "Recommended: 1 for automatic device discovery. Set 0 to disable it. "
        "When unset, discovery defaults on for RDMA or EFA without device names.",
    ),
    Config(
        "MOONCAKE_MASTER", "string", "unset", EMBEDDED_REQUIRED,
        "Set to the Master RPC endpoint as host:port. Use the same Master "
        "as the storage nodes, not a standalone client endpoint.",
    ),
    Config(
        "MOONCAKE_TE_META_DATA_SERVER", "string", "P2PHANDSHAKE", EMBEDDED_REQUIRED,
        "Set to the storage nodes' metadata URL, such as "
        "http://<master-host>:8095/metadata for the embedded HTTP service.",
    ),
    Config(
        "MOONCAKE_STANDALONE_STORAGE", "bool", "false", EMBEDDED_REQUIRED,
        "Set to false to create a RealClient inside SGLang. True uses a "
        "DummyClient and requires a compatible standalone IPC service.",
    ),
    Config(
        "MOONCAKE_LOCAL_HOSTNAME", "string", "localhost", EMBEDDED_REQUIRED,
        "Set to the local inference node address reachable by the store. "
        "LOCAL_HOSTNAME is a fallback when this variable is unset.",
    ),
    Config(
        "MOONCAKE_PROTOCOL", "string", "rdma", EMBEDDED_REQUIRED,
        "Set to rdma to access CPU replicas over RDMA. Match --protocol "
        "on the standalone client.",
    ),
    Config(
        "MOONCAKE_DEVICE", "string", "(empty)", EMBEDDED_REQUIRED,
        "Set to the comma-separated RDMA devices visible to the embedded "
        "client. Device names are local to the inference node.",
    ),
    Config(
        "MOONCAKE_GLOBAL_SEGMENT_SIZE", "string", "4gb", EMBEDDED_REQUIRED,
        "Set to 0gb to use the external CPU replica pool without contributing "
        "a global segment. The embedded client still needs local buffers.",
    ),
    Config(
        "MOONCAKE_TENANT_ID", "string", "default", EMBEDDED_REQUIRED,
        "Set to the tenant identifier shared by clients accessing the same "
        "KV cache namespace.",
    ),
    Config(
        "MOONCAKE_CHECK_SERVER", "bool", "false", EMBEDDED_OPTIONAL,
        "Recommended: true. Check for registered storage segments through "
        "the Master metrics endpoint before initializing the store.",
    ),
    Config(
        "MOONCAKE_MASTER_METRICS_PORT", "int", "9003", EMBEDDED_REQUIRED,
        "Set to the Master's --metrics_port (9014 in the example). Used by "
        "MOONCAKE_CHECK_SERVER to query /get_all_segments.",
    ),
    Config(
        "SGLANG_HICACHE_MOONCAKE_CONFIG_PATH", "string", "unset", EMBEDDED_OPTIONAL,
        "Leave unset for environment-based setup. A Mooncake config file "
        "takes precedence over environment settings; explicit backend "
        "configuration takes precedence over the file.",
    ),
    Config(
        "SGLANG_HICACHE_DIRECT_STORAGE_PAGE_SIZE", "int", "page size", EMBEDDED_OPTIONAL,
        "Direct linker storage page size. Use 64 for a 64-token page without "
        "grouping. Explicit direct_storage_page_size overrides this variable.",
    ),
    Config(
        "--enable-unified-cache-external-linker", "bool", "false", EMBEDDED_REQUIRED,
        "Set to true by passing this flag. Connect SGLang's unified cache "
        "directly to the external KV store without an intermediate host cache.",
    ),
    Config(
        "MC_STORE_CLIENT_METRIC", "bool", "1", BOTH_CLIENTS_OPTIONAL,
        "Collect and report Store client metrics. Set 0 to disable collection.",
    ),
    Config(
        "SGLANG_MOONCAKE_LOCAL_BUFFER_SIZE", "int", "16 MiB", EMBEDDED_OPTIONAL,
        "Recommended: 1073741824 (1 GiB). General buffer for the embedded client, "
        "separate from the DFS pool. Specify integer bytes before launch.",
    ),
    Config(
        "--unified-cache-external-linker-backend", "string", "mooncake", EMBEDDED_OPTIONAL,
        "Choose mooncake, mori or cakebox with --enable-unified-cache-external-linker. "
        "Omit this option to use Mooncake.",
    ),
)
