"""Manually maintained L4 reference. Requirements describe the L4
bucket deployment, not generic startup validation. Keep defaults separate from
recommendations. DFE and Fastokens entries follow the deployment appendix.
"""

from dataclasses import dataclass
from typing import Dict


@dataclass(frozen=True)
class Config:
    name: str
    type: str
    default: str
    roles: Dict[str, str]
    description: str

    @property
    def kind(self):
        return "args" if self.name.startswith("--") else "env"


MASTER_OPTIONAL = {"master": "optional"}
CLIENT_REQUIRED = {"client": "required"}
PREFILL_OPTIONAL = {"prefill": "optional"}

CLIENT_PREFILL_OPTIONAL = {
    "client": "optional",
    "prefill": "optional",
}
ALL_REQUIRED = {
    "master": "required",
    "client": "required",
    "prefill": "required",
}
ALL_OPTIONAL = {
    "master": "optional",
    "client": "optional",
    "prefill": "optional",
}

CONFIGS = (
    # Master and shared layout. Client::ApplyMasterDfsConfig owns precedence.
    Config(
        "MOONCAKE_ENABLE_DFS", "bool", "false", {"master": "required"},
        "Set to true. Enable DFS allocation on Master. MOONCAKE_DFS_ENABLED is a "
        "legacy fallback.",
    ),
    Config(
        "MOONCAKE_DFS_ALLOCATOR_TYPE", "string", "shard", ALL_REQUIRED,
        "Set to bucket. Select the DFS allocation strategy (shard or bucket). The "
        "Master layout overrides client settings.",
    ),
    Config(
        "MOONCAKE_DFS_ROOT_DIR", "string", "/mnt/3fs/mooncake", ALL_REQUIRED,
        "Set to the absolute DFS root on the shared mount. Clients use the Master "
        "root unless a local mount mapping is configured. SGLang also uses this "
        "path for mount checks.",
    ),
    Config(
        "MOONCAKE_DFS_FS_ADAPTER", "string", "hf3fs", ALL_REQUIRED,
        "Set to posix. Select the filesystem adapter (hf3fs or posix). Master "
        "determines the effective client adapter.",
    ),
    Config(
        "MOONCAKE_OFFLOAD_DFS_HEARTBEAT_INTERVAL_SECONDS", "uint32", "30",
        {"master": "required"},
        "Set to 30. Interval in seconds (minimum 1) for clients to check active "
        "buckets with Master and close stale handles so deleted files can release "
        "disk space. Shorter intervals increase Master traffic.",
    ),
    Config(
        "MOONCAKE_DFS_ALLOWED_FS_TYPES", "string",
        "parastor,storage,kingstorage,hdcfs,storage_uni", MASTER_OPTIONAL,
        "Comma-separated filesystem types accepted by Master mount checks. "
        "Include the actual mounted type. Vendor source checks still apply.",
    ),
    Config(
        "MOONCAKE_DFS_ALIGNMENT", "uint64", "4096", ALL_OPTIONAL,
        "Object alignment in bytes for bucket layout and direct I/O checks. "
        "Master supplies the effective alignment to clients.",
    ),
    Config(
        "MOONCAKE_DFS_BUCKET_CAPACITY", "uint64", "256 MiB", ALL_OPTIONAL,
        "Recommended: 4294967296 (4 GiB). Maximum bytes per bucket file. Clients "
        "use the Master layout to check object offsets and lengths. Bucket mode "
        "only.",
    ),
    Config(
        "MOONCAKE_DFS_READY_BUCKET_COUNT", "int", "4", MASTER_OPTIONAL,
        "Target number of preallocated buckets ready for rollover. Limited "
        "by available buckets. Set 0 to disable background precreation.",
    ),
    Config(
        "MOONCAKE_DFS_BUCKET_CREATE_CONCURRENCY", "int", "2", MASTER_OPTIONAL,
        "Maximum parallel bucket preallocations. Only used when background "
        "precreation is enabled by MOONCAKE_DFS_READY_BUCKET_COUNT.",
    ),
    Config(
        "MOONCAKE_DFS_BUCKET_ALLOCATION_TIMEOUT_MS", "int", "25000", MASTER_OPTIONAL,
        "Positive wait budget in ms shared by one batch allocation, not an "
        "I/O timeout. Cannot interrupt synchronous bucket creation.",
    ),
    Config(
        "MOONCAKE_DFS_BATCH_TIMEOUT_FIXED_MS", "uint64", "70000", MASTER_OPTIONAL,
        "Extra milliseconds added after scaling each nonzero DFS read or write "
        "timeout by batch size. Set 0 to remove only this extra time. Master "
        "distributes updates through DFS heartbeats.",
    ),
    Config(
        "MOONCAKE_DFS_MAX_BUCKET_COUNT", "int64", "256", MASTER_OPTIONAL,
        "Size the bucket count for the target capacity. For example, 20480 buckets "
        "of 4 GiB provide 80 TiB before eviction. This positive count is the "
        "denominator for eviction watermarks.",
    ),
    Config(
        "MOONCAKE_DFS_EVICTION_ENABLED", "bool", "true", MASTER_OPTIONAL,
        "Enable automatic DFS eviction. Disable to stop watermark-driven "
        "reclamation; capacity can then run out.",
    ),
    Config(
        "MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "double", "0.9", MASTER_OPTIONAL,
        "Recommended: 0.8. Start eviction above this utilization fraction (80% at "
        "0.8). Must be in [0, 1] and above MOONCAKE_DFS_EVICTION_LOW_WATERMARK.",
    ),
    Config(
        "MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "double", "0.7", MASTER_OPTIONAL,
        "Recommended: 0.6. Target utilization after eviction (60% at 0.6). Must be "
        "in [0, 1] and below the high watermark.",
    ),
    Config(
        "MOONCAKE_DFS_EVICTION_CHECK_INTERVAL", "int", "5", MASTER_OPTIONAL,
        "Recommended: 2. Seconds between eviction checks. Must be positive when "
        "eviction is enabled.",
    ),
    Config(
        "MOONCAKE_DFS_SINGLE_TENANT", "bool", "true", MASTER_OPTIONAL,
        "Keep true. Master rejects DFS initialization in multi-tenant mode.",
    ),
    Config(
        "MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "int", "30", MASTER_OPTIONAL,
        "Delay reuse of freed shard space by this many seconds. Non-negative; "
        "has no effect in bucket mode.",
    ),
    Config(
        "MOONCAKE_DFS_HEALTH_PROBE_CLEANUP_INTERVAL_SECONDS", "int", "7200", MASTER_OPTIONAL,
        "Seconds between scans for stale DFS write-probe files. The first "
        "scan is deferred by one interval.",
    ),
    Config(
        "MOONCAKE_DFS_HEALTH_PROBE_TTL_SECONDS", "int", "3600", MASTER_OPTIONAL,
        "Age in seconds after which a leftover health probe file is eligible "
        "for cleanup. Does not set the lifetime of cached objects.",
    ),
    Config(
        "MOONCAKE_DFS_EVICTION_CONCURRENCY", "int", "8", MASTER_OPTIONAL,
        "Workers validating keys and erasing metadata during bucket eviction. "
        "Set 1 to run on the calling thread.",
    ),
    Config(
        "MOONCAKE_DFS_BUCKET_DELETE_CONCURRENCY", "int", "8", MASTER_OPTIONAL,
        "Background workers deleting physical bucket files. Set 0 for "
        "synchronous deletion. Separate from key eviction concurrency.",
    ),
    Config(
        "MOONCAKE_DFS_BUCKET_RECOVERY_ENABLED", "bool", "false", MASTER_OPTIONAL,
        "Recover replicas from old buckets on restart. When disabled, old "
        "files are retained but their replicas are not recovered.",
    ),
    Config(
        "--enable_offload", "bool", "false", {"master": "required", "client": "required"},
        "Set to true. Enable offload on Master and standalone mooncake_client. "
        "Master also needs MOONCAKE_ENABLE_DFS for DFS allocation.",
    ),
    # Standalone and embedded clients.
    Config(
        "MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
        "int64",
        "1280 MiB",
        CLIENT_PREFILL_OPTIONAL,
        "Recommended: 1048576 (1 MiB) if local operations fit in that space. This "
        "positive byte count controls the FileStorage buffer, separate from the "
        "unified DFS buffer.",
    ),
    Config(
        "MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR", "string", "bucket_storage_backend",
        {"client": "required", "prefill": "required"},
        "Set to distributed_storage_backend. Select DFS rather than the default "
        "local disk backend, which is distinct from DFS bucket allocation.",
    ),
    Config(
        "MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", "string", "/data/file_storage",
        CLIENT_REQUIRED,
        "Set to the same absolute path as MOONCAKE_DFS_ROOT_DIR on a shared mount. "
        "FileStorage checks the path at initialization.",
    ),
    Config(
        "MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", "string", "unset", {"prefill": "required"},
        "Set to the absolute DFS root visible to Prefill. Use MOONCAKE_DFS_ROOT_DIR "
        "for the embedded client on a shared mount.",
    ),
    Config(
        "MOONCAKE_DFS_FORCE_ONE_REPLICA", "bool", "false",
        {"prefill": "required"},
        "Set to true. Force one DFS replica per write. If DFS writes are "
        "disallowed, the replica count remains zero.",
    ),
    Config(
        "MOONCAKE_ENABLE_SSD_OFFLOAD", "bool", "false", {"prefill": "required"},
        "Set to 1. SGLang passes enable_ssd_offload=True when setting up the "
        "embedded client from the environment. File or extra configuration can "
        "bypass this setting.",
    ),
    Config(
        "MOONCAKE_DFS_BATCH_GET_TIMEOUT_MS", "uint64", "10000", PREFILL_OPTIONAL,
        "Base DFS read timeout in ms. Multiply by 2 for up to 1 GiB, 8 for "
        "over 1 through 4 GiB, or 16 above 4 GiB, then add "
        "MOONCAKE_DFS_BATCH_TIMEOUT_FIXED_MS. "
        "Zero disables the deadline, including the fixed part.",
    ),
    Config(
        "MOONCAKE_DFS_BATCH_PUT_TIMEOUT_MS", "uint64", "10000", PREFILL_OPTIONAL,
        "Base DFS write timeout in ms. Multiply by 4 for up to 1 GiB, 16 for "
        "over 1 through 4 GiB, or 32 above 4 GiB, then add "
        "MOONCAKE_DFS_BATCH_TIMEOUT_FIXED_MS. "
        "Zero disables the deadline, including the fixed part.",
    ),
    Config(
        "MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BATCHES", "uint64", "8", PREFILL_OPTIONAL,
        "Limit concurrent DFS read batches. Both the batch count and "
        "in-flight byte limits must be positive.",
    ),
    Config(
        "MOONCAKE_DFS_BATCH_GET_MAX_INFLIGHT_BYTES", "uint64", "8 GiB", PREFILL_OPTIONAL,
        "Limit total bytes in concurrent DFS batch reads. Account for the "
        "size of individual batches when tuning this limit.",
    ),
    Config(
        "MC_STORE_DFS_H2D_STREAMS", "size_t", "4", PREFILL_OPTIONAL,
        "Streams for restoring DFS data from host buffers to device memory. "
        "Supported counts: 1, 2 or 4.",
    ),
    Config(
        "MC_STORE_DFS_WRITE_THREADS", "int", "8", PREFILL_OPTIONAL,
        "Background DFS write workers per embedded client. Use a positive "
        "count. This does not control the prefetch worker pool.",
    ),
    Config(
        "MC_STORE_DFS_WRITE_ARENA_WAIT_MS", "int64", "10000", PREFILL_OPTIONAL,
        "Wait budget in milliseconds for local DFS write buffer space, not "
        "the batch write deadline. Negative values are clamped to zero.",
    ),
    Config(
        "MOONCAKE_DFS_DIRECT_READ_ENABLED", "bool", "true", PREFILL_OPTIONAL,
        "Use direct handles for batch reads to bypass the page cache where "
        "supported. Disable to use regular cached handles.",
    ),
    Config(
        "MOONCAKE_DFS_DIRECT_WRITE_ENABLED", "bool", "true", PREFILL_OPTIONAL,
        "Use aligned O_DIRECT writes for POSIX buckets. If the filesystem "
        "rejects direct I/O, disable and restart the client.",
    ),
    Config(
        "MC_STORE_CLIENT_METRIC", "bool", "1", CLIENT_PREFILL_OPTIONAL,
        "Collect and report Store client metrics. Set 0 to disable collection.",
    ),
    Config(
        "MC_STORE_DFS_READ_TRACE", "bool", "0", PREFILL_OPTIONAL,
        "Set 1 to log DFS read timing for diagnostics. Leave disabled on "
        "Prefill during normal operation.",
    ),
    Config(
        "MOONCAKE_DFS_BATCH_READ_THREADS", "int", "128", PREFILL_OPTIONAL,
        "Recommended: 32. DFE POSIX batch read threads. Tune for CPU and filesystem "
        "I/O capacity, independently of scheduler prefetch workers.",
    ),
    Config(
        "MOONCAKE_DFS_BATCH_READ_MERGE_ENABLED", "bool", "false", PREFILL_OPTIONAL,
        "Recommended: 1. Allow DFE to merge batch reads within a bucket to reduce "
        "I/O requests.",
    ),
    Config(
        "MC_STORE_MEMCPY", "bool", "0", {"prefill": "required"},
        "Set to 1. Allow same-process copies through a local staging buffer instead "
        "of remote transfers during DFS restore.",
    ),
    # Shared pinned backing replaces the separate restore/prefetch/write arenas.
    Config(
        "MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "int64", "12 GiB", CLIENT_REQUIRED,
        "Set to 0. Avoid allocating an unused pinned buffer on the standalone L3 "
        "storage node when Prefill handles DFS I/O.",
    ),
    Config(
        "MC_STORE_DFS_UNIFIED_BUFFER_SIZE_BYTES", "int64", "12 GiB", PREFILL_OPTIONAL,
        "Pinned buffer shared by DFS reads, prefetch and writes. Specify bytes. "
        "Budget host memory across all client processes on the node.",
    ),
    Config(
        "MC_STORE_DFS_READ_CHUNK_SIZE_BYTES", "int64", "1 GiB", PREFILL_OPTIONAL,
        "DFS read request chunk size in bytes, not a separate restore pool. "
        "Non-positive values fall back to 1 GiB.",
    ),
    Config(
        "MC_STORE_DFS_WRITE_CHUNK_SIZE_BYTES", "int64", "1 GiB", PREFILL_OPTIONAL,
        "DFS write request chunk size in bytes, not total write capacity. "
        "Non-positive values fall back to 1 GiB.",
    ),
    Config(
        "MC_STORE_DFS_PREFETCH_CAPACITY_RATIO", "double", "0.5", PREFILL_OPTIONAL,
        "Fraction of unified buffer capacity available for prefetch (0 to 1). "
        "This is not a byte count. Prefill must also enable queue prefetch.",
    ),
    Config(
        "MC_STORE_DFS_READ_PROTECTION_CHUNKS", "int64", "4", PREFILL_OPTIONAL,
        "Protect this many read chunks in the shared buffer. Non-positive "
        "values restore the default rather than disabling protection.",
    ),
    Config(
        "MC_STORE_DFS_WRITE_PROTECTION_CHUNKS", "int64", "1", PREFILL_OPTIONAL,
        "Protect write capacity in chunks. This is not the number of write "
        "arenas. Non-positive values restore the default.",
    ),
    Config(
        "MC_STORE_DFS_READ_ARENA_WAIT_MS", "int64", "10000", PREFILL_OPTIONAL,
        "Wait budget in milliseconds for local read buffer space, not a DFS "
        "I/O timeout. Negative values are clamped to zero.",
    ),
    # Prefill integration.
    Config(
        "SGLANG_MOONCAKE_LOCAL_BUFFER_SIZE", "int", "16 MiB", PREFILL_OPTIONAL,
        "Recommended: 1073741824 (1 GiB). General buffer for the embedded client, "
        "separate from the DFS pool. Specify integer bytes before launch.",
    ),
    Config(
        "FASTOKENS_BPE_THREADS", "int", "-", PREFILL_OPTIONAL,
        "BPE threads for frontend tokenization. Install fastokens and select "
        "--tokenizer-backend fastokens to use this setting.",
    ),
    Config(
        "SGLANG_MOONCAKE_FINAL_POLL_TIMEOUT_MS", "float", "0", PREFILL_OPTIONAL,
        "Recommended: 400. Maximum extra milliseconds to poll transfer completion "
        "after the final KV send on PD Prefill. Zero disables extra polling.",
    ),
    Config(
        "MOONCAKE_READ_PLAN_ADAPTIVE_SOURCE", "bool", "1", PREFILL_OPTIONAL,
        "Adapt reads to session sources. Unset or 1 keeps all-memory reads "
        "layer-wise. Set 0 before importing the binding to disable this default; "
        "an explicit adaptive_source argument takes precedence.",
    ),
    Config(
        "SGLANG_MOONCAKE_SESSION_REFRESH_AGE_S", "float", "0", PREFILL_OPTIONAL,
        "Recommended: 5. Skip refreshes for sessions younger than this threshold in "
        "seconds. Use a finite non-negative value below the lease duration. Zero "
        "disables skipping. Ignored with Mooncake group semantics.",
    ),
    Config(
        "MOONCAKE_MASTER_METRICS_PORT", "int", "9003", PREFILL_OPTIONAL,
        "Match --metrics_port on Master. SGLang uses this port to query memory "
        "segments. Use 9014 only if Master also uses 9014.",
    ),
    Config(
        "MC_DISABLE_HIP", "bool", "0", CLIENT_PREFILL_OPTIONAL,
        "Disable HIP transport in multi-transport builds. Set 1 when local "
        "pods cannot see each other's devices and HIP access fails.",
    ),
    Config(
        "--unified-cache-external-linker-backend", "string", "mooncake", PREFILL_OPTIONAL,
        "Choose mooncake, mori or cakebox with --enable-unified-cache-external-linker. "
        "Omit this option to use Mooncake.",
    ),
    Config(
        "--disable-overlap-schedule", "bool", "false", PREFILL_OPTIONAL,
        "Disable overlap between CPU scheduling and GPU model execution. "
        "Some execution modes disable overlap automatically.",
    ),
    Config(
        "--mooncake-enable-page-wise-load", "bool", "false", PREFILL_OPTIONAL,
        "Enable page-wise loads in the direct linker. With adaptive reads, "
        "all-memory sessions remain layer-wise; non-memory or unknown sources "
        "can use page-wise loads. Disabled means layer-wise only.",
    ),
    Config(
        "--mooncake-enable-waiting-queue-dfs-prefetch", "bool", "false", PREFILL_OPTIONAL,
        "Prefetch DFS objects while requests wait in the FCFS queue. Requires "
        "client prefetch support and buffer space. Failures fall back to normal "
        "loading. Disabling this also disables the client's DFS prefetch arena.",
    ),
    Config(
        "--mooncake-waiting-queue-dfs-prefetch-workers", "int", "2", PREFILL_OPTIONAL,
        "Recommended: 4. Background DFS prefetch workers per scheduler rank. Only "
        "used with waiting-queue prefetch and capped by the request limit.",
    ),
    Config(
        "--mooncake-waiting-queue-dfs-prefetch-max-requests", "int", "8", PREFILL_OPTIONAL,
        "Recommended: 12. Per-rank limit across preparing, queued, reading and "
        "ready requests. Only used with waiting-queue prefetch. Can match "
        "--max-running-requests but need not do so.",
    ),
)
