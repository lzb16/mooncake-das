# CMX Object Storage L4 backend

Select this backend with `MOONCAKE_DFS_FS_ADAPTER=cmx`. Following the same L4
object-replica contract as `kvcs-lowlevel`, Mooncake Master remains the sole
authority for key existence, object size, replica status, and conditional miss
reconciliation, while clients read and write CMX through `CmxObjectStorageAdapter`
and `DistributedStorageBackend` (`DistributedStorageMode::kObjectStorage`).

## Architecture

- `CmxConfig` (`cmx_config.h/.cpp`): loads environment variables (`MOONCAKE_CMX_*`)
  and optional YAML settings (`MOONCAKE_CMX_CONFIG`), including SDK transport
  payload limits (`kCmxDefaultMaxValueSize = 64 MiB - 4 KiB`), Client ABI v1
  CPU + DRAM settings (`sdk_library_path`, `deployment_config_path`, `bucket_name`,
  `instance_key`, `worker_id`, `io_depth`, `staging_buffer_bytes`,
  `operation_timeout_ms`, `close_timeout_ms`, `poll_interval_us`). RDMA devices
  and routing belong to the SDK deployment JSON; Mooncake does not duplicate
  those settings. Unknown Mooncake CMX YAML settings are rejected; removed
  HBM ordinal and host-prefetch options must be removed from old profiles.
- `CmxClientCApi` (`cmx_client_c_api.h`): LP64 C ABI v1 structs and dynamic
  loader contracts matching `<cmx/client.h>`, including `cmx_mem_register_dram_v1`
  and the 5-argument `cmx_kvb_save` / `cmx_kvb_load` signatures.
- `CmxDriver` (`cmx_driver.h`): pure virtual SDK boundary isolating vendor headers
  from Mooncake's public storage path and enabling in-memory `FakeCmxDriver` unit
  testing without CMX-SDK installed.
- `CmxClientSdkDriver` (`cmx_sdk_driver.cpp`): process-resident dynamic loader for
  `libcmx_sdk.so` (never calls `dlclose()`) using `visible_device_ordinal = -1`
  for the x86 CPU + DRAM baseline path. Enforces dual dedicated OS owner threads
  (one Data Owner Thread for `open`/`register`/`load`/`save`/`poll`/`cancel`/
  `unregister`/`close` and one Metadata Owner Thread for `cmx_kvb_query` /
  `cmx_kvb_query_known_layout`), chunks I/O through a pre-registered 4 KiB-aligned
  host DRAM staging buffer, bounds `io_depth` by the deployment JSON's
  `common.queue_depth`, `common.operation_capacity`, and `common.max_restore_tasks`,
  retries `CMX_E_BUSY` after polling terminal completions under a shared operation
  deadline, cancels & drains timed-out operations before reusing staging memory,
  and retains handles/buffers on `CMX_E_CLIENT_QUARANTINED` or exhausted
  `unregister`/`close`. Note: `libcmx_sdk.so` Client C ABI currently does not
  export delete or capacity endpoints.
- `CmxObjectStorageAdapter` (`cmx_object_storage_adapter.h/.cpp`): logical key
  encoding (`prefix + "mc1:" + hex(logical_key)`), batch request validation, and
  error isolation.
- Master validates CMX configuration and enables object DFS metadata without
  loading the SDK or creating a capacity provider. The shared capacity-provider
  interface and watermark eviction remain available to KVCS.

## Runtime & Deployment Profile (Client ABI v1 + CPU/DRAM)

- **SDK installation tree & runtime dependencies**:
  - Link/load `libcmx_sdk.so` (`cmx_client_abi_version() == 1`), alongside
    `libcmx_cpu.so` and `libcmx_route_control.so` from the x86 `host-dram` SDK
    install tree (`lib64/`).
  - Include Burst-GIN (`libbfi_domain.so.0`) and Burst-Store native metadata
    dependencies (CaRT, GURT, Mercury, Argobots, Protobuf-C, verbs/RDMA CM,
    json-c, OpenSSL) in `LD_LIBRARY_PATH`, and point `NA_PLUGIN_PATH` to the
    directory containing `libna_plugin_bfi.so`.
  - Set `CMX_IO_KERNEL=cpu`, `CMX_V4_OBJECT_FORMAT` (`manifest-v1` or
    `immutable-kv-v1`), `CMX_META_NAMESPACE_UUID`, `CMX_CPU_QP_WORKERS`, and
    host rail settings (`CMX_RPC_RAILS`, `BFI_DEVICE_MAP`, `BFI_BASE_PORTS`,
    GID index) to match the target node.
- **Deployment JSON (`deployment_config_path`)**:
  - Uses `schema_version: 1` (unknown fields such as legacy `route_insecure_lab`
    are rejected by the SDK). Mooncake reads the admission limits before open;
    the SDK remains the authority for the full deployment schema.
  - Plaintext Manager lab experiments on x86 CPU + DRAM use
    `common.route_insecure: true` (omitting `route_tls`). Production or DCU HBM
    deployments must configure `common.route_tls` (`ca`, `certificate`,
    `private_key`) and must not reuse plaintext DRAM config.
  - `instance_key` and `worker_id` support `{local_rank}`, `{rank}`, and `{pid}`
    placeholders and must match an entry in `instances`.
- **Example `MOONCAKE_CMX_CONFIG` YAML**:
  ```yaml
  sdk_library_path: /opt/cmx-sdk/lib64/libcmx_sdk.so
  deployment_config_path: /etc/cmx/sdk-deployment.json
  bucket_name: kv
  instance_key: app-0
  worker_id: worker-0
  io_depth: 16
  enable_direct_dram_io: false
  enable_shared_window: false
  max_active_batchgets: 4
  enable_fg_priority: false
  max_consecutive_fg_chunks: 4
  chunks_per_dispatch: 1
  submit_batch_size: 1
  max_inflight_batches: 0
  staging_buffer_bytes: 67108864
  operation_timeout_ms: 30000
  close_timeout_ms: 5000
  poll_interval_us: 50
  ```

## Semantics & Lifecycle Invariants

- Encoded provider keys default to a 1024-byte limit, including prefix and hex
  expansion. CMX's SDK maps that string to its fixed-size KVB identity.
- ListKeys is unsupported; Mooncake owns the logical-key catalog in Master.
  Writes go directly to the SDK without a speculative delete-before-write fallback.
- Remove/BatchRemove reject unsupported deletion before changing Master metadata.
  CMX capacity refresh and watermark eviction are disabled, and Master skips
  CMX objects during bulk administrative removal.
- For `CMX_V4_OBJECT_FORMAT=immutable-kv-v1`, missing-read reconciliation uses
  `cmx_kvb_query_known_layout` with the authoritative request length and a null
  receipt (presence only). Initialization rejects an SDK missing this symbol.
  Key-only adapter `Exists` is unsupported in that mode; Mooncake's normal
  existence queries use Master metadata.
- Health probes verify a real save/load round trip and compare bytes, in addition
  to checking `CMX_CLIENT_READY`, reusing one reserved provider object per key
  prefix.
- Each staging slot starts on a 4 KiB boundary, with padding counted toward
  buffer capacity. `CMX_E_BUSY` retains the pending request and polls terminal
  completions before retrying under the single shared operation deadline (which
  also covers synchronous LOAD metadata preparation). No staging slice is reused
  until its terminal completion is consumed.
- Shutdown retries `cmx_mem_unregister` and `cmx_client_close` on `CMX_E_BUSY`
  while polling completions within `close_timeout_ms`, frees DRAM only after both
  succeed, and retains handles/allocations on failure or quarantine.

## Read scheduling and grouped LOAD

The six optional YAML settings above also accept `MOONCAKE_CMX_` plus
an uppercase setting name in the environment. YAML takes precedence.
Of the numeric settings, only `max_inflight_batches` can be zero. Defaults retain FIFO, one chunk per dispatch
and one descriptor per SDK call. SAVE always submits one object at a time.

- `enable_fg_priority` lets L4 foreground reads pass prefetch reads, never
  crossing writes or control tasks. `max_consecutive_fg_chunks` bounds the
  foreground streak when prefetch is waiting in the same run of reads.
- `chunks_per_dispatch` limits consecutive **prefetch** chunks. Priority
  scheduling checks for waiting foreground work after each drained chunk.
- `max_inflight_batches: 0` keeps the original `io_depth` object cap.
  A positive value enables fixed GET windows: each chunk holds up to
  `min(max_inflight_batches, effective_depth) * submit_batch_size` objects
  subject to descriptor limits and, for staged I/O only, aligned staging space. For example,
  depth 64, width 64 and window 4 allow 256 objects in four LOADs. The
  Owner drains each chunk before starting the next (not sliding refill).
  Both FG and PF share this rule. Larger windows lengthen the non-preemptible
  chunk and share one timeout. Compare windows 1/2/4 with the same data;
  check `read_object_limit`, `peak`, `object_peak`, busy and fallback counts.
- `submit_batch_size` groups LOAD descriptors within a chunk, capped by
  deployment `common.max_descriptors` and, in legacy mode, effective depth.
  Use values above one only with an SDK supporting distinct KVB IDs and a
  successful terminal guaranteeing valid data for every descriptor. Failed
  groups with `CMX_E_IO` are reread individually after drain if the original
  deadline and client state allow. Other failures are reported to the group.

Validate the deployed SDK first with distinct payloads and a missing member.
Compare FIFO vs priority, then prefetch quanta 1/2/4 and LOAD widths 1/8/64
separately. Check restored bytes, errors, TTFT, completion rate and total
read latency, not just API time. In performance logs `ops` counts logical
objects, `accepted`/`completed` count SDK operations, `descriptors`/`harvested`
include accepted retries. `dispatch_id` is local to a batch. Only the first
chunk of a round records queue wait and only the last records resume time.

## Direct LOAD and SAVE using the unified DFS host pool

`enable_direct_dram_io: true` (`MOONCAKE_CMX_ENABLE_DIRECT_DRAM_IO=true`)
enables both direct LOAD for L4 prefetch and foreground reads and direct SAVE
from completed L4 host staging allocations (default: off). Either direction can register first, including warmup writes.
The DataOwner lazily registers the entire 4 KiB-aligned unified pool on the
first eligible chunk and reuses that handle in both directions. Check registration capacity for the full pool per Client,
not just `staging_buffer_bytes`. Only one such pool is cached per Client.

Each direct I/O must fit in one live allocation held by the calling scope.
For direct LOAD each request must have one slice inside the pool.
Ordinary registration refusal, other pools, generic foreground allocations,
non-L4 reads and unsupported chunks use the existing staging path. A quarantined
Client stops serving I/O. Successful direct reads skip the driver memcpy;
failed reads must not be consumed. If DMA drain cannot be confirmed the driver
retains the pool and outstanding arena views until process exit to prevent reuse.
Direct SAVE is selected per object. Contiguous source slices packed into
one leased write allocation may share one descriptor. Non-contiguous slices,
non-owned host buffers and other ineligible sources use the staging copy.
SAVE still submits exactly one object per operation. A failed accepted SAVE
is not replayed. D2H, write admission and GPU scatter are unchanged. The flag off is the baseline.

For validation, compare identical workloads with this flag off/on, including
mixed hits/misses. Check `CMX unified DRAM registered bytes=`, `direct_objects`,
`direct_bytes`, `copied`, `copy_ns` and errors in CMX logs. The offline report's
`direct_byte_ratio` is direct bytes / (direct + copied bytes) for successful
I/O, reported separately by type (`put`, `pf`, `fg`). For PUT, `copied`
measures driver-side staging, not the original D2H. Separate first-registration latency from steady-state throughput.

### Chunk planning

The first eligible read or write registers the unified pool on the DataOwner
before planning I/O. A cached registration needs no extra dispatch. If registration
is refused, plan against staging from the start. Preserve request order and split
at transitions between direct and staged ranges. Direct LOAD uses the configured
object window; direct SAVE uses effective depth. Neither consumes staging slots.
`max_value_size` still limits each object. Staged I/O also requires each object
and the aligned chunk span to fit `staging_buffer_bytes`; an oversized staged
item returns `INVALID_PARAMS` without preventing eligible neighbors from running.
With direct I/O disabled the advertised maximum remains capped by staging size.

Detailed logs report `span=0` for direct chunks. `window_splits`, `path_splits`
and `capacity_splits` count cuts due to the object window, a path change or
staging capacity, in that precedence order. The final chunk is not a split.

## Shared Direct LOAD window (opt-in)

Set `MOONCAKE_CMX_ENABLE_DIRECT_DRAM_IO=true` and
`MOONCAKE_CMX_ENABLE_SHARED_WINDOW=true` (default false). The shared path
requires an entirely direct L4 FG or PF read. Mixed/staged batches, SAVE,
registration, and control work remain ordered barriers. The owner finishes
prior shared reads before running a barrier; later reads cannot bypass it.

- `submit_batch_size` bounds descriptors per LOAD. `max_inflight_batches`
  bounds outstanding public operations across *all* active reads, capped by
  effective depth (zero uses effective depth). No fixed LOAD chunk drains.
- `MOONCAKE_CMX_MAX_ACTIVE_BATCHGETS` (default 4, minimum 1) limits distinct
  requests with outstanding operations. At capacity, a newly selected request
  can cause refilling to pause until a request releases its last slot. Use 1
  to exclude cross-request overlap. Same-class requests rotate after submit.
- With FG priority, `max_consecutive_fg_chunks` counts accepted **operations**
  on this path, not chunks. `chunks_per_dispatch` applies only to legacy work.
- One `operation_timeout_ms` budget per shared request starts before enqueue.
  Timeout stops refill and cancels that request. The caller waits for terminal
  delivery or client quarantine after `close_timeout_ms`. Quarantine retains
  participating view leases until process exit. Group I/O errors retry singles
  within the same window/deadline after the group terminal is consumed.

`CMX_PERF_BATCH shared=1` reports zero fixed chunks; `wait_ns` ends at first
submit and `exec_ns` is request elapsed time after that, **not** exclusive CPU
or Owner time. Use `CMX_PERF_WINDOW` for non-overlapping Owner intervals,
including Poll, sleep, CPU, peak outstanding requests/operations/bytes and
operation time integral. `cross` counts refills by a different request using
FIFO completion credits. Offline results separate `:shared` groups and aggregate
`shared_windows` by process and driver. Compare off/1/4 at the same depth,
width, workload and logging level; repeat with prefetch enabled and disabled.
