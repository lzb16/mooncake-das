---
orphan: true
---

# Mooncake Master 按 key 数和进程 RSS 触发淘汰

```{important}
这套淘汰机制仅在用户显式开启 DFS 后才可生效。未开启 DFS 时，即使已经配置并超过了 key 数或 RSS 阈值，Master 也不会运行这套淘汰机制。设置阈值不会自动开启 DFS。
```

## 目标与口径

Master 启用 DFS 后，可配置 key 总数阈值、Master 进程 RSS（驻留内存）阈值，或同时配置两者。任一已配置阈值被**超过**即触发一轮。每轮以开始时的全局 key 总数为基数，默认淘汰 10%，再按 CPU 数据池与 DFS 的**总容量**分配两侧的 key 配额。纯 DFS 部署将全部配额给 DFS。

一个 key 是 Master 当前发布的一条 `(tenant_id, key)` 对象记录。CPU 与 DFS 双副本、同介质多副本都只算一个 key。选中后删除完整对象及其所有副本，等该发布版本从 Master 路由表移除时才计为成功。已有的 CPU 数据池、DFS 容量和租户配额淘汰继续各自运行。

## 部署配置

环境变量在 Master 启动时读取一次，解析进 `MasterServiceConfig`。HA 各节点部署相同值，由当前提供服务的 leader 执行。阈值为正整数，或用 `0` 表示关闭。两项都关闭时维持原有行为。DFS 未启用时该策略不运行，启动日志说明原因。格式错误或比例越界应报告配置错误。

| 环境变量 | 默认值 | 含义 |
|---|---:|---|
| `MOONCAKE_MASTER_KEY_EVICT_THRESHOLD` | `0` | 全局 key 总数阈值。 |
| `MOONCAKE_MASTER_RSS_EVICT_THRESHOLD_BYTES` | `0` | Master 进程 RSS 阈值，单位字节。200 GiB 填 `214748364800`。 |
| `MOONCAKE_MASTER_KEY_EVICT_RATIO` | `0.10` | 单轮目标占全局 key 总数的比例，取值 `(0, 1]`。解析为定点比例，避免整数边界遇到浮点取整误差。 |

两项阈值可独立使用。例如同一 Master 可以配 `MOONCAKE_MASTER_KEY_EVICT_THRESHOLD=150000000` 和 `MOONCAKE_MASTER_RSS_EVICT_THRESHOLD_BYTES=214748364800`。比例默认 10%，这两个阈值同时超过时也只启动一轮。

## 如何获取数量、RSS 和容量

| 输入 | 数据来源 |
|---|---|
| 全局 key 总数 `N` | 复用 `MasterService::GetKeyCount()`，求和各 namespace 的 `ObjectRoute::ObjectCount()` 原子计数。无需遍历对象。对外可同时记录 `master_key_count` 用于排查，两者采样时点和生命周期口径可能不同。 |
| Master 进程 RSS | 复用 `AllocatorMetric` 的进程内存读取逻辑。在 Master 进程内读取 Linux `/proc/self/status` 的 `VmRSS`，换算为字节，口径与 `mooncake_process_rss_bytes` 一致。启用 RSS 阈值时，每次评估使用本次读取结果。 |
| CPU 容量 `C_m` | `segment_manager_.GetMemoryUsage().capacity_bytes`。直接用聚合计数，省去每轮构造 segment 明细。 |
| DFS 容量 `C_d` | 复用 `MasterService::GetStorageUsageSnapshot()` 的 DFS 容量来源。桶式或 shard DFS 读 allocator 的 `GetTotalCapacity()`，KVCS 读最近一次有效的 capacity provider 快照。实现时抽出 DFS 容量读取供两处复用。 |

容量指 Master 可管理的**总容量字节**。已用字节、对象数、剩余字节和 Master RSS 都不参加配额分权。KVCS 在缓存容量快照时同时记录最近成功采样的单调时间，有效期取两个容量刷新周期。DFS 未就绪或容量无效、为零、过期时，记录触发原因并推迟本轮。只有 CPU 挂载容量确认为零且 DFS 容量有效时，才按纯 DFS 计算。每轮固定一次容量快照，挂载或扩容影响下一轮。

RSS 包含 Master 进程中其他用途的驻留内存。删除对象后，分配器可能暂时保留已释放的内存供后续复用，RSS 回落可能滞后。设置阈值时应按实测 RSS 增长速率和淘汰延迟留出余量。RSS 读取或解析失败时，记录采样失败并跳过本次 RSS 阈值判断，key 数阈值照常评估。

## 触发与配额

```text
over_keys = key_threshold > 0 && N > key_threshold
over_rss  = rss_threshold > 0 && rss_sample_valid && rss_bytes > rss_threshold

if DFS 已显式开启 && DFS 已就绪 && N > 0 && (over_keys || over_rss):
    T   = min(N, ceil(N × eviction_ratio))
    if over_rss && !over_keys:
        T = min(T, RSS 本轮可删预算)
    Q_m = floor(T × C_m / (C_m + C_d))
    Q_d = T − Q_m
```

乘加和容量比例运算用宽整数，或经检查的等价运算。取整余数归 DFS，保证两个配额之和等于 `T`。例如 `N = 1 亿`、CPU 容量 `200 GiB`、DFS 容量 `800 GiB`，默认目标是 `1000 万`，其中 CPU `200 万`、DFS `800 万`。纯 DFS 时全部 `1000 万` 计入 DFS。

Master 用独立的压力淘汰线程每秒检查是否需要开新轮次。每批按 4 ms 软预算推进，保留配额和游标。远程调用和一次采样可能超出预算。轮次结束后，有进展时等 1 秒再检查，无进展时等 5 秒。CPU 和 DFS 水位淘汰独立运行。

仅 RSS 越线时，以本次持续越线开始时的 key 数的一半（向下取整）为保留目标，按每轮开始时的剩余空间限制预算。并发删除和其他淘汰策略仍可减少 key 数。轮末 RSS 相比轮初下降不足 1% 或采样失败，且本轮已删除对象时，前两次分别等待 5 秒和 15 秒，连续第三次记录告警并暂停 RSS 触发。采到 RSS 回到阈值以内后重置保护。key 数越线时独立执行，不受 RSS 预算和暂停影响。

## 候选与双副本分配

| 候选类别 | 消耗的配额 | 成功时删除的副本 |
|---|---|---|
| 仅 CPU | CPU 一份 | 全部 CPU 副本 |
| 仅 DFS | DFS 一份 | 全部 DFS 副本 |
| CPU + DFS | CPU 或 DFS 一份 | 两侧的全部副本 |

先按各自配额处理两侧独占候选，再让双副本候选补齐还有余额的一侧。两侧均有余额时，优先分给剩余配额较多的一侧，平手归 DFS。双副本记录在两个介质上实际释放的字节可分别记录，但全局和配额成功计数都只加一。某侧没有足够候选时，保留配额缺口并输出原因。这样实际分布由容量权重、候选可用性和并发变化共同决定，任何一侧都不会因为另一侧缺候选而突破本轮配额。

候选选择沿用现有淘汰的冷度口径，优先租约较早到期的对象。先跳过 hard pin、受管权重和有效读租约，再检查 soft pin 策略、副本可读性及引用计数、处理中对象和复制、迁移、offload、promotion 等在途状态。已有 `allow_evict_soft_pinned_objects` 允许时，普通候选用尽后可以用 soft pin 补未达配额。绑定共享 lease 的对象按组重验。要求成组淘汰的对象整组必须符合条件且能装入剩余配额，否则留到下一轮。混有其他介质的对象在首版保护起来，除非对应介质已接入完整删除的生命周期。

BUCKET 按 LRU 从冷桶开始，按桶采样已提交条目，释放桶锁后再核对桶 ID 和分配代次。切桶只同步刷刚封存的桶，独立后台线程每批最多处理 32 个脏桶，持续推进直至排空，写失败的桶留到下一次维护重试。刷盘前异常退出时，封存桶按最后一次持久化的元数据恢复。CPU 和其他后端按轮次轮换路由扫描起点。每个来源内跨窗口保留较早到期的候选，剩余配额不超过 4096 时先扫描该来源再选取，否则在窗口中优先处理较冷的一部分。候选截断后若配额仍有剩余，从同一来源补选。批次之间不保留 key 锁。

## 完整对象删除与并发处理

现有 `BatchEvict(ObjectGoal)` 的成功单位是释放了 CPU 副本的对象，双副本对象降级后 key 仍在。桶式 DFS 的空间淘汰可能整桶处理，也无法精确执行 key 配额。新策略应增加以完整对象为单位的 Master 内部删除入口，复用现有的生命周期和发布事件。

1. **提交前**在 master lifecycle gate 内，使用 namespace 和对象 generation 重新取得 key 写锁，确认仍是本轮选中的发布版本，重算介质分类和全部保护条件。与现有 CPU、DFS worker 同时命中时按实际状态提交或跳过。使用内部 helper 复用 `RemoveObject` 的语义，避免在持有写锁时再次进入公开 `Remove` 并取锁。
2. **提交与计数**以一次完整删除消费一个配额。复用 `EraseMetadata`，只有成功删除才计入本轮。显式启用 DFS 且配置压力淘汰时，启动阶段拒绝与 OpLog 或 HA + KVCS 组合使用。KVCS 仍按逻辑 key 删除，无法隔离跨主节点的在途删除。
3. **DFS 清理**按后端适配。桶式或 shard DFS 复用描述符校验和 `FreeDfsReplicas`。不可变桶用单对象 tombstone 和原有刷盘、桶回收流程，物理文件释放可能晚于 key 删除。KVCS 删除期间只拦截默认租户对同名 key 的重建。远程调用前释放 key 锁和 Master 状态锁，返回后按原发布版本重验。容量查询及水位淘汰优先，占用期间压力淘汰保留当前候选并稍后重试。仅实际连续删除失败 3 次才中止本轮并退避 30 秒。
4. **恢复和退出**沿用 `AdmitsBusinessWorkers()` 与 `master_state_mutex_` 的 restore gate，并校验 leader 服务状态。失去领导权时在排空请求前停止压力淘汰。新 leader 上线后以恢复出的对象数开启新轮次，旧轮次的未提交候选无须恢复。

实现入口可落在 `master.cpp` / `master_config.h` 的环境变量解析，`master_service.cpp` / `master_service.h` 的轮次协调与完整删除入口，以及与现有淘汰模块并列的候选和配额逻辑。对象锁只覆盖重验和提交所需的元数据工作，远程 DFS 删除及持久化等待不得增加长时间持锁路径。

## 观测与验收

- 每轮记录触发原因、阈值、起始 `N`、本次 RSS 采样结果、两侧容量和配额，以及 `计划 / 预留 / 实际删除 / 未完成`。按 CPU、DFS 两种配额归属统计成功，另记两个介质释放的字节和 DFS 清理失败。租约、pin、在途操作、配置或容量不可用等跳过原因用固定标签，避免以 key 或轮次 ID 作为指标标签。
- 单测覆盖默认关闭、仅 key 阈值、仅 RSS 阈值、双阈值同时越线只开一轮，以及等于阈值不触发。覆盖 RSS 采样失败时 key 数阈值仍可触发，以及默认 10%、自定义比例、整数边界、两种容量均非零、纯 DFS、未知容量、配额不足和双副本只计一次。
- 验证 DFS 未开启时，即使 key 数和 RSS 同时超过各自的阈值，也不会启动淘汰轮次。
- 场景测试覆盖纯 DFS 的 key 实际减少、混合布局分权、双副本被完整移除、活跃 lease 和 pin 被保护。验证不支持的 HA 组合在选主前被拒绝，并覆盖同名重建、与现有淘汰并发、桶 tombstone 刷盘以及后端删除失败的用例。
- 灌入压测验证阈值前后 `GetKeyCount()`、Master RSS 和两个介质的使用量。记录淘汰后 RSS 的回落情况。确认批次能让出执行、不会复制全量 key、候选不足时不忙循环，并报告线上写入峰值下的触发延迟和单轮耗时。

### Linux 采集方法

在独占测试机上使用同版本 Master 和 Python 客户端，确保 50051、50071、8080、9003 端口空闲。使用部署对应的构建、内存分配器、线程数、桶容量和文件系统配置。输出目录必须是测试文件系统上的新路径，保留九组 DFS 文件，需预留磁盘空间。

```bash
python mooncake-store/benchmarks/key_pressure_bench.py \
  --master "$MASTER" --output "$NEW_DIR" --allocator "$MEMORY_ALLOCATOR" \
  --rpc-threads "$RPC_THREADS" --handler-threads "$HANDLER_THREADS" \
  --keys "$KEY_LIMIT" --rss "$RSS_BYTES" --segment-bytes "$SEGMENT_BYTES" \
  --workers "$WRITERS" --seconds 120 --observe 30
```

脚本分别启用 key、RSS 和双阈值，每组重复三次。每轮使用独立目录，保存配置、Master 日志、轮次事件和逐秒样本。将 `samples.jsonl` 的越线时间与 `key_pressure_start.unix_ms` 比较，按采样间隔报告延迟范围。若轮次发生在两次采样之间且没采到越线，标记为无法估计。用 `duration_ms` 和 `completed` 计算单轮吞吐，与成功写入速率比较。检查错误、写入 P99、心跳计数、RSS 分项和两个介质的使用量。心跳计数只能提示停顿，RPC 延迟需另行跟踪。没有越线或没有完成轮次的试验应保留日志并调整负载后重测。
