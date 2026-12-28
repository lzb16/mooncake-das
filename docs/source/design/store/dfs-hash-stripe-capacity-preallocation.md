---
orphan: true
---

# Master 元数据哈希分片容量预分配方案

> 状态：已按第 4 节实施（默认关闭，`MOONCAKE_DFS_EXPECTED_KEY_COUNT=0`）。
> 关联构建参数：`bash scripts/variant_build.sh --dfs-hash-count N`
> 关联代码：`ObjectRoute`（master 每租户元数据路由）、`ShardedKeyIndex`（L4 immutable bucket allocator 的 key 索引）。

## 1. 背景与问题

### 1.1 `--dfs-hash-count N` 现状

`--dfs-hash-count N` 在构建期把 `N` 写入 CMake 定义
`MOONCAKE_DEFAULT_DFS_HASH_STRIPE_COUNT`，再由
`mooncake-store/include/common/dfs_hash_stripe_count.h` 暴露为常量
`kDefaultDfsHashStripeCount`。它只影响编译期常量，改值必须重新编译 master
并重启。

| 环节 | 位置 | 说明 |
|------|------|------|
| 脚本参数解析 | `scripts/variant_build.sh` L22、L259-L274 | 仅接受 2 的幂，范围 2~524288，默认 1024，非法值告警回退 1024 |
| CMake 校验与定义 | `CMakeLists.txt` L48-L60 | 校验后 `add_compile_definitions(MOONCAKE_DEFAULT_DFS_HASH_STRIPE_COUNT=N)` |
| 常量 | `mooncake-store/include/common/dfs_hash_stripe_count.h` L11-L12 | `kDefaultDfsHashStripeCount` |

该常量被两张表共用，**两者都是物理分片存储**，每片有独立的锁和独立的
`std::unordered_map`：

1. **Master 元数据路由 `route::ObjectRoute`**（每个租户命名空间一个实例，
   存放该租户全部 key 的槽位，不分内存层还是 DFS 层）：

   ```cpp
   using SlotMap = std::unordered_map<std::string, KeySlot, TransparentStringHash,
                                      std::equal_to<>>;
   struct Stripe {
       mutable std::shared_mutex lock;
       SlotMap slots;
   };
   // object_route.h L225-L232
   ```

   `stripe_count_` 由 `MasterService` 构造函数传入（`master_service.cpp`
   L512-L519），再经 `NamespaceTable` 工厂传给每个 `Namespace`
   （`master_service.h` L1428-L1435，`namespace.h` L44-L52）。
   路由方式：`TransparentStringHash{}(key) % stripe_count_`
   （`object_route.h` L440-L442）。

2. **L4 bucket allocator 的 key 索引 `ImmutableBucketAllocator::ShardedKeyIndex`**
   （每个 allocator 实例一个，只索引 DFS 侧存活的 key）：

   ```cpp
   static constexpr size_t kShards = kDefaultDfsHashStripeCount;
   using ShardMap = std::unordered_map<std::string_view, int64_t,
                                       TransparentStringHash, std::equal_to<>>;
   struct Shard {
       mutable std::shared_mutex lock;
       ShardMap map;
       std::atomic<bool> shrink_pending{false};
   };
   std::vector<Shard> shards_ = std::vector<Shard>(kShards);
   // immutable_bucket_allocator.h L818-L830、L988
   ```

   路由方式：`TransparentStringHash{}(key) & (kShards - 1)`（L981-L983）。

### 1.2 分片不能消除扩容停顿

每个分片的 `std::unordered_map` 仍然按 1→2→4→… 倍增桶数组（libstdc++
默认 `max_load_factor = 1.0`）。每次 rehash 要把该分片全部节点重新挂到新桶数组
上，并且发生在该分片的**独占锁**下：

- `ObjectRoute::FindOrCreateSlot`（`object_route.h` L860-L871）在
  `std::unique_lock<std::shared_mutex> lock(stripe.lock)` 内执行
  `try_emplace`，这是路由中唯一会触发扩容的插入点。
- `ShardedKeyIndex::TryClaim` / `InsertOrAssign`
  （`immutable_bucket_allocator.h` L897-L918）在
  `std::unique_lock<std::shared_mutex> lock(shard.lock)` 内插入。

代码注释已经点明了影响（`object_route.h` L428-L431）：一条分片 rehash
期间，该分片的所有读者被阻塞，而一次批量读会扫过所有分片。

定量估算（key 总数 T，分片数 N，每片均值 μ = T/N）：

- 最后一次 rehash 每片要重挂约 μ 个节点。按每节点 10~20 ns 估，
  N=1024、T=2 亿时 μ≈19.5 万，单次停顿约 2~4 ms；N=32768 时 μ≈6104，
  单次停顿约 60~120 µs。
- 每片要经历约 log2(μ) 次 rehash，总 rehash 事件数约 N·log2(μ)
  （N=32768 时约 42 万次），每次都阻塞一片。
- 总重挂工作量约为 2T（等比求和），与 N 无关：分片只缩短单次停顿，
  不减少总工作量。

此外还有两处"回退"路径会把桶数组缩小，使后续增长再次触发扩容：

- `SlotHandle::reset` 在删除空槽位后调用 `ShrinkBucketsIfSparse(stripe.slots)`
  （`object_route.h` L270-L302）。
- `ShardedKeyIndex::EraseIfMatches` / `ShrinkPending` 调用
  `ShrinkBucketsIfSparse(shard.map)`（`immutable_bucket_allocator.h`
  L850-L866、L920-L932）。

规则是 `bucket_count > 1024 && size < bucket_count/4` 时缩到约 `2×size`
（`common/shrink_buckets.h` L16-L24）。**如果不处理，预分配出来的桶数组会在
第一次删除时就被缩回去。**

### 1.3 目标

新增运行期配置"预期 key 总数"T，master 启动时按 `T / N` 为每个分片
一次性预留桶数组容量，使得 key 数量增长到 T 之前**不再发生任何 rehash**，
消除扩容导致的锁持有停顿和重复搬运。

### 1.4 非目标

- 不改变分片数 N 的编译期设定方式，不改变路由哈希。
- 不替换容器类型（`KeySlot` 地址稳定性依赖节点式 `unordered_map`，
  见 `object_route.h` L27-L32、L223-L224）。
- 不修改 `max_load_factor`。
- 不处理 L1/L2 内存分配器或 `LeaseEvictionIndex` 的内部表。

## 2. 方案设计

### 2.1 配置项

新增环境变量，master 侧生效，默认关闭，行为与现状完全一致：

| 变量 | 类型 | 默认 | 语义 |
|------|------|------|------|
| `MOONCAKE_DFS_EXPECTED_KEY_COUNT` | `uint64_t` | `0` | master 每个租户命名空间在稳态下预期的 key 总数（所有层合计）。`0` 表示不预分配。 |

命名跟随现有的 `MOONCAKE_DFS_HASH_STRIPE_COUNT`（它同样作用于整张路由，
名字里的 DFS 是历史原因），便于运维在同一处找到两个配套开关。

生效范围：

- 对 `ObjectRoute`：无论 DFS 是否启用都生效，因为路由承载全部 key。
  T 是**每个命名空间**的 key 数。当前 DFS 要求单租户
  （`MOONCAKE_DFS_SINGLE_TENANT=true`），单租户下 T 即 master 的 key 总数；
  多租户内存模式下每个命名空间都会按 T 预留，K 个租户成本为 K 倍，需按租户
  规模缩小 T 或关闭。
- 对 `ShardedKeyIndex`：DFS 侧 key 是路由 key 的子集，用同一个 T 是上界，
  额外成本见第 3 节。

解析方式沿用 `Environ::ReadOr(Variables::MOONCAKE_DFS_EXPECTED_KEY_COUNT,
uint64_t{0})`，非法值按 `Environ` 既有行为告警并取默认值。

修改 T 只需重启 master，不需要重新编译；修改 N 仍需重新编译。

### 2.2 每片容量计算

每片预留桶数 F（下称 floor）：

```
μ = T / N                       每片 key 数均值
F = ceil(μ + 6·sqrt(μ))         floor，再由 rehash(F) 取不小于 F 的桶数
```

说明：

- key 到分片服从二项分布，标准差 σ ≈ sqrt(μ)。取 6σ 余量后，N 片中
  "某片超过 F" 的概率约 N × 1e-9（N=32768 时约 3e-5），保证 key 总数
  达到 T 时仍不扩容。余量在 μ 大时占比很小（μ=6104 时 7.7%，μ=19.5 万时
  1.4%）。
- 若运维预估的 T 本身留有增长余量，直接把 T 配大即可，不另加系数开关。
- `rehash(n)` 保证 `bucket_count() >= n`，具体值由实现决定（libstdc++ 取
  不小于 n 的下一个桶数）。所有断言只比较 `>=`。

把公式放到公共头里，供 master 和 allocator 共用：

```cpp
// mooncake-store/include/common/dfs_hash_stripe_count.h 追加
#include <cmath>

// 0 表示不预留。预期每片 key 数不足 1 时不预留（预留没有意义）。
inline size_t ComputeStripeBucketFloor(uint64_t expected_keys,
                                       size_t stripe_count) {
    if (expected_keys == 0 || stripe_count == 0) return 0;
    const double mean = static_cast<double>(expected_keys) /
                        static_cast<double>(stripe_count);
    if (mean < 1.0) return 0;
    return static_cast<size_t>(std::ceil(mean + 6.0 * std::sqrt(mean)));
}
```

### 2.3 缩容逻辑尊重 floor（关键改动）

`ShrinkBucketsIfSparse` 增加 `bucket_floor` 参数（默认 0）。floor 只在
`> 0` 时参与判断，floor=0 时每个分支都与现有实现逐字等价：

```cpp
// mooncake-store/include/common/shrink_buckets.h（追加 #include <algorithm>）
template <typename UnorderedContainer>
void ShrinkBucketsIfSparse(UnorderedContainer& container,
                           size_t bucket_floor = 0) {
    if (container.bucket_count() <=
        std::max(kShrinkMinBucketCount, bucket_floor)) {
        return;
    }
    if (container.size() >= container.bucket_count() / 4) return;
    size_t target = container.size() * 2;
    if (bucket_floor > 0) target = std::max(target, bucket_floor);
    container.rehash(target);
}
```

语义：桶数已不超过 floor 时不缩；需要缩时也只缩到 floor，不再缩到
`2×size`。

**为什么 floor=0 必须严格等价**：该函数还被 `LeaseEvictionIndex` 的三处
单参数调用使用（`lease_eviction_index.cpp` L224、L249、L323）。若把
floor=0 实现为"下限取 `max(1024, floor)`"，则 `size < 512` 且
`bucket_count > 1024` 时缩容目标会从 `size×2` 变成 1024，改变现有行为
（虽只是多留桶内存）。上面的写法在 floor=0 时两处 `max` 都退化为原值，
不影响这三处调用；`lease_eviction_index` 相关测试无需改动。

两个容器各存一份 floor：

```cpp
// object_route.h
struct Stripe {
    mutable std::shared_mutex lock;
    SlotMap slots;
    // 预留桶数下限，ShrinkBucketsIfSparse 不会缩到它以下。
    size_t bucket_floor{0};
};

// immutable_bucket_allocator.h
struct Shard {
    mutable std::shared_mutex lock;
    ShardMap map;
    std::atomic<bool> shrink_pending{false};
    size_t bucket_floor{0};
};
```

并把三处调用改为传入 floor：

- `SlotHandle::reset`：`ShrinkBucketsIfSparse(stripe->slots, stripe->bucket_floor)`
  （`object_route.h` L300）。
- `ShardedKeyIndex::ShrinkPending`：`ShrinkBucketsIfSparse(shard.map, shard.bucket_floor)`
  （`immutable_bucket_allocator.h` L863）。
- `ShardedKeyIndex::EraseIfMatches`：`ShrinkBucketsIfSparse(shard.map, shard.bucket_floor)`
  （L930）。

`RequestShrink` 的触发条件（L974-L979）**必须同步修改**，否则预留后会在
后台空转：预留使每片 `bucket_count ≈ floor`，只要该片 `size <
bucket_count/4`，`EraseIfMatchesAndApply`（L846）和 `BatchEraseIfMatches`
（L968）每次删除都会置位 `shrink_pending`；随后 `MaintainKeyIndex` →
`ShrinkPending`（L850-L866）每次最多对 8 片加解锁再调用一次立即返回的
`ShrinkBucketsIfSparse`。在 key 数远少于 T 的运行阶段，这是持续的无用
锁操作。改为：

```cpp
static void RequestShrink(Shard& shard) {
    if (shard.map.bucket_count() >
            std::max(kShrinkMinBucketCount, shard.bucket_floor) &&
        shard.map.size() < shard.map.bucket_count() / 4) {
        shard.shrink_pending.store(true, std::memory_order_release);
    }
}
```

`bucket_floor` 在预留时记录为 `rehash` 后的实际 `bucket_count()`（见
2.4、2.6），因此"实际桶数略大于请求值"不会被误判为可缩。

### 2.4 ObjectRoute：构造时预留

```cpp
// object_route.h L446-L452
explicit ObjectRoute(RouteObserver* observer = nullptr,
                     bool report_reads = false,
                     size_t stripe_count = kDefaultStripeCount,
                     size_t stripe_bucket_floor = 0)
    : observer_(observer),
      report_reads_(observer != nullptr && report_reads),
      stripe_count_(ValidateStripeCount(stripe_count)),
      stripes_(stripe_count_) {
    ReserveStripeBuckets(stripe_bucket_floor);
}

private:
// 仅在构造期、路由尚未发布时调用，无需加锁。
void ReserveStripeBuckets(size_t floor) {
    if (floor == 0) return;
    for (Stripe& stripe : stripes_) {
        stripe.slots.rehash(floor);
        stripe.bucket_floor = stripe.slots.bucket_count();
    }
}
```

注意：`bucket_floor` 记录的是 `rehash` 之后的实际 `bucket_count()`，
而不是请求值，这样缩容判断不会在"实际桶数略大于请求值"时误判。

参数沿现有链路透传：

- `metadata::Namespace` 构造函数增加 `size_t stripe_bucket_floor = 0`，
  转发给 `objects(...)`（`namespace.h` L44-L52）。
- `MasterService` 增加 `const size_t metadata_stripe_bucket_floor_;`，
  声明在 `metadata_stripe_count_` 之后（`master_service.h` L1422），
  在被委托到的主实现构造函数 `(config, metadata_stripe_count)`
  （`master_service.cpp` L517-L519）的初始化列表中计算：

  ```cpp
  metadata_stripe_bucket_floor_(ComputeStripeBucketFloor(
      Environ::ReadOr(Variables::MOONCAKE_DFS_EXPECTED_KEY_COUNT,
                      uint64_t{0}),
      metadata_stripe_count))
  ```

- `NamespaceTable` 工厂（`master_service.h` L1428-L1435）把
  `metadata_stripe_bucket_floor_` 传给 `Namespace`。

`NamespaceTable::GetOrCreate` 允许并发创建者各跑一次工厂、只发布一个
（`namespace_table.h` L63-L76），预留放在构造函数里是可重复的，落选实例
析构即释放，不会泄漏或重复计数。

### 2.5 单租户下在启动期预创建默认命名空间

命名空间默认是在**第一次写入**时惰性创建的。若按 2.4 在构造函数中预留，
T=2 亿、N=32768 时首个写请求会承担约 1.7 GB 桶数组的分配与清零
（约 0.2~0.5 s）。为避免首请求长尾，**仅在单租户模式**下于 master 构造
阶段预创建默认命名空间：

```cpp
// master_service.cpp，构造函数体内，policy_ 赋值（L699）之后，
// 与 L817 "hash stripe count" 日志相邻处
if (metadata_stripe_bucket_floor_ > 0 && !enable_multi_tenants_) {
    namespaces_.GetOrCreate(TenantId::Default());
}
```

**为什么排除多租户**：多租户下 `policy_` 指向 `TenantQuotaPolicy`
（L689-L700），命名空间工厂会调用 `OnNamespaceCreated`
（`master_service.h` L1430-L1434）→ `manager_.AccountFor(tenant_id)`
（`quota_policy.cpp` L166-L169），为默认租户创建 quota account；而
`OnRestored` 经 `VisitNamespaces`（`master_service.cpp` L1902-L1908，
不过滤空命名空间）把该空命名空间以 `usage=0` 写入
`RebuildUsageOrThrow`（`quota_policy.cpp` L258-L277），在默认租户未注册
connector quota 时触发 "creating orphan quota state" 警告
（`quota_manager.cpp` L134-L142）。这是"floor>0 + 多租户/HA 恢复"组合下
的真实副作用，因此多租户模式不预创建，各租户首次写入承担一次预留
（已列入第 6 节风险）。

单租户下 `policy_ == nullptr`，预创建的空命名空间只影响
`Namespace::Empty()`（已同时要求无对象且无分组）之类的判断。

floor=0（默认）或多租户时不预创建，保持现有"首个写入前
`Lookup(Default)==nullptr`"的语义，`master_service_test.cpp`
L8198-L8200 的断言不受影响。

实施时需以完整 `master_service_test`、`master_service_tenant_iteration_test`
（`tests/CMakeLists.txt` L154）、`tenant_quota_policy_test`（L313）通过为准，
确认单租户预创建不影响巡检、指标统计、优雅卸载、HA 快照恢复等遍历命名空间
的路径。

### 2.6 ShardedKeyIndex：Init 与恢复两处预留

```cpp
// immutable_bucket_allocator.h，ShardedKeyIndex 内
// 把 floor 抬到不低于 floor，仅在抬高时 rehash；Init 期调用，表为空。
void Reserve(size_t floor) {
    if (floor == 0) return;
    std::unique_lock table_lock(shard_table_mutex_);
    for (Shard& shard : shards_) {
        std::unique_lock<std::shared_mutex> lock(shard.lock);
        if (floor <= shard.bucket_floor) continue;
        shard.map.rehash(floor);
        shard.bucket_floor = shard.map.bucket_count();
    }
}
```

两个调用点：

1. **配置 floor**：`ImmutableBucketAllocator::Init` 在
   `ValidateForBucketAllocator` 通过后、`RecoverFromDisk` 之前调用
   `key_index_.Reserve(ComputeStripeBucketFloor(config.expected_key_count,
   ShardedKeyIndex::kShards))`（`immutable_bucket_allocator.cpp` L301-L389）。
   `DistributedStorageConfig` 新增 `uint64_t expected_key_count = 0;`，
   `FromEnvironment` 读取环境变量（`distributed_storage_config.cpp`
   L260-L262 附近），`FormatStr` 追加输出。
   `RetireAndCreateReplacementAllocator` 新建的是默认构造的 allocator
   （L562），master 随后对其调用 `Init(config)`，因此 floor 自动继承，
   不需要额外处理。

2. **恢复 floor**：master 重启时 key 索引从 bucket 元数据重建，若无预留，
   恢复过程会重放全部 rehash。`RecoverFromDisk` 在收集完 `winners` 之后、
   插入 `key_index_` 之前（L3947-L3967），`winners.size()` 就是精确的待
   插入 key 数：

   ```cpp
   key_index_.Reserve(ComputeStripeBucketFloor(winners.size(),
                                               ShardedKeyIndex::kShards));
   ```

   `Reserve` 只抬高不降低，因此配置 floor 与恢复 floor 取大者。
   这一步让"未配置 T 但重启恢复大量 key"的场景也受益。

锁序：`Reserve` 取 `shard_table_mutex_` 独占后再取分片锁，符合
"Level 5: shard_table 之后 shard lock"的现有顺序（头文件 L146-L147、
L985-L986），且 Init 期没有并发访问者。

### 2.7 可观测性

启动日志紧接现有 `L3/DFS master metadata hash stripe count=` 之后，仅在
floor > 0 时输出（字段名与 `master_service.cpp` 实现一致）：

```
L3/DFS master metadata hash stripe count=32768
L3/DFS master metadata stripe bucket floor=6573, expected_key_count=200000000, reserved_bucket_bytes_per_namespace_approx=1723072512
Default namespace metadata stripes reserved in 310 ms
```

第二行只在单租户预创建后出现。`reserved_bucket_bytes_per_namespace_approx`
= N × floor × 8 字节（实际各片桶数可能略高于 floor），只输出字节值，
第 3 节给出 GB/GiB 换算。

allocator `Init` 输出 `DFS key index reserved <floor> buckets per shard
for expected_key_count=<T> in <ms>`；恢复路径输出 `DFS key index reserved
<floor> buckets per shard for <N> recovered keys`。

暂不新增 Prometheus 指标；若后续需要验证"运行期 rehash 次数为 0"，
可在测试 peer 中读取 `bucket_count()` 做前后对比（见第 5 节），
生产侧暂不加计数器。

### 2.8 兼容性与回滚

- 默认 `MOONCAKE_DFS_EXPECTED_KEY_COUNT=0`：floor=0，`ShrinkBucketsIfSparse`
  逐分支等价于原逻辑（包括 `LeaseEvictionIndex` 的三处调用），
  `RequestShrink` 条件退化为原条件，不预创建命名空间，不调用 `Reserve`。
  代码路径与现状一致。
- 开启后需要 master 重启；关闭同样只需重启。
- 不改变任何磁盘格式、RPC、客户端行为。
- 内存代价完全由 T 决定，T 配得过大只浪费桶数组内存（见第 3 节），
  不影响正确性；若 T 导致分配失败（`std::bad_alloc`），master 启动失败，
  属于 fail-fast，日志中先输出预算便于定位。

## 3. 内存与时间预算

桶数组每桶 8 字节（libstdc++ 桶数组为节点指针）。预留总量
≈ N × F × 8 字节，每个命名空间一份，allocator 索引再一份。

T = 2 亿时（GB = 10^9 字节，GiB = 2^30 字节）：

| N | μ = T/N | 6σ 余量 | F ≈ | 桶数组/命名空间 | 不预留时最后单次 rehash 规模 |
|---|---------|---------|------|-----------------|------------------------------|
| 1024 | 195313 | 2652 | 197965 | ≈1.62 GB（1.51 GiB） | ≈19.5 万节点，约 2~4 ms |
| 32768 | 6104 | 469 | 6573 | ≈1.72 GB（1.60 GiB） | ≈6.1 千节点，约 60~120 µs |
| 524288 | 382 | 117 | 499 | ≈2.09 GB（1.95 GiB） | ≈380 节点 |

对比项：

- **稳态内存不变**：不预留时，表长到 T 个 key 后桶数组同样是
  N × ~μ 个桶；预留只是把分配提前到启动期。额外开销仅为 6σ 余量
  （表中 1.4%~30%）以及 T 高估的部分。
- **节点内存远大于桶数组**：每个 `SlotMap` 节点包含 `std::string` 键和
  `KeySlot`（互斥锁、`ObjectMetadata`、`SlotOwnerState`、两个侵入式钩子），
  量级为数百字节；2 亿 key 的节点内存约几十 GiB，桶数组 1.7 GB 占比
  只有百分之几。
- **启动时间**：`rehash` 需要把桶数组清零，1.7 GB 约 0.2~0.5 s，一次性，
  发生在 master 启动阶段（2.5 节保证单租户下不在请求路径上）。
- **分片结构本身**：新增 `bucket_floor` 字段后 `sizeof(Stripe)` 由 112
  变为 120 字节、`sizeof(Shard)` 由 120 变为 128 字节（64 位 libstdc++）。
  N=32768 时每命名空间 `N × sizeof(Stripe)` ≈ 3.75 MiB，allocator
  `N × sizeof(Shard)` = 4 MiB；N=524288 时分别为 60 MiB 与 64 MiB。

建议：N=32768 与本方案配套使用是合理的。N 决定"万一发生 rehash 时
单次停顿有多长"（兜底），预留决定"是否发生 rehash"。

## 4. 实施步骤

按阶段提交，每阶段可独立编译、独立验证，默认配置下零行为变化。

### 阶段 1：公共工具

1. `mooncake-store/include/common/dfs_hash_stripe_count.h`：新增
   `ComputeStripeBucketFloor`（2.2 节）。
2. `mooncake-store/include/common/shrink_buckets.h`：
   `ShrinkBucketsIfSparse` 增加 `bucket_floor` 参数（2.3 节），
   默认值 0。
3. 单元测试（`shrink_buckets` 相关测试文件，若无则新建
   `tests/shrink_buckets_test.cpp` 并在 `tests/CMakeLists.txt` 用
   `add_store_test` 注册）：
   - floor=0 时与原行为逐分支一致，重点覆盖 `LeaseEvictionIndex` 会走到的
     分支：`bucket_count > 1024`、`size < 512` 时缩到 `size×2`
     （结果 `< 1024`），而不是 1024；
   - floor=5000、插入 20000 个元素后删到 1 个，`bucket_count() >= 5000`；
   - `bucket_count() == floor` 时不触发 rehash；
   - floor=5000、`bucket_count = 8192`（大于 floor）、`size = 100` 时缩到
     不小于 floor 的最小可用桶数（而不是 `size×2 = 200`）。

### 阶段 2：ObjectRoute 与 MasterService

1. `route::Stripe` 增加 `bucket_floor`；`ObjectRoute` 构造函数增加
   `stripe_bucket_floor` 并实现 `ReserveStripeBuckets`（2.4 节）。
2. `SlotHandle::reset` 调用改为传 floor（`object_route.h` L300）。
3. `metadata::Namespace` 构造函数增加并透传 `stripe_bucket_floor`
   （`namespace.h` L44-L52）。
4. `MasterService`：新增成员 `metadata_stripe_bucket_floor_`、初始化、
   工厂透传、启动日志、floor>0 且 `!enable_multi_tenants_` 时预创建默认
   命名空间（2.4、2.5、2.7 节）。
5. `mooncake-common/include/environment_variables.h`
   `DistributedStorageEnvironmentVariables` 增加
   `MC_DEFINE_ENV_VAR(uint64_t, MOONCAKE_DFS_EXPECTED_KEY_COUNT);`
   （L143-L187 内）。
6. 测试。环境变量是进程级全局，所有设置它的用例必须用各测试文件内已有的
   `ScopedEnvVar`（`master_service_test.cpp` L68）做 RAII 隔离，作用域
   结束即恢复，避免泄漏到同进程的其他用例（特别是
   `master_service_test.cpp` L8198-L8200 的"首个写入前默认命名空间不存在"
   断言和 `master_service_tenant_iteration_test` 的租户遍历用例）：
   - `tests/object_test_helpers.h` `ObjectRouteTestPeer` 增加
     `StripeBucketFloor(route, idx)`，复用 `StripeBucketCount`
     （L63-L73）的加锁方式。
   - `tests/object_route_test.cpp` 新增：
     - 构造 floor=5000 后每片 `bucket_count() >= 5000`；
     - 64 片、floor 按 10000 个 key 计算，插入 10000 个均匀分布 key
       前后每片 `bucket_count()` 不变；
     - 预留片插入大量 key 到一条分片再全部删除，`bucket_count() >= floor`；
     - 现有 `AStripeGivesItsBucketsBackAsItsSlotsGo`（L539-L566）保持通过。
   - `tests/master_service_test.cpp` 新增：
     - `ScopedEnvVar` 设置为 `kDefaultStripeCount × 100` 后构造单租户
       `MasterService`，`MasterServiceTestPeer::MetadataStripeBucketFloor`
       为 160，默认命名空间已存在且每片 `bucket_count() >= 160`
       （预留超过 64 MiB 时 `GTEST_SKIP`）；
     - `ScopedEnvVar` 设置为非法字符串时 floor 为 0，默认命名空间不存在；
     - `ScopedEnvVar` 设置有效值且 `enable_multi_tenants = true` 时，
       默认命名空间**不**被预创建（`Lookup(Default) == nullptr`），
       避免触发 `TenantQuotaPolicy::OnNamespaceCreated` 的 account 创建。

### 阶段 3：ShardedKeyIndex

1. `ShardedKeyIndex::Shard` 增加 `bucket_floor`；新增 `Reserve`（2.6 节）。
   测试读取 floor 走 test peer，不另加生产访问器。
   同步扩展 `tests/immutable_bucket_allocator_test_peer.h`：`Shard::shrink_pending`
   与 `Shard::bucket_floor` 都是 `ShardedKeyIndex` 私有成员，peer 现有的
   `IndexCapacity` / `IndexShardCapacity`（L51-L66）只暴露桶数，需新增
   `IndexShardBucketFloor(allocator, key)` 与 `IndexShrinkPending(allocator, key)`
   两个访问器（加锁方式与 `IndexCapacity` 相同），供第 5 步的用例断言。
2. `ShrinkPending`、`EraseIfMatches` 调用改为传 floor
   （`immutable_bucket_allocator.h` L863、L930）；`RequestShrink` 触发
   条件改为 `bucket_count() > max(kShrinkMinBucketCount, shard.bucket_floor)`
   （L974-L979，2.3 节），消除预留后的后台空转。
3. `DistributedStorageConfig` 新增 `expected_key_count`；
   `FromEnvironment` 读取；`FormatStr` 输出。
4. `ImmutableBucketAllocator::Init` 调用 `Reserve`（配置 floor）并输出
   日志；`RecoverFromDisk` 在 winners 插入前调用 `Reserve`（恢复 floor）。
5. 测试（涉及环境变量的用例同样用文件内 `ScopedEnvVar`
   （`dfs_immutable_bucket_allocator_test.cpp` L50、
   `distributed_storage_config_test.cpp` L18）做 RAII 隔离）：
   - `tests/distributed_storage_config_test.cpp`：环境变量解析、默认 0、
     `FormatStr` 包含字段（沿用 L238-L243 的 `find` 断言方式）。
   - `tests/dfs_immutable_bucket_allocator_test.cpp` 新增（预留内存为
     `kShards × floor × 8` 字节，随编译期 N 放大；当预留超过 64 MiB 或
     恢复 key 数超过 5 万时用 `GTEST_SKIP` 跳过，避免 `--dfs-hash-count`
     32768/524288 变体下 OOM/超时）：
     - `ExpectedKeyCountReservesTheKeyIndexAtInit`：
       `config.expected_key_count = 100 × kShards`（floor 160），`Init` 后
       `IndexCapacity >= 160` 且 `IndexShardBucketFloor == IndexCapacity`；
       `Allocate`/`Free` 一个 key 后 `IndexShrinkPending` 为 false，
       `MaintainKeyIndex` 后桶数不变；
     - `ReservedShardKeepsItsFloorOnceItThinsOut`：
       `expected_key_count = 1000 × kShards`（floor 1190 > 1024）；用
       `IndexCapacity(alloc, key, 2048)` 把一个分片的 map 直接撑到 2357
       （与现有 `FreeDefersIndexRehashUntilMaintenance` 同手法，避免按
       floor×N 生成同分片 key），再 `Allocate`/`Free` 一个 key：
       `IndexShrinkPending` 为 true，`MaintainKeyIndex` 后
       `IndexCapacity >= 1190`、`< 2357`、等于 `IndexShardBucketFloor`，
       且不再置位 pending；
     - `RecoveryReservesTheKeyIndexForTheRecoveredKeys`：写入
       `20 × kShards` 个 key 并 sealing，重新 `Init` 后
       `IndexCapacity >= 47`（20 + 6×sqrt(20)）且等于 `IndexShardBucketFloor`；
     - 现有缩容测试（L4476-L4494）在 `expected_key_count=0` 下保持通过。

### 阶段 4：文档与收尾

1. `docs/source/deployment/mooncake-store-deployment-guide.md`：
   DFS 配置表（L1119-L1134）增加 `MOONCAKE_DFS_EXPECTED_KEY_COUNT` 一行；
   在 stripe count 段落（L1136-L1161）之后补充一节，给出公式、预算表和
   "每命名空间"的语义。
2. 回归集合：
   `ctest -R 'object_route_test|distributed_storage_config_test|dfs_immutable_bucket_allocator_test|master_service_test|master_service_tenant_iteration_test|tenant_quota_policy_test|eviction_index_test'`。
   其中 `master_service_tenant_iteration_test`、`tenant_quota_policy_test`
   兜住 2.5 节的多租户 quota 交互，`eviction_index_test` 兜住
   `ShrinkBucketsIfSparse` floor=0 的严格等价。
3. 按仓库 `CONTRIBUTING.md` 对改动文件执行 `pre-commit run --files ...`。

## 5. 验收标准

1. 默认配置（环境变量未设置）下，第 4 节回归集合全部通过；且
   - `master_service_test` 中"首个写入前默认命名空间不存在"的断言仍成立；
   - `ShrinkBucketsIfSparse` 在 floor=0 时对 `size < 512 && bucket_count > 1024`
     的容器缩到 `size×2`（`< 1024`），与改动前一致。
2. 设置 `MOONCAKE_DFS_EXPECTED_KEY_COUNT=T` 后（单租户）：
   - 启动日志出现 `stripe bucket floor` 与
     `reserved_bucket_bytes_per_namespace_approx`；
   - 向路由插入不超过 T 个均匀分布 key 的全过程中，每片
     `bucket_count()` 与启动后一致（测试 peer 前后快照对比）；
   - 任意删除、`MaintainKeyIndex` 后，每片 `bucket_count() >= floor`，且
     `bucket_count` 未超过 floor 的片不会置位 `shrink_pending`；
   - allocator 以恢复模式重启后，`IndexCapacity >=` 恢复 floor。
3. 多租户模式下设置该环境变量：默认命名空间不被预创建，
   `tenant_quota_policy_test` / `master_service_tenant_iteration_test` 通过，
   日志中不出现 "creating orphan quota state"。
4. master 启动后 RSS 增量与 `reserved_bucket_bytes` 预算同量级
   （允许 ±20%，受分配器与页粒度影响）。
5. 压测对比：以 2 亿（或等比缩小）key 灌入 master，开启预留后灌入期间
   路由读 p99 相比关闭预留有可见下降，且测试 peer 观察到的
   rehash 次数为 0。

## 6. 风险与应对

| 风险 | 影响 | 应对 |
|------|------|------|
| T 配置过大 | 启动期分配过多内存，极端时 `bad_alloc` 启动失败 | 日志先打印预算；fail-fast 不降级运行；运维按第 3 节估算 |
| 多租户下每命名空间都按 T 预留 | 内存按租户数倍增 | 文档明确 T 是每命名空间语义；多租户按规模缩小 T 或关闭 |
| 哈希分布偏差使个别片超过 6σ | 该片发生一次 rehash（翻倍），其余片不受影响 | 属于优雅降级；可在日志中记录 floor 与实际最大片大小便于调 T |
| 单租户预创建空默认命名空间影响遍历命名空间的路径（巡检、指标、HA 快照） | 指标或巡检行为变化 | 仅 floor>0 且 `!enable_multi_tenants_` 时预创建；`Namespace::Empty()` 要求无对象且无分组；以完整 `master_service_test` 回归 |
| 多租户下预创建会触发 `TenantQuotaPolicy::OnNamespaceCreated` 建 account，并在 `OnRestored` 时产生 orphan quota 警告 | quota 状态与日志噪音 | 已通过 `!enable_multi_tenants_` 条件规避；`tenant_quota_policy_test` / `master_service_tenant_iteration_test` 回归 |
| 多租户下每个租户（含默认租户）的首次写入承担预留 | 单次约 0.2~0.5 s | 已知限制，记录在部署文档；如需可后续扩展为后台预热 |
| 恢复 floor 以 `winners.size()` 为准，与配置 floor 不同 | 无，`Reserve` 取大者 | 两者都记录在日志中 |

## 7. 备选方案与放弃原因

| 方案 | 放弃原因 |
|------|----------|
| 仅调大 N | 单次停顿缩短，但总 rehash 工作量约 2T 不变，仍有数十万次停顿事件 |
| 调低 `max_load_factor` | 只改变触发阈值，仍会 rehash，且桶数组翻倍 |
| 换成开放寻址 / 并发哈希表 | 节点会移动，破坏 `KeySlot` 地址稳定与句柄语义，改动面过大 |
| 后台增量 rehash | libstdc++ 不支持，自研成本高 |
| 按恢复数量预留而不提供配置项 | 不能覆盖首次灌入和路由侧（HA 快照恢复）场景；作为补充保留在 allocator 恢复路径 |
