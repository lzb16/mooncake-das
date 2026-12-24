# CMX 读路径诊断（Linux，默认关闭）

目标：区分 DataOwner 竞争、窗口排空、SDK 提交和完成处理。代码不改变 FIFO、IO 深度、SDK 接口或重试策略。计时和日志可能改变调度，先验证开销。**不要用详细日志的吞吐替代原始基线。**

## 使用

在启动 Prefill 进程之前设置环境变量，确保所有 Rank 继承且 INFO 日志可见。开关首次访问后缓存，切换需要新进程。

```bash
export MOONCAKE_CMX_PERF_ENABLE=1
export MOONCAKE_CMX_PERF_LEVEL=1  # 2 额外输出每个 Chunk，可能很大
```

只有 ENABLE 精确为 `1` 才启用；启用后仅 LEVEL 精确为 `2` 时输出详细日志。关闭用 `unset MOONCAKE_CMX_PERF_ENABLE MOONCAKE_CMX_PERF_LEVEL`。不要打印 Key 或原始 SDK Handle。

在仓库根目录执行（Python 3.9+，仅标准库）：

```bash
python3 scripts/analyze_cmx_io_perf.py /path/to/03_prefill.log > cmx-summary.json
python3 scripts/test_analyze_cmx_io_perf.py
```

一次只分析同一节点、同一次启动的日志。先看 `malformed`、`failed_or_incomplete_batches`、`detail_mismatches`；缺记录或有失败时先查原日志。纯历史日志没有 `CMX_PERF_BATCH`，不能还原队列时间。C++ 测试加入已有 `cmx_object_storage_adapter_test` 目标，构建后用 `--gtest_filter=CmxIoPerfTest.*` 执行，并另跑完整 CMX 测试。

## 记录与口径

- `CMX_PERF_INIT`：进程内 Driver 编号、Owner TID、配置及生效深度、暂存字节、Poll 配置（微秒）。Driver 编号不是 Rank。`pid + driver + batch` 识别一次调用，详细记录再加 `index`。`caller/owner` 为 Linux TID。`trace + restore` 来自 L4，同一 trace 可多次分发，不能只按 trace 跨进程关联。
- `CMX_PERF_BATCH`：每次进入拆块的 Driver 调用一条，含 `fg/pf/put/unknown`。L4 同步调用使用线程局部作用域，跨到 DataOwner 时通过任务传递统计；未经过此 L4 入口的直接读取或上游另行切线程可能显示 unknown，不能算作前台。空请求、全部无效、未初始化等提前返回不产生批记录。`objects` 是 GetBatch 输入数，`requests` 是 Driver 输入数，`ops` 是已派发对象数；`attempts` 含 Busy 重试。`accepted/completed` 为成功提交和收割到匹配完成的次数，`errors` 为派发返回时对象错误数，不代表物理 IO 数。PUT 也记录，用于识别占用；copy 指标仅统计 GET 完成拷贝。
- 时间字段 `_ns` 均为纳秒。`adapter_ns` 为 GetBatch 构造请求（含编码），不包含在 `total_ns` 中。`total_ns` 从 Driver 参数筛选后、拆块前到返回前。`wait_ns` 从锁内入队标记到 Owner 进入任务，含少量任务封装耗时；`exec_ns` 是执行墙钟，`resume_ns` 从任务退出至调用方唤醒，`cpu_ns` 是执行线程 CPU 时间。`max_ahead` 不含正在执行的任务。
- `submit_ns/poll_ns/sleep_ns/copy_ns` 是执行区间内的子项；`busy_wait_ns` 是 Busy 后返回重试循环的等待（含 Poll 和 Sleep，异常提前返回不完整）；`tail_ns` 是完整 Chunk 从收割 90% 到最后完成的时间之和。存在嵌套，不能相加还原总时间。`empty` 指 SDK Poll 成功但返回 0 个完成。`area_ns` 是未收割逻辑操作数的时间积分；`low_ns` 是有后续块或本块尚未全部提交时，在途数小于有效深度一半的时长，含准备阶段，并不证明此时一定能提交。
- `CMX_PERF_CHUNK`：详细模式。`queued/start/end/submit_first/submit_last/first/half/p90/last` 为单调时钟纳秒时间点，非 UTC；完成里程碑是 Host 处理时间，未达到时为 0。`span` 含对象间对齐间隙，`more` 指还有后续块。详细日志在调用线程输出，会延迟重新入队。

## 如何选优化方案

1. **前台优先**：查看 `groups.fg:*` 的 wait 分位数和 Level 2 `owner_intervals` 的 `fg_wait_overlapping_ms.pf`。仅把同 PID、同 Driver 的前台等待与预取执行时间交集计入，不将所有前台等待归因于预取。`uncovered_ms` 是首末任务之间未观察到的区间，不等于 CPU 空闲。
2. **滑动窗口**：若 `avg_inflight=Σarea_ns/Σexec_ns` 远低于深度，结合 `low_ns`、`tail_ns`、Busy 和 `more` 检查是否有可补交的操作。`utilization=Σarea_ns/Σ(depth×exec_ns)`，不是硬件利用率。若主要是 Submit 或 Sleep 耗时，优先查接口调用或轮询。
3. **多实例**：若积压且深度利用率高，对照 `cpu_ns/exec_ns`、Owner 执行占比和 SDK 资源上限，先做固定总深度的多 Client 扩展性实验，不直接改默认实例数。

`groups` 按 Driver 请求类型与请求数（small < 771、771、large > 771）统计完整批次；`l4_read_ms` 单独按 L4 input_entries 统计，不能用两个分布的 P50 相减归因。初次验证建议固定 C033，交替测原版、开关关闭、Level 1，检查命中、字节、失败数和吞吐波动，再用 Level 2 排查队列。随后固定 SDK QP workers=4，单独比较上层预取 workers=1/2/4。
