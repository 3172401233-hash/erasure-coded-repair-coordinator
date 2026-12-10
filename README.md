# erasure-coded-repair-coordinator

纠删码存储在 **scrub、磁盘替换、故障域重平衡** 并发时的修复协调内核。项目使用 Python 标准库实现确定性内存模拟，不访问真实磁盘、网络或生产元数据；重点验证代次围栏、校验前置发布、故障域安全余量、维护窗口、I/O 预算、吞吐 SLO 和有界内存。

## 要解决的事故

同一条带的多个分片可能同时被 scrub、换盘和重平衡任务重建。旧控制器存在三个致命问题：

1. 尚未完成校验的候选分片被计入可用冗余；
2. 同一 `(stripe, shard)` 的重复修复可能产生多个发布代次；
3. 第二次故障后仍按虚假冗余回收最后一份可重建引用。

本实现把“候选分片”和“已提交权威引用”严格分开，并在发布、回收、调度三个位置设置安全闸门。

## 核心不变量

- **单一代次所有者**：每个 `(stripe_id, shard_index)` 同一时间只有一个 active `RepairGeneration`；重复请求合并到该代次并累加计数，不创建新状态。
- **校验后才能发布**：候选分片先进入 `PENDING_VERIFICATION`；校验失败即终止并清理候选；只有 `VERIFIED` 代次可以通过 CAS 发布新的 `ShardRef`。
- **旧引用延迟替换**：发布成功前，读取和冗余统计只使用旧的 committed reference；发布时才原子切换，并把旧引用保留为 `previous` 供回收闸门检查。
- **目标位置预留**：活动代次按 `(stripe_id, target_disk_id)` 预留目标盘，防止不同分片的并发修复同时写入同一目标盘；代次进入终态后释放预留，发布成功后由 committed reference 的放置唯一性约束接管。
- **候选不计冗余**：`SafetyAssessment` 只统计状态健康、校验已发布、所在磁盘在线的权威分片；pending/verified-but-unpublished candidate 均不计入 `usable_count`。
- **额外故障安全**：安全评估不仅要求当前有效分片数 `>= k`，还枚举下一次单盘或单故障域失效后的最小幸存数；回收和发布默认要求 `worst_case_survivors >= k`。
- **回收闸门**：任何 reclaim 都先假设删除目标引用，再检查可重建性和一次额外故障余量；不满足时返回 `ReclaimResult(allowed=False)`，不删除引用。
- **源引用租约**：修复代次同时保存逻辑源分片索引和创建时的引用 ID；调度器按逻辑索引解析当前已发布源引用，回收闸门会阻止删除仍被活动修复引用的旧源，避免并发迁移或换盘使重建源悬空。
- **维护窗口**：`MaintenanceWindow` 提供硬截止时间；调度器/Runner 可在超时处抛出 `MaintenanceWindowExceeded`。内置事故在 7 个虚拟秒内完成，截止时间为 45 秒。
- **固定后台 I/O 预算**：`FixedTickBudget` 每个 tick 重置固定字节额度，调度器按安全优先级分配；任何 tick 的后台 I/O 都不会超过预算。
- **正常吞吐保障**：`ForegroundWorkload` 使用确定性共享容量模型；后台预算默认不超过基线的 30%，内置场景聚合吞吐比约 0.94，最差单 tick 约 0.765，均高于 0.70。
- **内存有界**：active repair map 的键是有限条带分片；重复请求只增加标量计数。事件日志使用 `deque(maxlen=...)`，终态代次注册表只保留最近 N 条；候选在终态后释放。

## 目录

- `erasure_repair_coordinator/models.py` — 枚举、领域对象、配置、指标、确定性 checksum。
- `erasure_repair_coordinator/topology.py` — 故障域、磁盘和故障注入。
- `erasure_repair_coordinator/safety.py` — 只计权威分片的冗余/最坏故障评估和回收闸门。
- `erasure_repair_coordinator/budget.py` — 固定 I/O tick 预算、维护窗口、前台吞吐模型。
- `erasure_repair_coordinator/coordinator.py` — 线程安全代次状态机、请求合并、校验、CAS 发布、回收。
- `erasure_repair_coordinator/scheduler.py` — 安全优先级、预算分块、源流限制和自动收敛 Runner。
- `erasure_repair_coordinator/scenario.py` — 复现题述并发事故的端到端场景和报告。
- `tests/` — 协议、安全、混沌场景、预算性能和内存边界测试。

## 快速运行

```bash
bash run_checks.sh
```

或单独运行：

```bash
python3 -m compileall -q erasure_repair_coordinator tests
python3 -m unittest discover -s tests -p 'test_*.py' -v
python3 -m erasure_repair_coordinator demo
python3 -m erasure_repair_coordinator json
python3 -m erasure_repair_coordinator report
```

项目仅依赖 Python 标准库，支持 Python 3.10+。

## 编程接口示例

```python
from erasure_repair_coordinator import (
    CoordinatorConfig,
    RepairCoordinator,
    RepairDemand,
    RepairKind,
    StripeSpec,
    checksum_for,
)
from erasure_repair_coordinator.topology import ClusterTopology

topology = ClusterTopology()
# 添加 FaultDomain 和 Disk 后构造 StripeSpec 与 Location 放置表。
coordinator = RepairCoordinator(CoordinatorConfig(), topology)
coordinator.bootstrap_stripe(spec, placements)

generation = coordinator.request_repair(
    RepairDemand(
        stripe_id="stripe-1",
        shard_index=0,
        kind=RepairKind.DISK_REPLACEMENT,
        target=Location(domain_id="fd-0", disk_id="disk-0-new"),
    )
)

coordinator.advance_io(generation.generation_id, generation.io_cost_bytes)
coordinator.submit_candidate(
    generation.generation_id,
    checksum=generation.expected_checksum,
)
coordinator.verify_candidate(generation.generation_id)
reference = coordinator.publish_generation(generation.generation_id)
```

生产化时，`submit_candidate` 的 checksum 应替换为真实分片摘要、长度和 Reed-Solomon/端到端校验结果；`advance_io` 应接入真实 worker 的字节进度，`FixedTickBudget` 应替换为存储调度器的令牌桶或 cgroup I/O 配额。协调器的代次、CAS、安全闸门和有界状态协议可以直接保留。

## 内置混沌场景

`run_incident()` 使用 `k=4, m=4`、8 个初始隔离分片位置和额外重平衡域：

1. 1 秒时 scrub 发现 shard 1 损坏，disk-0 故障并接入 replacement disk；
2. 同时为 shard 0、1、2 创建三类修复/迁移代次，并用 300 次重复请求验证合并；
3. 三个候选均停在待校验状态时，disk-4 故障；
4. 安全统计仍有 5 个权威可用分片，而错误地把 3 个候选计入会得到 8；
5. 控制器尝试提前回收 shard 2 的当前引用，被安全闸门阻止；
6. disk-6 再故障，权威可用数恰好为 `k=4`，对象仍可重建；
7. 为 shard 4、6 追加修复，5 个候选全部先校验、再按安全优先级发布；
8. 最后回收 5 个过期引用，最终 8/8 分片可用且满足一次额外故障余量。

测试 `tests/test_safety_and_scenario.py` 对该序列的所有关键结果做了断言。
