# 形式化规约（TLA+）

本目录沉淀了 `yanshi` 四个核心安全性协议的 TLA+ 规约及其 TLC 模型检验配置，用于显式陈述不变量边界并与仓库实现及确定性模拟互为印证：

| 规约文件 | TLC 配置 | 对应实现 | 核心不变量与时序属性 |
| --- | --- | --- | --- |
| [EventLogTombstone.tla](EventLogTombstone.tla) | [EventLogTombstone.cfg](EventLogTombstone.cfg) | `internal/kernel/eventlog`、`internal/kernel/lifecycle` | `TypeOK`、`ContiguousMonotonicSeq`、`NonResurrection` |
| [EffectLifecycle.tla](EffectLifecycle.tla) | [EffectLifecycle.cfg](EffectLifecycle.cfg) | `internal/kernel/effect`、`sdk/go/adapter/controlled_guard.go` | `TypeOK`、`SingleShotAtMostOnceExecution`、`ApprovalBindingSafety`、`MonotonicOutcomeConvergence`（`PROPERTY`） |
| [OutboxWatermark.tla](OutboxWatermark.tla) | [OutboxWatermark.cfg](OutboxWatermark.cfg) | `internal/kernel/outbox`、`internal/kernel/outbox/pgoutbox` | `TypeOK`、`GaplessOrExplicitCursorExpiry` |
| [SlotReshardFence.tla](SlotReshardFence.tla) | [SlotReshardFence.cfg](SlotReshardFence.cfg) | `internal/platform/pg/slot_fence.go`、`internal/platform/pg/reshard/ownership.go` | `TypeOK`、`NoLostCommittedWrites`、`NoDeletedRowResurrection`、`SingleOwnerAfterCutover`、`NoPartialVisibility` |

## 规约要点

- **`EventLogTombstone`**：建模多并发写入者（`Writers = {w1, w2}`）与并发 `MarkSessionTombstone`、`MarkEndUserTombstone`、`JanitorPurge`。`JanitorPurge` 不依赖全知 `~inFlightWrite[s]` 守卫，仅持有单事务级会话咨询锁；对应实现的 `SessionTx` 单 CTE 提交与独立写入后的 `RecheckTombstone` 复查墓碑并撤回物理行，墓碑写入即刻使可见日志为空。
- **`EffectLifecycle`**：将派发与执行拆分为 `Approve`、`TamperAttempt`、`KernelStartDispatch`、`WorkerCrashAndEpochTakeover`、`AdapterOnlineCheckAndConsume`、`ReceiverExecuteWithJTILedger`、`NetworkDropReceipt`、`ReconcileRetry`、`CancelBeforeDispatch`、`RecordOutcome` 与 `ConflictingLateReceipt`。重投不硬编码 `UNCHANGED executions`，单次副作用上界由在线 `exec_epoch`/投递号消费与接收方持久 `effect_id`/JTI 去重账本共同证明。
- **`OutboxWatermark`**：建模基于 `xid8` 与 `REPEATABLE READ` 快照下限的无间隙水位流、`StartPrune`/`FinishPrune` 清理与 `RotateEpoch` 世代轮换。模型将 `cursorXID` 上界修正为 `MaxXID + 1`（与排他 `xmin` 水位一致），并在 `.cfg` 中通过 `CONSTRAINT EpochBound` 约束有限检验状态空间。
- **`SlotReshardFence`**：模拟两阶段槽位交接（`active -> draining -> fenced`）。排空期（`draining`）禁止新建会话（`src[k] = 0`，对应 `events.seq = 1`）与新增租约，允许在途键收尾更新与租约归还，且支持超时回滚 `AbortDrain` 恢复 `active`。迁移时等待事务和租约，先在目标事务内暂存数据，再持久封写源库（`fenced`），最后提交目标库。模型允许任一提交边界中断、从双端封写状态重试以及服务路由延迟刷新。逐行比对、错库重试、反向迁移与数据库锁超时由 [双库测试](../../internal/platform/pg/reshard/handoff_test.go) 验证。

## 本地模型检验

在仓库根目录运行 `scripts/check-specs.sh`，与 CI 使用相同的工具版本和校验摘要。工具固定在 [TLA+ 官方扩展的指定提交](https://github.com/tlaplus/vscode-tlaplus/blob/96ad1f0b73619c56909928f4e1c2d7437060b8b3/tools/tla2tools.jar)。离线运行时将 `TLA_JAR` 指向这份文件的绝对路径。脚本在临时目录内校验 SHA-256 并运行模型，任何摘要差异都会中止运行。
