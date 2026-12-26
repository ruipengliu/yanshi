# 形式化规约（TLA+）

本目录沉淀了 `yanshi` 四个核心安全性协议的 TLA+ 规约及其 TLC 模型检验配置，用于显式陈述不变量边界并与仓库实现及确定性模拟互为印证：

| 规约文件 | TLC 配置 | 对应实现 | 核心不变量与时序属性 |
| --- | --- | --- | --- |
| [EventLogTombstone.tla](EventLogTombstone.tla) | [EventLogTombstone.cfg](EventLogTombstone.cfg) | `internal/kernel/eventlog`、`internal/kernel/lifecycle` | `TypeOK`、`ContiguousMonotonicSeq`、`NonResurrection` |
| [EffectLifecycle.tla](EffectLifecycle.tla) | [EffectLifecycle.cfg](EffectLifecycle.cfg) | `internal/kernel/effect`、`sdk/go/adapter/controlled_guard.go` | `TypeOK`、`SingleShotAtMostOnceExecution`、`ApprovalBindingSafety`、`MonotonicOutcomeConvergence`（`PROPERTY`） |
| [OutboxWatermark.tla](OutboxWatermark.tla) | [OutboxWatermark.cfg](OutboxWatermark.cfg) | `internal/kernel/outbox`、`internal/kernel/outbox/pgoutbox` | `TypeOK`、`GaplessOrExplicitCursorExpiry` |
| [SlotReshardFence.tla](SlotReshardFence.tla) | [SlotReshardFence.cfg](SlotReshardFence.cfg) | `internal/platform/pg/slot_fence.go`、`internal/platform/pg/reshard/reshard.go` | `TypeOK`、`NoLostCommittedWrites`、`NoDeletedRowResurrection`、`SingleOwnerAfterCutover` |

## 规约要点

- **`EventLogTombstone`**：建模多并发写入者（`Writers = {w1, w2}`）与并发 `MarkSessionTombstone`、`MarkEndUserTombstone`、`JanitorPurge`。`JanitorPurge` 不依赖全知 `~inFlightWrite[s]` 守卫，仅持有单事务级会话咨询锁；写入方在乐观序号追加后通过 `RecheckTombstone` 复查墓碑并撤回物理行，墓碑写入即刻使可见日志为空。
- **`EffectLifecycle`**：将派发与执行拆分为 `Approve`、`TamperAttempt`、`KernelStartDispatch`、`WorkerCrashAndEpochTakeover`、`AdapterOnlineCheckAndConsume`、`ReceiverExecuteWithJTILedger`、`NetworkDropReceipt`、`ReconcileRetry`、`CancelBeforeDispatch`、`RecordOutcome` 与 `ConflictingLateReceipt`。重投不硬编码 `UNCHANGED executions`，单次副作用上界由在线世代/投递号消费与接收方持久 `effect_id`/JTI 去重账本共同证明。
- **`OutboxWatermark`**：建模基于 `xid8` 与 `REPEATABLE READ` 快照下限的无间隙水位流、`StartPrune`/`FinishPrune` 清理与 `RotateEpoch` 世代轮换。模型将 `cursorXID` 上界修正为 `MaxXID + 1`（与排他 `xmin` 水位一致），并在 `.cfg` 中通过 `CONSTRAINT EpochBound` 约束有限检验状态空间。
- **`SlotReshardFence`** 覆盖普通写事务、在途租约、停写封存、暂存失败、提交后重试、路由加载滞后与源端回收。模型将目标数据、接管记录和世代视为一次提交。初始条件要求目标尚未服务所选槽位。SQL 行锁、内容比较和回滚另由真实双库回归测试验证。

## 本地模型检验

在仓库根目录运行 `scripts/check-specs.sh`，与 CI 使用相同的工具版本和校验摘要。离线运行时将 `TLA_JAR` 指向仓库外已下载的 1.8.0 版 `tla2tools.jar` 绝对路径。脚本将状态写入临时目录并在结束后清理。
