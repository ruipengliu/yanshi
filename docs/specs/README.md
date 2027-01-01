# 形式化规约（TLA+）

本目录沉淀了 `yanshi` 五个核心安全性协议的 TLA+ 规约及其 TLC 模型检验配置，用于显式陈述不变量边界并与仓库实现及确定性模拟互为印证：

| 规约文件 | TLC 配置 | 对应实现 | 核心不变量与时序属性 |
| --- | --- | --- | --- |
| [EventLogTombstone.tla](EventLogTombstone.tla) | [EventLogTombstone.cfg](EventLogTombstone.cfg) | `internal/kernel/eventlog`、`internal/kernel/lifecycle` | `TypeOK`、`ContiguousMonotonicSeq`、`NonResurrection` |
| [EffectLifecycle.tla](EffectLifecycle.tla) | [EffectLifecycle.cfg](EffectLifecycle.cfg) | `internal/kernel/effect`、`sdk/go/adapter/controlled_guard.go` | `TypeOK`、`SingleShotAtMostOnceExecution`、`ApprovalBindingSafety`、`MonotonicOutcomeConvergence`（`PROPERTY`） |
| [OutboxWatermark.tla](OutboxWatermark.tla) | [OutboxWatermark.cfg](OutboxWatermark.cfg) | `internal/kernel/outbox`、`internal/kernel/outbox/pgoutbox` | `TypeOK`、`GaplessOrExplicitCursorExpiry` |
| [ExecutionBarrier.tla](ExecutionBarrier.tla) | [ExecutionBarrier.cfg](ExecutionBarrier.cfg) | `internal/kernel/transition`、`internal/kernel/service`、`internal/kernel/runtime` | `TypeOK`、`FencedEpochCommit`、`BarrierSafety`、`IdempotentProposalReplay` |
| [SealedArchive.tla](SealedArchive.tla) | [SealedArchive.cfg](SealedArchive.cfg) | `internal/kernel/session/archive.go`、`internal/kernel/eventlog/pglog/archive.go`、`internal/kernel/janitor` | `TypeOK`、`LinearizableHistory`、`SnapshotAnchorInvariant`、`OutboxSafety`、`NonResurrection` |

## 规约要点

- **`EventLogTombstone`**：建模多并发写入者（`Writers = {w1, w2}`）与并发 `MarkSessionTombstone`、`MarkEndUserTombstone`、`JanitorPurge`。`JanitorPurge` 不依赖全知 `~inFlightWrite[s]` 守卫，仅持有单事务级会话咨询锁；对应实现的 `SessionTx` 单 CTE 提交与独立写入后的 `RecheckTombstone` 复查墓碑并撤回物理行，墓碑写入即刻使可见日志为空。
- **`EffectLifecycle`**：将派发与执行拆分为 `Approve`、`TamperAttempt`、`KernelStartDispatch`、`WorkerCrashAndEpochTakeover`、`AdapterOnlineCheckAndConsume`、`ReceiverExecuteWithJTILedger`、`NetworkDropReceipt`、`ReconcileRetry`、`CancelBeforeDispatch`、`RequestCancelAfterDispatch`、`AcknowledgeCancel`、`RecordOutcome` 与 `ConflictingLateReceipt`。重投不硬编码 `UNCHANGED executions`，且显式建模派发后取消与在途已授权包的并发交错，单次副作用上界由在线 `exec_epoch`/投递号消费与接收方持久 `effect_id`/JTI 去重账本共同证明。
- **`OutboxWatermark`**：建模基于 `xid8` 与 `REPEATABLE READ` 快照下限的无间隙水位流、`StartPrune`/`FinishPrune` 清理与 `RotateEpoch` 世代轮换。模型将 `cursorXID` 上界修正为 `MaxXID + 1`（与排他 `xmin` 水位一致），并在 `.cfg` 中通过 `CONSTRAINT EpochBound` 约束有限检验状态空间。
- **`ExecutionBarrier`**：建模多 Worker 并发租约接管（`exec_epoch` 围栏）、内存决策草稿、外部控制面/非控制面事实并发插入、外部中断、三类 `CommitBarrier`（`STATE_ONLY`/`CONTROL`/`ALL`）与幂等 `proposal_id` 重放，并与 `internal/testkit/sim` 中的轨迹不变量校验一一对应。
- **`SealedArchive`**：建模封存冷归档（调用方先满足安全水位前置条件、上传冷段并回读校验 SHA-256，再在会话咨询锁事务内核验墓碑、写入锚点快照并执行保留单条锚点 `seq = N` 的热前缀裁剪）与并发 `MarkTombstone`/`AbortArchive`/`JanitorPurge` 的交错。模型如实保留崩溃可能遗留未引用孤儿冷对象（需对象存储生命周期策略回收），同时证明冷热拼接线性历史、热路径零冷读锚点不变量、Outbox 安全水位前置约束与防复活不变量。

## 本地模型检验

在仓库根目录运行 `scripts/check-specs.sh`，与 CI 使用相同的工具版本和校验摘要。工具固定在 [TLA+ 官方扩展的指定提交](https://github.com/tlaplus/vscode-tlaplus/blob/96ad1f0b73619c56909928f4e1c2d7437060b8b3/tools/tla2tools.jar)。离线运行时将 `TLA_JAR` 指向这份文件的绝对路径。脚本在临时目录内校验 SHA-256 并运行模型，任何摘要差异都会中止运行。
