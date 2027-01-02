# 形式化规约（TLA+）

本目录沉淀了 `yanshi` 五个核心安全性协议的 TLA+ 规约及其 TLC 模型检验配置，用于显式陈述不变量边界并与仓库实现及确定性模拟互为印证：

| 规约文件 | TLC 配置 | 对应实现 | 核心不变量与时序属性 |
| --- | --- | --- | --- |
| [EventLogTombstone.tla](EventLogTombstone.tla) | [EventLogTombstone.cfg](EventLogTombstone.cfg) | `internal/kernel/eventlog`、`internal/kernel/lifecycle` | `TypeOK`、`ContiguousMonotonicSeq`、`NonResurrection` |
| [EffectLifecycle.tla](EffectLifecycle.tla) | [EffectLifecycle.cfg](EffectLifecycle.cfg) | `internal/kernel/effect`、`sdk/go/adapter/controlled_guard.go` | `TypeOK`、`SingleShotAtMostOnceExecution`、`ApprovalBindingSafety`、`MonotonicOutcomeConvergence`（`PROPERTY`） |
| [OutboxWatermark.tla](OutboxWatermark.tla) | [OutboxWatermark.cfg](OutboxWatermark.cfg) | `internal/kernel/outbox`、`internal/kernel/outbox/pgoutbox` | `TypeOK`、`GaplessOrExplicitCursorExpiry` |
| [ExecutionBarrier.tla](ExecutionBarrier.tla) | [ExecutionBarrier.cfg](ExecutionBarrier.cfg) | `internal/kernel/core`、`internal/kernel/service`、`internal/kernel/runtime` | `TypeOK`、`FencedEpochCommit`、`BarrierSafety`、`IdempotentProposalReplay` |
| [SealedArchive.tla](SealedArchive.tla) | [SealedArchive.cfg](SealedArchive.cfg) | `internal/kernel/session/archive.go`、`spi/memstore/log_archive.go`、`internal/kernel/eventlog/pglog/archive.go`、`internal/kernel/janitor` | `TypeOK`、`LinearizableHistory`、`SnapshotAnchorInvariant`、`OutboxSafety`、`NonResurrection`、`NoUntrackedColdBlobs`、`ActiveBlobProtected`、`ContiguousActiveSegments` |

## 规约要点

- **`EventLogTombstone`**：建模多并发写入者（`Writers = {w1, w2}`）与并发 `MarkSessionTombstone`、`MarkEndUserTombstone`、`JanitorPurge`。`JanitorPurge` 不依赖全知 `~inFlightWrite[s]` 守卫，仅持有单事务级会话咨询锁；对应实现的 `SessionTx` 单 CTE 提交与独立写入后的 `RecheckTombstone` 复查墓碑并撤回物理行，墓碑写入即刻使可见日志为空。
- **`EffectLifecycle`**：将派发与执行拆分为 `Approve`、`TamperAttempt`、`KernelStartDispatch`、`WorkerCrashAndEpochTakeover`、`AdapterOnlineCheckAndConsume`、`ReceiverExecuteWithJTILedger`、`NetworkDropReceipt`、`ReconcileRetry`、`CancelBeforeDispatch`、`RequestCancelAfterDispatch`、`AcknowledgeCancel`、`RecordOutcome` 与 `ConflictingLateReceipt`。重投不硬编码 `UNCHANGED executions`，且显式建模派发后取消与在途已授权包的并发交错，单次副作用上界由在线 `exec_epoch`/投递号消费与接收方持久 `effect_id`/JTI 去重账本共同证明。
- **`OutboxWatermark`**：建模基于 `xid8` 与 `REPEATABLE READ` 快照下限的无间隙水位流、`StartPrune`/`FinishPrune` 清理与 `RotateEpoch` 世代轮换。模型将 `cursorXID` 上界修正为 `MaxXID + 1`（与排他 `xmin` 水位一致），并在 `.cfg` 中通过 `CONSTRAINT EpochBound` 约束有限检验状态空间。
- **`ExecutionBarrier`**：建模多 Worker 并发租约接管（`exec_epoch` 围栏）、内存决策草稿、外部控制面/非控制面事实并发插入、外部中断、三类 `CommitBarrier`（`STATE_ONLY`/`CONTROL`/`ALL`）与幂等 `proposal_id` 重放，并与 `internal/testkit/sim` 中的轨迹不变量校验一一对应。
- **`SealedArchive`**：建模不可变增量多段封存冷归档与持久化冷对象账本（`session_archive_objects` / `ArchiveObjectLedger`）：上传前先在会话咨询锁内检查墓碑并登记 `staging` 与段左端点 `segFrom`（`StageArchiveBlob`），提交时通过严格 `staging` 围栏、段连续性（`segFrom[n] = archivedSeq + 1`）与 Outbox 安全水位校验防止过期回收后的 ABA 竞态与空洞（`CommitArchiveAndPrune`），同时保留全部既有 `active` 不可变段（零旧段回读与重写）并保留单条锚点 `seq = N` 裁剪热前缀；后台对账通过 `FenceExpiredStaging` 与 `ReclaimObsoleteBlob` 回收崩溃孤儿，并发 `MarkTombstone`/`JanitorPurge` 围栏并清除全部已追踪对象，证明零无主孤儿（`NoUntrackedColdBlobs`）、活跃段绝不被误删（`ActiveBlobProtected`）、连续不交活跃段链（`ContiguousActiveSegments`）与防复活不变量。

## TLA+ 轨迹回放验证（Trace Validation）

除有限状态空间模型检验外，仓库在 [trace/](trace/) 与 `internal/testkit/traceval` 中实现了**5/5 真实内核执行轨迹回放验证**：

- `scripts/check-trace-specs.sh`（或 `make trace-validate`）运行真实 Go 内核与存储（内存 `spi/memstore` 与真实 PostgreSQL `pglog` / `pglifecycle` / `pgoutbox`、`service.Service`、`effect.Ledger`、`sdk/go/adapter.MemDeduper`），导出纯 TLA+ 轨迹数据模块，并由固定摘要的 TLC 将每一步实际后置状态逐一对照未修改的 5 个基础规约核验：
  - [SealedArchiveTrace.tla](trace/SealedArchiveTrace.tla) → `SealedArchive.tla`
  - [ExecutionBarrierTrace.tla](trace/ExecutionBarrierTrace.tla) → `ExecutionBarrier.tla`
  - [EffectLifecycleTrace.tla](trace/EffectLifecycleTrace.tla) → `EffectLifecycle.tla`
  - [EventLogTombstoneTrace.tla](trace/EventLogTombstoneTrace.tla) → `EventLogTombstone.tla`（含 `memstore` 与 PostgreSQL 轨迹等价校验）
  - [OutboxWatermarkTrace.tla](trace/OutboxWatermarkTrace.tla) → `OutboxWatermark.tla`（真实 PostgreSQL MVCC `pg_snapshot_xmin` 乱序提交、+73h 清理过期 `ErrExpired` 与世代轮换 `ErrEpoch`）
- 脚本末尾包含 5/5 负向篡改自检：故意破坏 `SealedArchiveTrace`、`EventLogTombstoneTrace`、`OutboxWatermarkTrace`、`EffectLifecycleTrace` 与 `ExecutionBarrierTrace` 的轨迹后置状态（并经 `cmp -s` 确认变异生效）并断言 TLC 必报错拒绝，确保回放校验器非空转。

## 本地模型检验

在仓库根目录运行 `scripts/check-specs.sh`，与 CI 使用相同的工具版本和校验摘要。工具固定在 [TLA+ 官方扩展的指定提交](https://github.com/tlaplus/vscode-tlaplus/blob/96ad1f0b73619c56909928f4e1c2d7437060b8b3/tools/tla2tools.jar)。离线运行时将 `TLA_JAR` 指向这份文件的绝对路径。脚本在临时目录内校验 SHA-256 并运行模型，任何摘要差异都会中止运行。
