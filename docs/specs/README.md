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
- **`SlotReshardFence`**：建模在线迁槽六阶段协议（`PreCopy -> SourceDBSlotFence -> DrainActiveLeases -> DeltaUpsertAndDeleteSync -> AtomicLocatorSwap -> PurgeSource`），涵盖并发写入/删除、源分片在途租约滞后提交、增量阶段的 upsert 与删除同步、原子路由切换及切流后源分片持续围栏。

## 本地模型检验

请勿将 `tla2tools.jar` 下载或存放到仓库目录内；建议仅下载到 `/tmp/tla2tools.jar`，并在 `docs/specs` 目录下运行以下命令（建议附带 `-metadir` 将 TLC 状态目录写入 `/tmp`，避免污染工作区）：

```bash
curl -fsSL -L -o /tmp/tla2tools.jar https://github.com/tlaplus/tlaplus/releases/latest/download/tla2tools.jar

cd docs/specs
/usr/bin/java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -metadir /tmp/tlc-eventlog -config EventLogTombstone.cfg EventLogTombstone.tla
/usr/bin/java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -metadir /tmp/tlc-effect -config EffectLifecycle.cfg EffectLifecycle.tla
/usr/bin/java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -metadir /tmp/tlc-outbox -config OutboxWatermark.cfg OutboxWatermark.tla
/usr/bin/java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -metadir /tmp/tlc-reshard -config SlotReshardFence.cfg SlotReshardFence.tla
```

也可直接省略 `-metadir` 参数使用：

```bash
/usr/bin/java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -config EventLogTombstone.cfg EventLogTombstone.tla
/usr/bin/java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -config EffectLifecycle.cfg EffectLifecycle.tla
/usr/bin/java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -config OutboxWatermark.cfg OutboxWatermark.tla
/usr/bin/java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC -config SlotReshardFence.cfg SlotReshardFence.tla
```
