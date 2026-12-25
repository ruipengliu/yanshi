# 形式化规约（TLA+）

本目录沉淀了 `yanshi` 三个核心安全性协议的精简 TLA+ 规约，用于显式陈述不变量边界并与仓库实现及确定性模拟互为印证：

| 规约文件 | 对应实现 | 核心不变量 |
| --- | --- | --- |
| [EventLogTombstone.tla](EventLogTombstone.tla) | `internal/kernel/eventlog`、`internal/kernel/lifecycle` | `ContiguousMonotonicSeq`、`NonResurrection` |
| [EffectLifecycle.tla](EffectLifecycle.tla) | `internal/kernel/effect`、`sdk/go/adapter/controlled_guard.go` | `SingleShotAtMostOnceExecution`、`ApprovalBindingSafety`、`MonotonicOutcomeConvergence` |
| [OutboxWatermark.tla](OutboxWatermark.tla) | `internal/kernel/outbox`、`internal/kernel/outbox/pgoutbox` | `GaplessOrExplicitCursorExpiry` |

## 本地模型检验

安装 TLA+ 工具箱或 `tla2tools.jar` 后，可对各模块配合小规模常量（如 `MaxSeq = 3`、`Sessions = {s1, s2}`、`MaxDeliveries = 2`、`MaxXID = 3`）运行 TLC 校验不变量与时序属性。
