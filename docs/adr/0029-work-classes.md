---
status: accepted
---

# 工作队列按类别认领：业务线与优先级

同一条队列需要同时支持低延迟问答与小时级的长 Run。L0 按业务线和优先级认领工作。优先级依据已完成的工作判定，避免积压时把等待过久的新任务集体降级。扩展其他循环时，使用显式优先级或可验证的消耗信息，不要求业务复制标准循环的事件结构（ADR-0073）。

## 分类与认领

- 入队带 `workqueue.Class`。Worker 池可限定业务线与最低优先级。每个队列在可认领范围内先按优先级，再按入队顺序选取。跨片认领的公平性见 [ADR-0051](0051-shard-slots-and-id-location.md)。
- 标准循环通过 `session.State.WorkClass` 汇总模型回合、压缩次数和输出 token。长任务阈值及三档顺序以 [`workqueue.Classify`](../../internal/kernel/workqueue/workqueue.go) 为准。短任务为 `Interactive`，长任务通常为 `Background`。
- 审批或回答后，长任务取得一次不可叠加的恢复名额，以 `Resumed` 优先于普通后台工作。下一个 `AttemptStarted` 消费该名额。租约归还时不能用过期的后台分类覆盖刚收到的恢复名额。交互专用 Worker 仍只认领 `Interactive`。
- 沙箱队列沿用派发时的 Session 类别，Janitor 使用后台类别。业务线专用池可以隔离资源，无需每次认领都汇总各业务线的在租数量。

## 移交与准入

- 交互 Worker 在两步之间以 `handoff` 挂起长任务、归还租约，由通用 Worker 恢复。移交不计入无进展接管次数，客户端无需提示用户处理。优雅停机时停止认领，允许当前步骤在 `-drain-timeout` 内完成后移交。
- `-admission-max-wait` 默认关闭。启用后，若某业务线最老的可认领交互工作超过等待阈值，则拒绝新 Run，低于恢复阈值后再开放。HTTP 返回 503 和 `Retry-After`，Connection 返回 `unavailable` 和 `retry_at`。插话、同一输入 ID 的重试、中断、审批和回答仍可推进。阈值按 `yanshi_queue_wait_seconds` 实测分布设定。

## 重审条件

（2026-11-14 补充）任一出现即重新评估：

- 认领类别多到需要动态权重或公平调度，静态的业务线与优先级不够用；
- 长任务的判定阈值（`LongRunTurns` 等）在压测或线上被观察到误判，交互工作被长任务挤占；
- Submit 准入的拒绝率在压测或线上成为用户可感知的问题。
