---
status: accepted
---

# 上下文压缩与精确恢复

2026-12-13 按 [ADR-0073](0073-kernel-business-layering-and-interaction.md) 整理。压缩服务于模型上下文。Run 状态和副作用以事件及受控证据为准，不能从摘要推断。

## 决定

- 选择、裁剪和摘要策略归 L1/L2。临时截断容易丢失早期目标，接管时重新摘要会让同一段历史产生不同输入，因此记录采纳的摘要和覆盖边界。压缩不删除原事件。
- 内置循环的 `ContextCompacted` 记录摘要与 `through_seq`。只允许持有当前 Attempt 的 Worker 提交，截断处必须已配齐调用与结果。见[归约约束](../../internal/session/state_apply.go)和[内置循环](../../internal/runtime/compact.go)。入口 A 的策略见[标准循环](../../internal/agent/stdloop/compact.go)。
- 精确恢复快照须无损。有损摘要须继承来源依赖与披露限制，原文删除、更正或同意撤回时立即封锁受影响的召回和披露，再级联清理。见 [ADR-0075](0075-source-bound-writes.md)。

## 重审条件

压缩评测回归，或长 Run 需要多级摘要、选择性压缩时，与 [ADR-0056](0056-replaceable-context-strategy-and-streaming-loops.md) 一并重审。
