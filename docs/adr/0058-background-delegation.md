---
status: accepted
---

# 委托在宽限期后转入后台

2026-12-13 整理。长任务不应阻塞整段对话。L1/L2 决定协作方式、宽限期及提示文案，L0 守住持久等待、权限交集、树级预算和至多一次结算。下列策略用于内置循环。

## 决定

1. **仅父侧委托可转后台。** 子 Session 中的设备调用继续等待，避免子 Run 结束后设备结果失去归属。[ADR-0035](0035-background-calls-for-offline-devices.md)

2. **按时间触发，默认 60 秒，按目标 AgentDef 配置。** 委托调用派发后，子 Run 超过目标 AgentDef 的 `delegation.background_after` 仍无结果时，Worker 写入带 `ToolResult.backgrounded` 的占位结果（"已交给 <agent>，结果稍后单独报告，不要重复委托"），父 Run 照常继续。评测中多数委托在 20–35 秒内完成，留在原 Run 中，模型不必分两轮回答；不写取默认，负数关闭（父 Run 一直等到截止时间，即现行行为；与设备调用的宽限期相同的约定，`0` 在 YAML 中与"不写"无法区分）。不让模型以参数决定：那是多一个模型判断，准确率要另做评测，也不随子 Run 的实际时长调整。
3. **结果作为输入送达，复用 `BackgroundResult`。** 子 Session 的委托 Run 结束时，`Delegator.Report` 看父 Session 的投影：调用仍在 Run 中等待，照旧直接写结果；已转后台、尚未了结，写一条唯一内容块是 `BackgroundResult` 的输入，并入活跃 Run 或开启新 Run（ADR-0035 第 3 条：不做准入、不在入口检查配额，Worker 调用模型前检查）。工件按 ADR-0055 交回。先把副本复制进父 Session，`ArtifactCopied` 与这条输入在同一个决策中写入，文字改写为副本 ID，副本作为媒体块附上。来源推导与现行委托结果相同。
4. **截止、取消与上限。**
   - **截止不延长**：仍是 `delegation.timeout`，从派发起算；ADR-0035 的 24 小时后台时限不适用于委托。到期时中断子 Run，写 `reason = timeout` 的 `BackgroundResult`。
   - **取消**：用户的 `CancelBackground` 中断子 Run（级联），写 `BackgroundCancelled`。中断父 Run 不影响已转后台的委托（与 ADR-0035 相同）；关闭或删除父 Session 照旧级联。
   - **上限**：`delegation.max_fanout`按 **Session** 计数，包括已转后台、尚未了结的委托，防止模型跨轮堆积子任务。
5. **审批与提问照旧路由到用户。** 后台期间子 Session 中的审批与 `ask_user` 与现在相同，客户端照常展示；子 Run 的能力仍是与每个祖先白名单的交集。

## 必须验证

- 模拟测试：慢于宽限期的子 Run 走后台路径，并注入崩溃；不变量"每个后台委托至多了结一次（结果、到期、取消三者之一）""已了结的子 Session 不再回报""删除父 Session 级联到子 Session"；工件交接的不变量覆盖后台路径；覆盖统计 `BackgroundDelegations`、`BackgroundDelegationResults`。
- e2e：一个后台委托的端到端用例。
- 评测：`delegate-background-report`（专员较慢，用户在其间闲聊，之后的回复引用结果），基线随代码提交。

## Considered Options

- **由模型以参数 `background: true` 决定**：见第 2 条。
- **子 Session 内的设备调用也转后台**：见第 1 条，迟到的结果没有归属。
- **后台委托沿用 24 小时时限**：委托的截止由目标 AgentDef 声明，转后台只改变父 Run 是否等待，不改变子任务的预算。

## 重审条件

- 需要子 Session 中的设备调用也转后台；
- 需要模型或用户显式选择前台/后台；
- 后台委托的数量或时长在线上成为配额或成本的主要来源。
