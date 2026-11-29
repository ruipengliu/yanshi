---
status: accepted（2026-11-29 方向修订：见 ADR-0073）
---

# AgentDef 灰度按 EndUser 分流，回滚以事件切换版本

> **架构方向修订（2026-11-29，[ADR-0073](0073-kernel-business-layering-and-interaction.md)）**：
> - **继续有效**：在途执行不中途破坏性切换，版本变更可审计、可追溯。
> - **已修订（目标架构，新设计与后续演进以此为准）**：灰度分流策略（`releases.yaml`、按人群/比例/白名单分流与自助发布）归 **L2 / L1**；**L0 内核**不再托管业务发布配置与 `AgentDef` 分流，改为通过独立版本化的协议/业务状态/能力语义与信封 `biz_version` 染色支持在途任务固定旧版或在显式检查点迁移，未知强制约束 Fail-closed（[内核与业务线架构](../design/kernel-business-architecture.md) §4.2、§5）。
> - **当前代码基线**：现有内置循环仍按 `releases.yaml` 与 `AgentSwitched` 运行，待分阶段迁出至 L1/L2。

新 AgentDef 版本的发布状态（稳定版本、灰度版本与比例、撤回的版本）放在仓库文件 `agents/releases.yaml` 中，运行时定期重新加载。创建 Session 时按 `hash(Agent 名, EndUser)` 稳定分流，版本在 Session 中固定。撤回一个版本时，固定在它上面的 Session 在下一个 Run 开始时切换到稳定版本，切换记录为 `AgentSwitched` 事件，Session 当前使用的版本由日志投影得到。

我们没有选择数据库加管理接口：它能让多进程立即一致，但需要新增平台管理员身份；而版本在 Session 创建时固定，十秒级的配置不一致无害。也没有选择"Session 永远固定在原版本"：回滚时有问题的版本会继续服务已有会话直到它们结束，对长期存在的会话不可接受。切换只发生在 Run 之间，进行中的 Run 的上下文、调用与审批都基于原版本，不做中途切换。

## Consequences

- Session 的当前版本不再总是 SessionCreated 中的版本；读取版本须使用投影（`State.Agent()`）。
- 撤回版本的 AgentDef 文件须保留到其 Session 都已切换或结束。
- 发布配置随代码评审；改比例与回滚不需要重启，但需要把文件变更分发到各进程（如 ConfigMap）。

## 重审条件

（2026-11-19 补充）任一出现即重新评估：

- 需要多个进程即时一致地生效发布配置（例如紧急撤回不能等十秒级的重新加载）；
- 需要按 EndUser 以外的维度分流（业务线、地区、设备类型）；
- 需要业务方自助发布，而不是随代码评审。
