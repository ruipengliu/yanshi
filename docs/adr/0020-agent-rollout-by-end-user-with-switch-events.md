---
status: accepted
---

# AgentDef 灰度按 EndUser 分流，回滚以事件切换版本

版本分流和发布策略归 L1/L2。L0 记录所选版本、执行版本约束和可追溯的切换事件（[ADR-0073](0073-kernel-business-layering-and-interaction.md)）。

入口 A 在各定义目录用 `releases.yaml` 声明稳定版、灰度比例、白名单和撤回版本。[发布组件](../../internal/agent/release/)校验配置并按定义名与 EndUser 稳定分流。整组配置验证通过后才替换，失败保留上一组有效配置。

创建 Session 时固定 AgentDef 版本。撤回后，使用该版本的 Session 在下一次 Run 开始时切换至稳定版，切换记为 `AgentSwitched`。进行中的 Run 保留原来的上下文、调用和审批语义。

文件分发允许进程短时使用不同的分流配置，避免引入单独的管理接口。Session 中记录的版本仍可重放。若永久固定首次选择，故障版本会继续影响长期会话。

## Consequences

- 读取当前版本须使用 `State.Agent`，不能假定它与 `SessionCreated` 中的初始版本相同。
- 撤回版本的 AgentDef 文件须保留到其 Session 都已切换或结束。
- 发布配置随代码评审；改比例与回滚不需要重启，但需要把文件变更分发到各进程（如 ConfigMap）。

## 重审条件

（2026-11-19 补充）任一出现即重新评估：

- 需要多个进程即时一致地生效发布配置（例如紧急撤回不能等十秒级的重新加载）；
- 需要按 EndUser 以外的维度分流（业务线、地区、设备类型）；
- 需要业务方自助发布，而不是随代码评审。
