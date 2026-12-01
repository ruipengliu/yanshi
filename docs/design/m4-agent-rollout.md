# M4 AgentDef 灰度发布

> 状态：已实现（当前代码基线）· **目标架构演进方向见 [内核与业务线架构](./kernel-business-architecture.md) 与 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)（2026-11-29）** · 依赖：章程原则 10、M4 评测（ADR-0018）· ADR-0020
>
> **架构方向调整（2026-11-29，以 ADR-0073 为准）**：下文内核热加载 `releases.yaml`、按 EndUser 分流 `AgentDef`/`Oneshot` 并写 `AgentSwitched` 属**迁移前代码基线**；按新架构，灰度分流策略、版本选择与发布门槛（`make eval`）归 **L2 / L1**，L0 仅负责独立版本化的协议/业务状态/能力语义校验（未知强制约束 Fail-closed）、`biz_version` 染色与在途执行固定旧版/显式迁移原语。

## 1. 目标

新的 AgentDef 版本（换模型、改提示词、改能力或上下文策略）先通过评测，再按比例分给一部分 EndUser，比较效果后全量或回滚。回滚不需要重启。

不做：同一 Session 内的 A/B（一个 Session 只用一个版本）；按业务线配置不同的发布（AgentDef 文件本身不分业务线；哪些业务线可以使用它，由业务线配置的 `agents.allow` 声明，ADR-0060）；自动按指标回滚（先人工判断）。

## 2. 发布配置

每个 AgentDef 文件定义一个 (name, version)，随部署上线。发布配置放在定义所在目录的 `releases.yaml`，如内核的 `agents/releases.yaml`。业务线也在自己的 AgentDef 目录维护发布配置。

```yaml
assistant:
  stable: "1"                  # 默认版本
  canary:                      # 可选：灰度版本
    version: "2"
    percent: 10                # 分给 10% 的 EndUser
    end_users: [qa-zhang]      # 白名单：内部测试人员总是进入灰度
  withdrawn: ["2-rc1"]         # 撤回的版本（回滚）
```

- 没有出现在 `releases.yaml` 中的 Agent 沿用原规则：默认版本为最后加载的版本。
- 发布条目只能引用同一目录的定义及其已加载版本。`stable` 与 `canary.version` 必须是未撤回的版本。
- `serve` 每 10 秒检查各目录的发布配置。读取与校验全部成功后一次性替换合并结果。校验失败或多目录部署中读取失败时，保留上一版并记录日志与指标 `yanshi_release_reload_errors_total`。在目录仍可读取时，移除其中的配置文件会恢复该目录下定义的默认选择。各进程独立加载，最多约 10 秒不一致；版本在 Session 创建时固定，这种不一致只影响那 10 秒内新建的 Session 分到哪个版本。

## 3. 分流

创建 Session 时未指定版本：

1. EndUser 在 `canary.end_users` 中 → 灰度版本；
2. `fnv64a(agent 名 + EndUser) mod 10000 < percent × 100` → 灰度版本；
3. 否则 → 稳定版本。

按 EndUser 稳定分流：同一用户的新 Session 总在同一版本；比例调大时，已在灰度中的用户仍在灰度中（散列值不变，阈值变大）。散列包含 Agent 名，不同 Agent 的灰度人群互不相关。

指定版本创建（`agent_version`）仍然允许，用于业务线自己的测试；撤回的版本不能指定（400）。

## 4. 回滚：撤回版本

把版本加入 `withdrawn` 即回滚：

- 新 Session 不再分到它；
- 已固定在它上面的 Session，在**下一个 Run 开始时**切换到当前的稳定版本：Service.Submit 新建 Run 时，与 RunRequested 在同一次提交中写入 `AgentSwitched{from, to, reason: "withdrawn"}`；
- 进行中的 Run 不受影响（插话不触发切换），它的上下文、调用与审批都基于原版本，中途切换会破坏一致性。

`AgentSwitched` 是 Event：Session 当前使用的版本由日志投影得到（`State.Agent()`），日志仍是唯一事实源；Worker 与 API 都读投影中的当前版本。普通的全量发布（改 `stable`）不迁移已有 Session：它们的版本没有问题，没有必要改变正在进行的对话。

撤回版本的 AgentDef 文件要等其 Session 都已切换或结束后再删除，否则进行中的 Run 找不到定义而失败。

## 5. 比较

- 指标按版本区分：`yanshi_runs_finished_total{status, agent}`、`yanshi_run_duration_seconds{status, agent}`，`agent` 为 `name@version`（版本数量少，基数可控）。
- 用量记录增加 `agent`（`name@version`），`GET /v1/usage?group_by=agent` 按版本汇总成本（迁移 `0008_usage_agent.sql`）。沙箱执行的用量不区分版本。

## 6. 评测门槛

`yanshi-eval eval -agent-version <v>` 评测尚未成为默认的版本（各用例的 Agent 使用该版本）。AGENTS.md 规定：进入灰度或成为稳定版本之前，该版本必须通过 `make eval` 并与基线比较。评审时检查。运行时不强制。

## 7. 验证

- 单元测试：分流的确定性与比例、白名单、比例调大时的单调性、配置校验、重新加载失败时保留原配置。
- 模拟测试：随机撤回与恢复版本；不变量：每个新 Run 开始时 Session 的当前版本不是撤回的版本；投影与快照覆盖 `AgentSwitched`；PostgreSQL 差分测试。

## 8. 验证结果

单元、确定性模拟（含 PG 差分）与端到端热加载撤回测试均已纳入 `make check` 与 `make sim` 持续回归。

## 9. 单次调用的发布

Oneshot 定义与同目录的 `releases.yaml` 沿用同一结构。stable、canary（version、percent、end_users）与 withdrawn 的校验、散列分流、文件热加载共用 `internal/release`。按声明名与 EndUser 稳定分流，未配置发布时使用按文件名排序最后加载的版本。声明的全部版本只在启动时加载；每 10 秒热加载发布选择，错误配置保留原值，使用既有发布错误指标。

单次调用没有 Session：每次请求独立选择一次版本，修复调用保留本次选择。撤回只影响后续请求，不中断在途调用。同名各版本 concurrency 须一致，因为它们共享声明并发名额。发布前用 `yanshi-eval eval -suite <用例目录> -oneshots <声明目录> -oneshot-version <版本>` 与基线比较，无回归后才能进入灰度或 stable；`-agent-version` 不影响单次调用。用量按 oneshot 的 name@version 汇总，和 AgentDef 归属分开。

## 10. 入口 A 实现的创建分流

发布配置通过 `yanshi serve -entry-a-rollout 业务线=百分比` 注册，可重复用于多个业务线。按业务线与 EndUser 的组合稳定取桶。已登记业务线中，标准路径接收命中比例的首次创建，其余首次创建固定到旧请求构造路径。未登记业务线以及没有创建绑定的历史会话沿用标准路径。

`SessionCreated` 的 `EventEnvelope.biz_version` 记录 `entry-a/legacy-v1` 或 `entry-a/standard-v1`。绑定同时选择请求构造和决策实现，两条路径共用模型准入、安全裁决和持久写入。创建键重试以日志为准，委托子 Session 继承父 Session 的绑定，Run 推进、挂起恢复和跨端重连读取已有投影。回滚时保留业务线登记并将百分比置为 `0`，该操作只停止标准路径的新分配。独立的 AgentDef 版本仍遵循 §3–4。

`yanshi_legacy_path_hits_total{path=…}` 记录线上旧入口 A 请求构造、用户可见旧卡片事件、旧输入防重滑窗、单次调用路由、`AgentDef.Call` 读取、Outbox v1 读取与 MCP `attests_speakers` 转译命中。影子比较使用纯投影。发布窗口的签收与退场证据见 [ADR-0072](../adr/0072-kernel-only-repository.md)。
