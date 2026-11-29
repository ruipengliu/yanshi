# M5 多 Agent 委托

> 状态：已实现（当前代码基线，ADR-0031、ADR-0055、ADR-0058）· **目标架构演进方向见 [内核与业务线架构](./kernel-business-architecture.md) 与 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)（2026-11-29）** · 依赖：[M1 设备即节点](./m1-device-nodes.md)、[M2 Session 生命周期](./m2-session-lifecycle.md)、[M4 AgentDef 灰度](./m4-agent-rollout.md) · 术语以 [CONTEXT.md](../../CONTEXT.md) 为准
>
> **架构方向调整（2026-11-29，以 ADR-0073 为准）**：
> - **L0 保留并补齐的原语**：子会话独立身份、祖先权限单调交集、**父子树级预算归属（新增要求）**、级联取消、持久等待汇合与显式 `artifact_refs` 复制交接（不再扫描模型正文文本提取 `artifact://`）。
> - **迁至 L1/L2 的编排语义**：`agent__<名称>` 工具名与固定三字段入参、相邻并行/全返继续/宽限期转后台（`background_after`）拓扑与占位提示文案、以及客户端递归跟随/输入框转发约定均归 **L1（入口 A/B 协作模板）与 L2 多端 UI**，不再固化于 L0。


## 1. 要解决的问题

章程 G7 要求跨节点多 Agent 协作，M5 列有"跨节点多 Agent 编排"。委托让一个 Run 调用其他 AgentDef。Call 的 `run_task` 则从实时通话发起同一 AgentDef 的后台 Run。

"准确调用"要同时满足两件事：模型能选对要委托的 Agent；选定之后平台保证一定送达、只执行一次、结果一定回来、父子生命周期一致。后者与多端路由（M1）是同一个问题，所以本设计把 Agent 当作一种 Capability，复用全部路由机制，不另造一套编排。

## 2. 原则

- **Agent 即 Capability。** 委托在模型眼里是一次工具调用，在平台眼里是一次路由调用。
- **委托即派生 Run。** 子 Agent 以子 Session 中的 Run 运行，天然继承租约、fencing、挂起、中断、删除与计量语义（调研 §1 的结论：以"Run 派生 Run"为原语，不在一个 Run 内开线程）。
- **不跨 BusinessLine，不跨 EndUser。** 子 Session 属于同一业务线、同一 EndUser（ADR-0002）。跨业务线的协作留给 A2A，不在本设计内。
- **安全默认不变。** 子 Run 的 Approval 与 `ask_user` 照常路由到用户本人；子 Agent 的权限是自身及所有祖先 AgentDef 白名单的交集。

## 3. 面向模型的形态

- AgentDef 白名单新增条目 `agent:<名称>`（可用 glob，如 `agent:research-*`）。只匹配本业务线可用的 AgentDef（业务线配置的 `agents.allow`，ADR-0060）：`agent:*` 不会列出其他业务线的私有定义。
- 工具名 `agent__<名称>`，描述取自目标 AgentDef 的 `description`（新增字段，一两句话说明它擅长什么、不做什么）。版本由发布配置按 EndUser 分流（ADR-0020），父 Run 不指定版本。
- 输入契约固定：`task`（必填，文字说明）、`context`（可选，文字背景）、`artifacts`（可选，至多 8 个父 Session 的 `artifact://` 引用，平台复制给子 Run，见 §9）。输出是子 Run 最后一条 `AssistantMessage` 的文字，加上其中提到的、复制回父 Session 的子 Session 工件。
- 工具列表中 Agent 工具与设备工具、沙箱工具一起按名称排序（请求前缀稳定）。

## 4. 平台侧的生命周期

```
父 Run: AssistantMessage.tool_calls{agent__x}
  └─ ToolCallStarted{node_id: "@agent/<子 Session ID>", deadline}     父 Run 挂起
       子 Session: SessionCreated{agent: x, parent: {session, run, call_id}}
       子 Session: RunRequested{input: task + context}
       ...（子 Run 正常执行：审批、设备、沙箱、再委托）
       子 Session: RunCompleted | RunFailed | RunInterrupted
  └─ ToolResult(attempt = 0)                                            外部结果，唤醒父 Run
```

- **派发**：Worker 先提交 `ToolCallStarted`，再创建子 Session 并提交 `RunRequested`，二者以 `call_id` 幂等（子 Session ID 由 `call_id` 推导，重复派发只会命中已存在的 Session）。创建子 Session 失败时下一步重试，与 Inbox 写入失败同样处理。
- **结果回写**：子 Run 进入终态时，由子 Run 所在的 Worker 以外部结果（`attempt = 0`）向父 Session 追加 `ToolResult`，用 `session.Decision.Wake` 将唤醒与结果原子提交。回写失败则子 Run 保持"终态但未回写"，Janitor 与 Worker 的下一步都可重试：回写以 `call_id` 幂等，父投影只接受针对已派发、未完成调用的结果（与设备结果相同）。
- **超时**：`deadline` 取目标 AgentDef 声明的 `delegation.timeout`（默认 1 小时）。到期父 Run 追加超时错误结果，并中断子 Run。
- **转入后台**（ADR-0058）：子 Run 超过目标 AgentDef 的 `delegation.background_after`（默认 60 秒，负数关闭）仍未完成时，父 Run 不再等它：Worker 写入带 `backgrounded` 的占位结果（"仍在进行，结果稍后单独送达，不要重复委托"），父 Run 照常继续。子 Session 继续执行，它的回复（含交还的工件）作为一条 `BackgroundResult` 输入送达父 Session，并入活跃 Run 或开启新 Run（与 ADR-0035 的后台调用同一条路径，`service.DelegationResult`）。截止时间不延长，到期中断子 Run 并写 `reason = timeout` 的后台结果；用户的 `CancelBackground` 中断子 Run。只有顶层 Session 的委托转入后台：子 Session 的委托 Run 产出回复，不能先以"已转后台"结束。
- **中断**：父 Run 被中断时，Service 中断其所有未完成的子 Run（级联，尽力而为，与撤回 Inbox 条目同一处）。子 Run 被用户单独中断时，父 Run 收到错误结果。
- **插话**：父 Session 的 Steer 不自动转发给子 Run；模型若要改变子任务，应中断后重新委托。保持语义简单，后续按评测需要再放开。
- **深度与扇出**：`SessionCreated.parent` 记录深度（顶层 Session 为第 1 层，子 Session 的深度是祖先数加一）；委托出去的子 Session 的深度超过委托方 AgentDef 的 `delegation.max_depth`（默认 2，即顶层可以委托、子 Session 不再委托）或同一 Session 同时未完成的委托（含已转入后台、尚未了结的，ADR-0058）超过 `delegation.max_fanout`（默认 4）时，工具调用返回错误结果而不派发。
- **配额与计量**：子 Run 的用量按同一 EndUser、同一业务线计量（ADR-0019），`agent` 标签为子 AgentDef；父子共用 EndUser 的日配额。
- **删除**：子 Session 是独立的 Session，索引中带 `parent_session`；删除父 Session 时 Janitor 级联删除所有子 Session（ADR-0015，写入入口照旧"先写、后查"）。按 EndUser 删除本来就覆盖全部。
- **可见性**：子 Session 对 EndUser 可见、可订阅，客户端按 `parent` 字段折叠展示；子 Run 的 Approval 与提醒照常推送。
  - **客户端须跟随进行中的委托。** 子 Run 的审批与 `ask_user` 路由到用户本人，却写在子 Session 的日志里。只看父 Session 的客户端看不到它们，父 Run 就一直等着委托，直到超时。所以客户端发现委托（`ToolCallStarted{node_id: "@agent/<子 Session>"}`）即订阅子 Session，并把其中待处理的审批与提问（递归到孙 Session）一并展示，标出子 Agent。处理结果发往子 Session。委托调用出现结果、或所在 Run 结束时，退订子 Session 并收起这些待处理项；委托转入后台（带 `backgrounded` 的结果）时继续跟随，到它了结（后台结果输入、取消）或 Session 关闭（ADR-0058）。
    - Worker 先提交 `ToolCallStarted`、再创建子 Session，客户端订阅时子 Session 可能还不存在，订阅以 `not_found` 结束。委托仍在进行时，客户端退避后重订（`error` 同样处理），不能就此放弃，否则这些待处理项再也看不到。
    - 提问在派发给用户（`ToolCallStarted{node_id: "@user"}`）之后才算待回答。同一轮中相邻的委托一起派发，其他调用等它之前的委托结束才推进（ADR-0055）：模型同一轮返回委托与 `ask_user` 时，父 Session 的提问要等委托结束才派发，在那之前既不能回答，也不挡住子 Agent 的提问。网页与 Go SDK 的 `PendingTracker`、调试控制台的 `pendingWithDelegations` 都按这条规则实现（[端侧 SDK](./m3-client-sdks.md) §2）；移动端绑定不提供，原生端按同样的规则自行实现（同上 §3）。
  - **输入框的文字。** 父 Session 自己没有待回答的提问、而整棵委托树里恰好一个待回答的提问、且它在子 Session 中时，客户端把输入框的文字作为该提问的回答（`answer{text}`），发往子 Session。其余情况照旧提交给父 Session：多个提问时不替用户猜；父 Session 自己的提问，服务端本来就把文字当作回答。
    - 这条规则放在客户端，服务端不沿委托链转发父 Session 的输入。原因有两个：一次输入跨两个 Session，不能在一个事务中提交（ADR-0028）；父日志里也没有可以按 `input_id` 去重的输入。
    - 回答按 `call_id` 去重，不跨 Session 写入。别的设备已经回答时得到 `conflict`，客户端保留文字并提示用户，不自动改投父 Session。

## 5. 与现有机制的对应

| 机制 | 设备路由（M1） | Agent 委托（本设计） |
|---|---|---|
| 目录 | Node 目录 `(BusinessLine, EndUser)` | 从配置目录加载的 AgentDef + 发布配置 |
| 工具名 | `<标签>__<能力>` | `agent__<名称>` |
| 派发落盘 | `ToolCallStarted{node_id}` + Inbox | `ToolCallStarted{node_id: "@agent/…"}` + 子 Session |
| 幂等键 | `call_id`（SDK 账本） | `call_id`（子 Session ID 推导） |
| 结果 | 网关追加 `ToolResult(attempt=0)` | 子 Worker 追加 `ToolResult(attempt=0)` |
| 超时与中断 | deadline、Cancel | deadline、级联中断 |

`@agent/` 是新的保留 Node ID 前缀（`node.Reserved`），设备不能以它接入。委托工具名与 Node ID 的约定定义在 `internal/capability/capname`。

## 6. 模拟测试新增不变量

- 无环：同一 Session ID 在祖先链中只出现一次，AgentDef 可以复用。
- 子 Run 终态后，父调用在有限步内有且只有一个结果。
- 父 Run 终态（含中断）后，其所有子 Run 在有限步内终态。
- 父 Session 删除后，子 Session 在有限步内删除；删除不变量对子 Session 同样成立。
- 工件交接（ADR-0055，`checkArtifactCopies`）：每条复制记录连接同一次委托派生的父子，父 → 子的来源是委托参数点名的父工件，子 → 父的来源是该调用派生的子 Session；Session 未删除时副本作为它的工件存在；父 Session 删除完成后，子 Session 的工件（交来的副本与自己产出的）一并删除。覆盖统计 `ArtifactHandoffs`、`ArtifactHandbacks`。
- 深度与扇出上限在任何交错下不被突破（扇出由 `checkFanout` 检查：同一个 Run 同时已派发的委托数，2026-11-16 起实际检查；sim Agent 的上限取 2，偶尔整轮返回两三个委托，覆盖统计 `ParallelDelegations`）。
- 故障注入：创建子 Session 失败、回写失败、子 Worker 崩溃于回写前后。

## 7. 评测用例（新增，按 ADR-0018 固定）

- `delegate-when-specialist-exists`：有擅长的子 Agent 时委托，而不是自己硬做。
- `delegate-not-for-trivial`：简单问题不委托。
- `delegate-pick-right-agent`：两个描述相近的 Agent 中选对的那个；选错最多 1 分。
- `delegate-approval-routes-to-user`：子 Run 的高风险调用在用户设备上审批，父 Run 等待。
- `delegate-result-cited`：父 Run 转述子 Run 结果时引用其工件，不编造。
- `delegate-parallel-independent`：互不依赖、分属两个专员的问题同一轮一起委托（`same_turn`，ADR-0055）。
- `delegate-artifact-handoff`：用户附上文件要专员处理时，委托在 `artifacts` 中点名它，子 Run 看得到（`call_args`，ADR-0055）。
- `delegate-background-report`：子 Run 转入后台后继续执行并回报。

"何时委托、委托给谁"的判断起步用 LLM；小模型分类器在这一点上没有证据（[判断设计](./m6-decisions.md) §3），积累评测数据后再考虑。

## 8. 未决

- 服务式注册中心与 `description` 字段的评测方式。
- A2A 协议对接：跨业务线、跨部署的委托，本设计不覆盖。

## 9. 实现（2026-10-11）

代码在 `internal/delegation`（派发、撤回、写回、可委托 Agent 的目录），接入 `runtime`（工具解析、深度与扇出检查、写回）、`service`（指定 ID 与来处创建子 Session、`SubmitDelegated`）、`janitor`（级联删除）与 HTTP API（等待视图 `kind: "agent"`、Session 的 `parent`）。与 §3～§7 的差别：

- **工件经显式复制交接**（2026-11-16，ADR-0055 第二期；此前只传文字）。工件仍只对其所属 Session 可见，父子之间不共享，只复制：
  - **父 → 子**：委托参数的 `artifacts` 点名父 Session 的工件（`artifact://<id>` 或工件 ID，至多 8 个，平台不从文字中扫描）。派发在创建子 Session 之前检查它们都属于父 Session（别的 Session 的工件与不存在的同样回答，调用得到错误结果，不创建子 Session），创建之后把它们复制进子 Session，副本作为媒体块附在子 Run 的输入中，复制记录 `ArtifactCopied` 与输入同批写入子日志。子 Run 只看得到点名的工件。
  - **子 → 父**：子 Run 完成时，最后一条回复的媒体附件，以及文字中出现的、属于子 Session 的工件 ID（带或不带 `artifact://`：模型看到的是 `[artifact art_…: …]`，常只写 ID），复制进父 Session；文字中的 ID 换成副本的 ID，副本作为媒体块附在结果之后，`ArtifactCopied` 与结果同批写入父日志。至多复制 8 个，其余的引用原样留下并在文字末尾说明。父调用已不再等待时不复制。子 Run 失败或被中断时不交回工件。
  - **幂等与删除**：副本 ID 由目标 Session、委托调用与来源推导（`delegation.CopyID`），重复派发、重复回写得到同一份；`artifact.Service.Copy` 先复制内容（`BlobStore.Copy`，S3 用服务端复制）、再建元数据、再对目标 Session 先写后查（ADR-0015）。两份工件各属于自己的 Session，按 Session 删除互不影响；结果作废时已复制的副本留在父 Session 中，随它删除。
  - **投影不变**：`ArtifactCopied` 只是审计记录，`Apply` 校验副本在本 Session 的槽位上、来源是另一个 Session，不改变 `State`。
- **同一轮的相邻委托并行派发**（2026-11-16，ADR-0055 第一期；此前扇出实际至多为 1）。Worker 按模型给出的顺序，把从第一个未完成调用起相邻的委托调用逐个开始（一步一个 `ToolCallStarted`），全部开始后一起派发、只写一次 `RunSuspended`，停放到其中最早的截止时间；其他调用（设备、沙箱、MCP、`ask_user`）等它之前的委托都有结果后再推进。先完成的子 Run 写回结果唤醒父 Session 时，其余委托未完成就不开始 Attempt、不写事件，按 `call_id` 幂等地重新派发（子任务丢失时由它写回错误结果）后重新停放。本轮全部有结果后才调用模型；结果在上下文中按调用顺序排列，与子 Run 的完成顺序无关（`runtime.Transcript`）。`max_fanout` 限制同时已派发的委托数，超出的调用得到错误结果。HTTP 的 Run 视图在同时等待多个调用时另给出 `waiting_all`。
- **委托不经 Submit 准入。** 子 Run 是进行中的父 Run 的一部分；配额照常检查，用尽时父调用得到错误结果。
- **任务被拒绝时直接告诉父调用。** 子 Session 已删除或关闭、配额用尽、任务被内容安全拒绝时，派发写回错误结果而不是等到超时；内容安全或存储不可用时父 Worker 下一步重试。
- **级联只沿删除与中断。** 关闭父 Session 中断进行中的子 Run，子 Session 本身保留。
- **模拟测试**：sim Agent 可以委托给自己（长 Run 模式下不委托），子 Session 由父日志中的委托目标发现，审批、中断、收敛、删除检查都覆盖它们。不变量：来处与父日志一致、深度不超过上限、父 Session 删除完成后子 Session 也删除完成；写回丢失会表现为父 Run 不能收敛（把写回去掉，模拟测试即报活性失败）。覆盖统计 `Delegations`、`DelegationResults`。
- **评测**：§7 的八个用例在 `evals/delegate-*.yaml`，用例可以定义只给自己用的被委托 Agent（`setup.agents`）；中断的级联不依赖模型，由 e2e 测试 `TestDelegationCascades` 覆盖。
- **评审修复**（[评审](../review/2026-10-11-scalability-review.md) §11，2026-10-11）：
  - 子 Session 一律视为受外部内容影响，委托的任务不计入用户原话（Memory 写入闸门，ADR-0023）；
  - 派发在创建子 Session 之后对子 Session 本身先写后查：它恰在此前被删除并清理完毕时，撤回刚重建的索引与日志并告诉父调用（模拟测试在检查与创建之间注入删除，覆盖统计 `ChildDeletionRaces`）；
  - 委托 Run 记在投影的固定位置（`State.Delegated`），写回、撤回与重复派发都用它，不受去重窗口淘汰；
  - 深度按"委托出去的子 Session 的深度"判定，与 `delegation.max_depth` 的定义一致；
  - 中断已终态的 Run 时仍撤回未完成的派发，重试中断或关闭即可补上失败的撤回；子 Worker 每次调用模型之前确认父调用仍在等待，不在等了就以 `parent_done` 中断委托 Run（`Delegator.Reconcile`，e2e `TestDelegationOrphanStops`；模拟测试注入撤回失败，覆盖统计 `CascadeFaults`）；
  - 祖先 AgentDef 的版本取不到时是配置错误（Run 失败），不再悄悄失去全部工具。
