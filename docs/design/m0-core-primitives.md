# M0 核心原语：Session / Run / Event

> 状态：已实现（M0，当前代码基线）· **目标架构演进方向见 [内核与业务线架构](./kernel-business-architecture.md) 与 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)（2026-11-29）** · 契约：[`proto/yanshi/v1/event.proto`](../../proto/yanshi/v1/event.proto) · 术语：[CONTEXT.md](../../CONTEXT.md)
>
> **架构方向调整（2026-11-29，以 ADR-0073 为准）**：
> - **§1–§2 状态与重答**：长会话内部按新架构解耦为不可变事件历史（L0）、小体量精确恢复快照（L0/L1）与有损摘要检查点（L1/L2）；重答（Redo）的上下文过滤归 L1/L2，L0 仅保存因果/替代引用。
> - **§4 执行循环与副作用**：`Worker.Step` 当前内嵌了模型调用与上下文组装（代码基线）；按新架构，L0 收敛为统一提交与效果派发器（`Decide → Proposal → Dispatch → Fact`），模型循环与上下文组装移至 L1（入口 A/B/C）；副作用从二元重投升级为“未发出 / 确认失败 / 结果未知（`Outcome Unknown`）”三态与基于接收方能力的对账，并显式向业务暴露 `Outcome Unknown` 由其决断或补偿。
> - **§5 流式输出**：增量流补齐流代次（`generation`）、片段序、终端确认证据与三段取消语义。

## 1. Event 日志

每个 Session 拥有一条独立的、只追加的 Event 日志。日志是 Session 与其中所有 Run 状态的**唯一事实源**（ADR-0004）。

- `seq` 由日志分配，从 1 开始、在 Session 内连续递增。
- 追加使用乐观并发：`Append(session, expectedSeq, events...)`，仅当日志当前末尾 `seq == expectedSeq` 时成功，否则返回 `ErrConflict`。多个事件一次追加是原子的。
- 状态由纯函数 `session.Reduce(events) → State` 投影得到。任何组件都不得持有日志之外的"权威状态"。

## 2. Run 状态机

```
            RunRequested
                 │
                 ▼
            ┌─────────┐  AttemptStarted   ┌─────────┐
            │ queued  │ ────────────────▶ │ running │ ◀─┐ AttemptStarted(n+1)
            └─────────┘                   └─────────┘ ──┘ （接管/故障恢复）
                 │                          │   │   │
   RunInterrupted│            RunCompleted  │   │   │ RunInterrupted
                 ▼                          ▼   │   ▼
          interrupted               completed   │  interrupted
                                                ▼ RunFailed
                                              failed
```

- 终态：`completed`、`failed`、`interrupted`。进入终态后该 Run 不得再有任何事件。
- M0 约束：**一个 Session 同时至多一个非终态 Run**。用户输入在有活跃 Run 时成为 `Steered`，否则成为新的 `RunRequested`（由 API 层基于当前投影判定，以乐观并发保证无竞态）。
- `Steered` 不改变状态，只把输入加入上下文，Worker 在下一次模型调用时可见。
- 重答接受时以 `RunRequested.redo_of` 指明被替代的最后一个合格 Run；Transcript 略去它的输入、召回、助手回复、调用与结果，连续重答只保留最后一份输入。日志、来源推导与写入闸门保留完整历史，失败或中断不恢复旧答（[M7 §9](./m7-kernel-primitives.md#9-重答redo)）。
- `RunInterrupted` 可由用户（经 API）或 Worker 追加；Interrupt 保留已产生的输出，Session 可继续接收新输入。

## 3. Worker、Attempt 与 fencing

Worker 无状态。一次 Worker 对某个 Run 的执行称为一个 **Attempt**，从 `AttemptStarted{attempt}` 开始。

- **正确性来自日志，而不是锁。** Worker 认领 Run 时追加 `AttemptStarted{attempt = 当前+1}`；此后它追加的每一批事件都携带自己的 attempt 号，并以乐观并发写入。若追加冲突，Worker 重读投影：
  - Run 已终态，或 `current_attempt` 已不是自己 → 放弃（被中断或被接管）；
  - 否则在新末尾上重试追加（冲突来自 `Steered` 等无害事件）。
- **工作队列只负责活性。** 工作队列（WorkQueue）按 Session 发放带 TTL 的租约，避免多个 Worker 同时争抢；租约过期后其他 Worker 可接管。即使租约机制出错导致两个 Worker 同时执行，日志 fencing 也保证只有一个 Attempt 的事件能被提交。
- **决策-提交循环只有一份。** 所有写入方（Worker、API、网关、委托、Janitor）以 `session.Store.Update` 写入：看着投影决定事件、提交，冲突时同步后重新决定（而不是重放原来的事件），至多 `MaxCommitRetries` 次；同步时发现日志已删除返回 `ErrGone`。各写入方只描述"看到这个状态时写什么"，以及 `ErrGone` / `ErrInvalid` 的处理。
- **外部写入与唤醒原子提交。** 输入、审批、回答与 Node 结果之后必须有 Worker 推进 Session；它们在 `Store.Update` 的决策中置 `Decision.Wake`，由 `Store.CommitAndWake` 在追加的同一事务中入队（`eventlog.WakingLog`，内存与 PostgreSQL 实现同一契约，由 `eventlogtest.RunWaking` 检查），二者之间没有可以崩溃的窗口。没有原子实现时 `CommitAndWake` 报错，不退回"先追加、再入队"两步。Worker 自己的提交不唤醒：它提交 `RunSuspended` 后紧接着 Park，此时入队会使 Park 失效。
- **工作按类别认领**（ADR-0029）。入队时带上业务线与优先级：活跃 Run 的模型回合与压缩合计不到 6 次、且累计输出不到 16000 token 为交互级，否则为长任务；用户刚做出审批或回答的长任务带恢复名额，在后台池中先被认领；认领时先取交互级。一部分 Worker 只认领交互级，持有的 Run 成为长任务时，在两步之间以 `RunSuspended{reason: "handoff"}` 正常结束 Attempt 并移交出去。进程优雅停机时同样移交，不必等租约过期。
- 无进展的连续接管（在 `running` 状态下开启新 Attempt，且其间上下文没有前进）超过上限 → `RunFailed`。从挂起恢复不计入，见 [M1 设计](./m1-device-nodes.md) §2 与 [长任务设计](./m2-long-runs.md) §6。

## 4. Agent 循环（一步 = 一次 Step）

Worker 以 `Step()` 为单位推进，每个 Step 同步完成一件事，内部不启动 goroutine：

1. 认领：从 WorkQueue 取租约，读日志、投影，若有 `queued` 或需接管的 Run，追加 `AttemptStarted`；
2. 若存在未完成的 Capability 调用 → 处理一个（见下），追加 `ToolCallStarted` / `ToolResult`；
3. 否则组装上下文，调用模型，追加 `AssistantMessage`（`tool_calls` 即调用请求）；
4. 模型未请求任何 Capability → 与 `AssistantMessage` 同批追加 `RunCompleted`，释放租约。

这样的拆分使确定性模拟测试可以在任意两个 Step 之间注入故障。

处理调用时，先检查参数：去掉首尾空白后为空时按 `{}` 处理，其余必须是合法的 JSON 对象。不合法时不去打扰用户，也不派发、不执行：直接追加错误结果（`arguments are not a valid JSON object: …`），由模型按工具的参数说明改正后重新调用。这一检查在审批与 Memory 写入闸门之前，对本地、MCP、路由与委托的调用一律适用。之后，进程内能力若实现了 `capability.Checker`（不依赖外部状态、没有副作用的检查，如 `memory_save` 的类别与健康许可），同样在审批之前检查，不通过时直接追加错误结果；只在调用第一次被处理时检查，已请求过审批或已开始的调用照常走完。

### Capability 调用的幂等

一次调用经历三个事件：`AssistantMessage.tool_calls`（请求）→ `ToolCallStarted`（执行**之前**落盘）→ `ToolResult`。故障恢复时：

- 有请求、无 `ToolCallStarted` → 从未执行，可安全执行；
- 有 `ToolCallStarted`、无结果 → 可能已产生副作用：
  - Capability 声明为幂等 → 重新执行；
  - 否则 → 追加错误结果 `outcome unknown`，交由模型决定后续，**绝不重复执行有副作用的调用**。

### 调用的只读证据

`ToolCallStarted.read_only` 由 Worker 在执行前按本次解析得到的 `capability.Spec.ReadOnly` 写入；HTTP 与 Connection 没有提交 Started 的入口，客户端不能提供这一判定。false 表示写入或未知，旧日志缺字段时也是 false。只读指不改变业务或平台状态，读取的元数据更新（如分页读取位置）不算写；它不等于低风险或幂等。

Started 与进程内执行分属两个 Step。实际执行前，若本 Attempt 的 Started 已记只读，而重新解析的声明不再只读，Worker 不审批、不执行、不追加新的 Started，直接给出固定错误结果：“能力的声明在调用开始后发生了变化，没有执行；请重新发起调用”。原证据为 false、当前声明为 true 时照常执行，原证据不改。已执行但结果尚未提交的调用只重试提交真实结果，不重新判定为“没有执行”。

接管后，允许重执行的调用先写新 Attempt 的 Started。`session.Call.StartedReadOnly` 与 StartedAttempts 一一对应，快照保留全部判定；`session.Run.CallsReadOnly` 对每个调用的所有 Started 取与，没有 Started 的调用没有证据，没有调用的 Run 返回 true。这个方法只判断证据，不包含重答资格的其他条件，也不豁免 `show_card`（[M7 §9](./m7-kernel-primitives.md#9-重答redo)）。

## 5. 流式输出

模型的 token 增量**不进入日志**，只经由 Session 级的 LiveBus 实时扇出，并标注 `run_id` 与 `attempt`。日志只记录完整的 `AssistantMessage`。

客户端订阅 = 从某个 `seq` 起的已提交事件 + 实时增量。断线重连时只需带上最后见到的 `seq`，已提交事件可完整补齐；丢失的增量会被随后提交的完整消息覆盖。

## 6. 确定性模拟测试

`internal/sim` 用固定随机种子驱动多个 Worker 与模拟客户端，所有组件使用虚拟时钟与脚本化模型：

- 随机交错各 Worker 的 Step 与客户端动作（输入、插话、中断）；
- 随机注入故障：Worker 崩溃（丢弃其内存状态）、租约过期、模型报错；
- 在只读调用 Started 之后、执行之前把声明改为非只读，检查执行次数不变、结果为固定错误；只有结果已落盘才计入 ReadOnlyDowngrades 覆盖；
- 在客户端写入并入队之后、返回之前插入 Worker 步骤；外部写入随机失败或"已生效但报告失败"，客户端以同一输入 ID 重试须得到 duplicate，停止注入后 Run 无须新输入即可推进（丢失唤醒）；
- 每步后检查不变量：终态后无事件、Attempt 单调、每个调用至多一个结果、非幂等调用不重复执行、至多一个活跃 Run；
- 停止注入故障后，所有 Run 必须在有限步内进入终态。

失败时打印种子，同一种子可完全复现。

种子之间相互独立，测试并行地模拟它们：每个种子仍按确定性的单步推进，并行只缩短耗时，不改变任何种子的结果。全部种子不在竞争检测下运行：模拟由测试逐步推进，竞争检测几乎查不到什么，却让它慢十几倍。竞争检测只用来检查并行的模拟之间是否共享了可变状态：几个种子各跑两份、同时运行，每个种子的两份日志须逐字节相同。

## 7. M0 不包含

Device Node 与能力路由、Run 挂起等待（均见 [M1 设计](./m1-device-nodes.md)）、持久化日志存储（ADR-0007）、鉴权、上下文压缩（见 [长任务设计](./m2-long-runs.md)）、Call。

## 定时事件（P2）

Session 的定时声明与进度由 `ScheduleCreated`、`ScheduleCancelled`、`ScheduleFired`、`ScheduleSkipped` 投影。Fired 与带标记的 `RunRequested` 同批追加；排队 Run 也是非终态 Run，到点输入必须等它结束。关闭后唯一新增的例外是 reason=closed 的 ScheduleSkipped，它只终止定时，不开启 Run。详见 [M7 §5](./m7-kernel-primitives.md)。
