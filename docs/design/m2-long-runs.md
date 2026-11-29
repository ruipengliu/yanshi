# M2 小时级 Run：上下文压缩与长任务恢复

> 状态：已实现（当前代码基线）· **目标架构演进方向见 [内核与业务线架构](./kernel-business-architecture.md) 与 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)（2026-11-29）** · 依赖：[M0 核心原语](./m0-core-primitives.md)、[M1 设计](./m1-device-nodes.md) · ADR-0004、ADR-0012 · 契约：`event.proto`
>
> **架构方向调整（2026-11-29，以 ADR-0073 为准）**：
> - **§2–§5 上下文压缩与 `Transcript`**：下文描述的由内核 `advance` 调模型生成 `ContextCompacted`、`AgentDef.context` 窗口参数及 `runtime.Transcript` 拼接均属**当前内置循环代码基线**。按新架构，长会话内部严格解耦为三态——**不可变事件历史（L0）**、**精确恢复快照（L0/L1 无损运行态）**与**有损摘要检查点（L1/L2 上下文策略，记录覆盖区间与来源版本，原文删除或更正时按依赖级联失效）**；裁剪、摘要算法与重答过滤全部迁至 L1/L2。
> - **§10–§12 前缀缓存**：请求前缀排布（指令/召回/工具排序）归 L1 托管标准循环或 L2 策略文档；L0 模型流网关仅负责预算、代次、取消与缓存性能治理。

## 1. 要解决的问题

M0 的执行语义能让 Run 在故障后恢复，但有三处会让小时级 Run 跑不完：

1. **上下文无界增长。** `Transcript` 把整个 Session 的历史（包括之前的 Run）原样交给模型。几十轮工具调用之后必然超过模型的上下文窗口，模型调用失败三次后 Run 就会 `RunFailed`。
2. **单个调用结果可能很大。** 设备读一个大文件，或者沙箱输出很长，单条 `ToolResult` 就可能占满窗口。
3. **接管上限按 Run 的整个生命周期累计。** `MaxTakeovers = 4` 的本意是阻止"毒丸 Run"反复弄崩 Worker，但一个小时级 Run 期间，Worker 滚动发布几次就会把额度用光，然后被误判失败。

本设计不涉及：Memory、按时间或费用计算的 Run 预算。Session 快照原在本阶段暂缓，现已实现（见 §7）。

## 2. 上下文压缩是一条 Event

**Compaction（上下文压缩）**：把 Session 中较早的历史替换为一段摘要。之后组装模型上下文时，用"摘要 + 摘要之后的历史"代替完整历史。

```proto
// ContextCompacted 记录一次上下文压缩：seq ≤ through_seq 的历史在模型上下文中由 summary 代替。
message ContextCompacted {
  string run_id = 1;
  uint32 attempt = 2;
  uint64 through_seq = 3;
  repeated ContentBlock summary = 4;
  string model = 5;
  Usage usage = 6;
}
```

把压缩记录为 Event，而不是每次组装上下文时临时计算，原因如下（ADR-0012）：

- **重放确定。** 摘要由模型生成，结果不确定。只有把摘要写进日志，接管者、评测回放和多端看到的上下文才完全一致。
- **符合 fencing 语义。** 生成摘要是一次耗时的模型调用，与普通模型调用一样受 Attempt fencing 约束：被中断或接管时摘要作废，什么都不提交。
- **日志不删除任何内容。** 原始事件仍然留在日志里，审计、回放和客户端展示都不受影响。被替换的只是"模型看到的上下文"。

### 投影规则（`session.Reduce` 校验）

- 必须由当前 Attempt 追加（`fencedRun`），且 Run 没有未完成的调用。
- `through_seq` 必须大于上一次压缩的 `through_seq`，并且小于当前 seq。
- **闭合边界**：在 `through_seq` 处，此前请求的所有调用都已有结果。这样截断后的上下文不会出现"有调用请求、没有结果"的残缺配对。
- 投影只保留 `seq > through_seq` 的 `History`，加上最新一次的摘要。这样 Worker 的内存占用随窗口有界，不再随日志增长。

### 上下文组装（`runtime.Transcript`）

```
[user]  <摘要前缀说明> + summary          ← 最新一次 ContextCompacted
...     seq > through_seq 的历史，按现有规则转换
```

多次压缩是滚动进行的：新的压缩以"上一份摘要 + 其后到新截断点之间的历史"为输入。

**重答过滤。** `filterModelHistory` 按完整投影的被替代 Run 集合排除其输入、召回、回复、调用与结果；Transcript、前缀摘要、压缩选段、token 估算和 `renderForSummary` 的文本 fallback 共用它。先确定替代关系，再按 through_seq 截前缀，避免截点早于 redo 事件时把旧答写进摘要。估算的真实用量校准也跳过被替代的 AssistantMessage。目标输入之后发生过任何压缩（含 scope: run）即不能重答，因此不会出现已生成摘要仍含后来被替代内容的情况；安全来源继续看原投影。

**只看本轮（`context.scope: run`，2026-10-25）。** AgentDef 可以把上下文限定为当前 Run 的事件（`runtime.contextView`）：之前的 Run 及其压缩摘要都不进入，当前 Run 内的压缩照常滚动；压缩的时机与截断点也只按当前 Run 计算。默认 `session` 为上面的行为。它供每次输入彼此独立、靠外部状态衔接的 Agent 使用；写入闸门与注入判断仍按整个 Session 的历史判断，只会更严。

## 3. 何时压缩、截断在哪里

压缩发生在 `advance` 的同步路径上，是一个独立的 Step：

```
advance:
  有未完成调用        → advanceCall（不变）
  超过 MaxTurns       → RunFailed（不变）
  需要压缩            → compact：一次摘要模型调用，提交 ContextCompacted   ← 新增
  否则                → callModel（不变）
```

"一个 Step 只做一件事"保持不变，`internal/sim` 可以在摘要调用的前、中、后注入故障。

**估算请求大小**（必须是确定性计算，不能读取外部状态）：

- `model.EstimateTokens` 按内容字节数和固定的媒体开销做保守估算。
- 如果上一条 `AssistantMessage` 之后没有发生过压缩，就用它的真实用量校准：`估算 = max(全量估算, 上次 input + 上次 output + 其后新增事件的估算)`。

**触发条件**：`估算 > compact_at × window`。

**截断点**须同时满足以下条件：
- 是闭合边界（`State.CanCut`）；
- 不是最后一个历史事件，保证最新的输入或结果保留原文；
- "上一份摘要 + 被压缩的历史"不超过阈值，保证摘要请求本身不超限。

在这些条件下，取仍能保留约 `keep_recent` tokens 原文的最晚截断点。如果做不到，或者是强制压缩，就退到满足条件的最晚截断点。积压远超阈值时，受摘要请求预算的限制，一次压缩不够，需要连续压缩多次。每次压缩都严格推进 `through_seq`，所以这个过程一定会结束。如果找不到任何截断点，就直接调用模型。

**兜底**：Provider 把"上下文超长"错误映射为 `model.ErrContextOverflow`。Worker 收到这个错误后，在下一个 Step 强制压缩；估算偏低时靠这条路径恢复。超长错误仍然计入 `MaxModelErrors`：压缩缓解不了的话，Run 以 `RunFailed` 结束，而不是无限重试。

## 4. 压缩策略是可替换插件

```go
// Compactor 生成摘要；运行时负责何时压缩、截断在哪里、如何提交。
type Compactor interface {
    Summarize(ctx context.Context, input SummaryInput) (*model.Response, error)
}
```

内置循环默认用 AgentDef 的模型，也可以指定 `summary_model`。外部循环的上下文与压缩配置见[外部循环](./m5-inputs-triggers-loops.md) §7。摘要指令要求保留以下内容：

- 用户的目标、约束和尚未完成的事项；
- **已经执行、产生过副作用的操作，以及结果未知的操作**，防止模型在摘要之后重复执行（例如重复发消息）；
- 用到的 `artifact://` ID、文件路径和设备名，模型需要它们才能继续接力处理。

AgentDef 新增可选配置段：

```yaml
context:
  scope: session            # session（默认）或 run（只看本轮，不带入之前 Run 与压缩摘要）
  window: 128000            # 模型的上下文窗口（tokens）；默认 64000
  compact_at: 0.75          # 估算超过 window 的这个比例时压缩
  keep_recent: 16000        # 压缩后保留原文的历史量（tokens）
  max_tool_result: 8000     # 单条调用结果在上下文中的上限（tokens），超出截断
  summary_model: ""         # 内置循环留空时使用 model
```

窗口大小属于模型的属性，但目前还没有模型元数据注册表，所以暂时跟 `model` 一起写在 AgentDef 里。这也符合"换模型只改 AgentDef"的原则。

## 5. 大调用结果

组装上下文时，单条 `ToolResult` 超过 `max_tool_result` 就截断成"开头部分 + `[已截断：原始约 N tokens]`"。日志中的原始内容不受影响。截断规则是确定性的，因此重放的上下文保持一致。

模型需要完整内容时，应该用分段读取的能力，或者在沙箱里处理对应的 Artifact，而不是把大文件整个读进上下文。这一点写进默认指令。

## 6. 接管上限改为"无进展的连续接管"

`MaxTakeovers` 原来限制 Run 生命周期内的接管总数，现在改为限制**自上次进展以来的接管次数**：

- **进展**指投影应用了 `AssistantMessage`、`ToolResult`、`MemoryRecalled` 或 `ContextCompacted`。计数达到上限后拒绝下一次接管。
- `ToolCallStarted` **不算**进展。否则一个幂等 Capability 每次执行都弄崩 Worker 时，`ToolCallStarted → 崩溃 → 接管` 会无限循环下去。
- 优雅停机与交互 Worker 移交长任务（ADR-0029）不算接管：Worker 先以 `handoff` 挂起 Run、正常结束 Attempt，接手的 Worker 从挂起恢复。只有崩溃与租约过期才产生接管。
- 投影新增 `Run.StalledTakeovers` 用于判断上限；`Run.Takeovers` 仍然保留总数，供观测使用。

这只改变投影，不改变日志。旧日志重放后得到的 `StalledTakeovers` 不会大于原来的值，所以向后兼容。

## 7. Session 快照

投影快照由 Session Store 加载和更新，规则见[扩容压测](./m2-scale-test.md) §6 与 §9。

## 8. 模拟测试

- **长 Run 负载**：新增模拟选项，让脚本化模型持续发起调用直到上百轮（AgentDef 的 `max_turns` 相应调大），并配一个很小的 `window`，使压缩频繁发生。期间照常注入崩溃、接管、挂起/恢复、插话和中断。
- **故障注入**：在摘要模型调用中注入报错、崩溃，以及 `ErrContextOverflow`。
- **新增不变量**：
  - 脚本化模型收到的每个请求，估算大小都 ≤ `window`；
  - `Transcript` 输出的调用配对完整：每个调用请求后面都有结果；
  - 每次压缩的 `through_seq` 都是闭合边界（由 Reduce 校验，模拟测试独立复查）。
- **覆盖统计**：`Compactions`、压缩期间的崩溃、`ContextOverflow`、跨压缩接管、长 Run 完成数。
- **PG 差分测试**：长 Run 负载也在 PostgreSQL 存储上运行。

## 9. 实施与验证

已实现 `ContextCompacted`、`StalledTakeovers`、`model.EstimateTokens`、上下文超长错误映射（`model.ErrContextOverflow`，见 `internal/model/openaicompat`）、`Transcript` 摘要前缀与单条结果截断、`compact` Step、`AgentDef.context` 及 `internal/sim` 长 Run 负载与故障注入。真实模型评测固定在 `evals/long-run-ledger.yaml`（40 份设备日报，小窗口迫使多次压缩并注入一次接管）。

## 10. 前缀缓存（2026-10-10）

小时级 Run 的成本大头是每次模型调用重复发送的前缀。TokenHub 报告缓存命中（`prompt_tokens_details.cached_tokens`），命中部分价格更低，因此计量（`Usage.cached_input_tokens`、价格表 `cached_input`，见 m4-quota-usage §2）与请求组装都要考虑它。

**请求组装的约定**（AGENTS.md"请求前缀保持稳定"）：

- 系统指令只含 AgentDef 的指令。当前 Run 的召回放在该 Run 的用户输入之前（输入已被压缩时放在摘要之后），而不是系统指令里；仍然只呈现当前 Run 的召回（ADR-0016 的撤销语义不变）。
- 设备与 MCP 工具按名称排序，不随 Node 列表或 MCP Server 的返回顺序变化。
- Run 内只在尾部追加。

**实测**（评测报告的"缓存命中"列，3～6 次运行）：

| 场景 | 命中率 | 说明 |
|---|---|---|
| 单个 Run（多数用例） | 84%～95% | Run 内追加，每次调用复用上一次的完整前缀 |
| `long-run-ledger` | 39% → 41% | 主要损失在压缩：摘要请求本身 0% 命中，压缩后只剩系统指令与工具定义可复用 |
| `compaction-recall` | 55% → 61% | 同上，并有多个 Run |
| `multi-turn-memory-chat` | 34% vs 33%（6 次） | 召回放在系统指令里时，召回结果的**顺序**在 Run 之间变化（按与输入的相似度排序），一变整个前缀失效；放到 Run 的位置后，Run 之间可复用到上一个 Run 的召回之前。短对话中两者持平，历史越长后者越有利 |

TokenHub 的缓存本身是可靠的：同一系统指令、不同用户输入，间隔 1～30 秒的后续请求都命中（768/798）。

**结论**：最大的缓存损失来自压缩（摘要请求不命中、压缩后前缀重建），而不是召回位置。经验证，不采用按规则省略旧调用结果（§11），而采用让摘要请求复用主请求的前缀（§12）。

## 11. 先按规则省略调用结果（未采纳）

曾实现 A/B 测试“超过阈值时先把 `KeepRecent` 之前的旧调用结果换成一行占位，省下的空间不够时再摘要”；但汇总类长任务在汇总前需要每条结果中的数据，占位迫使模型重新读取文件，导致 `long-run-ledger` 的调用与 token 翻倍并出现失败（3 次中仅 2/3 通过）。因此未引入该机制，改由 §12 的前缀复用降低压缩成本。

## 12. 摘要请求复用主请求的前缀（2026-10-10）

§10 的测量显示压缩是缓存损失的主要来源：摘要请求以自己的系统指令开头、把历史渲染成一段文本，命中率为 0。现在摘要请求与主请求共享前缀——相同的系统指令、相同的工具定义、截断点及之前的上下文（`transcriptThrough`，在每个闭合边界上都恰好是主请求上下文的前缀）——只在末尾追加一条压缩指令。

- **保留工具定义**：去掉工具定义会改变前缀；TokenHub 上 `tool_choice: "none"` 同样会把工具从提示中去掉（实测前缀不命中）。因此保留工具、靠指令要求不调用；模型仍只给出调用而没有文本时，退回原来的文本模式。
- **预算**：摘要请求也要容纳系统指令与工具定义。按此预算找不到截断点时（窗口相对工具定义很小，如模拟测试的 2000），退回文本模式与原预算。
- **指令须要求把数据写进摘要**：第一版指令下，模型以 Agent 自己的身份写摘要，倾向于写"尚未汇总，之后重新读取"，`long-run-ledger` 的调用从 42 增到 68、一次答错。指令明确"把之后要用的数据直接写进摘要（如截至目前的累计值），不要写之后再汇总或重新读取"后恢复正常。

| 用例（3 次） | 之前 | 之后 |
|---|---|---|
| `long-run-ledger` | 3/3，5.38 万 tokens，命中 40% | 3/3（两轮），5.57 / 6.51 万 tokens，命中 69%～70% |
| `compaction-recall` | 3/3，5.50 万 tokens，命中 60% | 3/3，4.44 万 tokens，命中 72% |

按缓存输入为普通输入 1/4 的价格（`pricing.yaml` 中的占位值）折算，`long-run-ledger` 约省 20%～30%，`compaction-recall` 约省 32%。`summary_model` 与主模型不同时前缀不会命中，但行为不变。
