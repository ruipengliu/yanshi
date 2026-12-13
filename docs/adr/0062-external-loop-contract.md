---
status: accepted（2026-11-24 定稿；已实现；2026-11-29 方向修订：见 ADR-0073）
---

# 外部循环的契约：自定义协议、无状态单步与一致性套件

> **架构方向修订（2026-11-29，[ADR-0073](0073-kernel-business-layering-and-interaction.md)）**：
> - **继续有效**：自定义受控线上契约、无状态单步与可重复请求语义、受管副作用一律经平台执行、以黑盒一致性套件作为对接标准。
> - **已修订（目标架构，新设计与后续演进以此为准）**：
>   1. **契约升格统一**：现行耦合内置 `messages`/`AssistantMessage` 与平台代装上下文的 `loop.proto` 将演进为服务全部 L1 三类入口的统一异步契约 `Decide → Proposal → Dispatch → Fact`（上下文与压缩归 L1/L2，L0 仅提供不可变历史游标与精确恢复快照，[架构总纲](../architecture.md) §3–§4）。
>   2. **支持分级保证的入口 C（BYO-Agent）**：允许保留自有推理循环与外部工具的异构 Agent 接入，按可验证能力分级授予保证（经 L0 网关的效果获全套防重与审批，私下调用工具仅保整步粒度，不制造虚假保证）。
>   3. **Fail-closed 协议校验**：修正第 4 条对全部未知字段一律忽略的做法——仅未知可选字段允许忽略，**未知强制约束、效果类型或授权语义必须拒绝执行**。
> 以下决定适用于 v1 外部循环。统一提交与入口 C 的保证层级遵循 ADR-0073。

本文修订 ADR-0041 的契约细节，沿用 ADR-0056 的流式保证。模型调用与用量按 ADR-0063 核对。

ADR-0041 让业务线的外部服务决定 Run 的每一步。业务线团队会用不同的框架写 Agent（LangGraph、Pydantic AI、自研循环），需要一份与框架无关、可以逐项验收的对接标准。原型回答了三个问题：

- **契约与框架无关。** LangGraph 以工具存根调用 `interrupt()` 交回调用、checkpoint 剥离消息后放进 `state`；Pydantic AI 以 deferred tools 结束一次运行、带结果开下一次。两者都通过了换进程、重复请求、attempt 递增、同一步多个并行调用；Pydantic AI 另测了被拒与失败的结果和中途压缩（LangGraph 只测了中途压缩）。
- **状态放得下。** 40 轮、每步两个各 4 KB 的结果：LangGraph 剥离消息后的状态约 3.2 KiB 且不随轮数增长（不剥离时第 8 轮超过 64 KiB）；Pydantic AI 与简单的 ReAct 图为 0 B。
- **AG-UI 的语义对得上，但生态还不稳。** "一次 AG-UI run 等于一步、遇到宿主执行的工具就以 `RUN_FINISHED` 结束"在 Pydantic AI 与 LangGraph 的官方适配上都成立；但 LangGraph 的官方适配（`ag-ui-langgraph` 0.0.48）没有 checkpointer 就报错，共享 checkpointer 时重复请求返回空的调用列表，仍须自写适配。

## 决定

1. **线上协议自定义，语义与 AG-UI 趋同。** 契约放在 `proto/`（`loop.proto`，只做向后兼容的修改，`buf breaking` 检查），经 HTTP 以 JSON 传输；流式沿用 ADR-0056（`application/x-ndjson`，逐行增量，最后一行是完整的 `LoopStepResponse`），已输出过增量的步不在连接层重试（ADR-0056）。语义刻意与 AG-UI 1.0 对齐（下文"与 AG-UI 的对应"），业务线若已有 AG-UI 形态的服务，自行在边界转换。不直接采用 AG-UI：它刚到 1.0，各框架的官方适配仍在快速变化，协议变动会迫使内核跟随；自定义协议能原生表达 `attempt`、`turn`、二进制状态与版本、结构化内容块，并沿用 proto 的兼容性治理。

2. **无状态单步，状态只在一个 Run 内有效。** 外部服务不保存任何跨步状态；需要的状态放进 `LoopStepResponse.state`（解码后至多 64 KiB，JSON 中 base64 的膨胀不计入），附外部服务填写的 `state_version`（ADR-0056），随这一步的 `AssistantMessage` 写入日志，同一 Run 的下一步原样带回。新的 Run 与重答（Redo）的第一步 `state` 为空。服务的任何实例都必须能只凭一次请求的内容完成这一步。`state` 不交给客户端：事件流对外剥离它（`internal/feed` 的对外视图），它只用于下一步请求。

3. **同一步可能被请求多次，以写入日志的那次为准。** Worker 在写入之前崩溃、被接管、提交冲突或等待内容安全恢复（ADR-0054）时，同一步会以相同或递增的 `attempt` 再次请求，带回的是**本 Run 最近一次写入日志的那一步**的 `state`，两次回答可以不同。外部服务**不得**按 `(run_id, attempt, turn)` 去重或缓存回答；框架内部按 Run 区分会话时用 `run_id`，不拼入 `attempt`。外部服务在自己代码里的副作用会因重复请求与重答而重复发生，这是它自己的责任；对用户与平台的影响一律经平台执行的调用（ADR-0041 第 2 条）。

4. **工具一律由平台执行，不合法的回答不写日志。** 回答中的调用只能指向本步请求 `tools` 中的工具。平台在写日志前校验回答：调用指向请求以外的工具、`state` 超过上限、响应或流式的行无法解析、包含未知强制约束、效果或授权语义、流式缺少最后一行，这一步作为失败处理，不写 `AssistantMessage`，与模型调用失败同口径计入 `MaxModelErrors`（同一 Attempt 连续出错的上限），之后重新请求。`loop.proto` 没有"调用结果"的字段，外部服务无从在协议中声称已经执行了调用；业务线在 AG-UI 等协议与 `loop.proto` 之间转换时，转换层须拒绝 `TOOL_CALL_RESULT` 一类事件。外部服务在自己的代码里做什么，平台管不到（ADR-0041），这一点不因协议而改变。

5. **平台侧的保证**
   - **调用与结果一一对应。** 同一 Run 中，上一步的每个调用在下一步请求中都有且只有一条结果，包括审批被拒、能力拒绝与执行失败；这些结果以 `is_error` 标记，文字是平台写的说明（现行措辞见 `internal/runtime/worker_calls.go` 的审批段），`loop.proto` 单独传 `is_error`，不靠文字前缀判断。
   - **调用 ID 由平台改写，按位置可映射。** 平台把回答中的调用 ID 改写为全局唯一 ID（与内置循环相同，`internal/runtime/worker_model.go` 的 `callModel`），之后的上下文都用改写后的 ID。下一步请求另给出"上一步"：该步回答中调用的原顺序、改写后的 ID 与对应结果（含 `is_error`）。依赖自身调用 ID 的框架（如 LangGraph 的中断）按位置映射，不必解析消息尾部。
   - **内容安全拦截即结束 Run。** 回答被内容安全拦截时，平台以拒答文本替换回复、丢弃调用并结束 Run（现行行为，`callModel` 的内容安全段），这一步的 `state` 不写入；同一 Run 不再有下一步。
   - **两步之间的输入排在结果之后，在途的输入排在这一步之前。** 两步之间到达的用户插话（`Steered`）、迟到的后台结果与取消、通话转写，都出现在 `messages` 中上一步的结果之后，外部服务不能假定 `messages` 以工具结果结尾。外部服务处理一步期间到达的插话，在日志中排在这一步的 `AssistantMessage` 之前（提交冲突后重试追加）；这一步没有调用时 Run 随即结束，插话由后续的 Run 处理，与内置循环相同。
   - **压缩不越过最近一步（新增）。** 现行压缩只保证闭合边界与"最新的一个事件保留原文"（`session.State.CanCut`、`runtime.pickCut`），最近一步之后有插话等事件时，最近一步可能整体进入摘要。由外部循环驱动的 Run，截断点不得越过本 Run 最近一条 `AssistantMessage` 之前。内置循环的压缩不变。

6. **AgentDef 的形态。** `loop: {server: <名称>}` 与 `model` 互斥。`context.scope: session`（默认）时必须配 `context.summary_model`，平台照常压缩；`scope: run` 时可以不配，Run 内超出窗口时 Run 失败。`instructions` 照旧作为 `system` 发给外部服务，外部服务可以不用它；`description` 仍是委托时的工具说明；Call 的语音模型独立配置（`call.model`），不受影响。能力白名单、`max_turns`、召回、委托限制等治理字段对外部循环同样生效。媒体（图片、音频）与给模型的请求相同的形态与上限交给外部服务（`Worker.inlineImages`）。

7. **只接同一信任域。** 外部循环的登记（`loops/*.yaml`）以 `(业务线, 名称)` 为键（与 MCP Server 相同，ADR-0060 第 5 条），只属于一条业务线，且只能是该业务线自己运营的服务：请求携带完整的上下文视图（含他人旁听中的话与设备的结果，ADR-0041 Consequences）。三方开发的 Agent 不作为外部循环接入：经出站能力接入（ADR-0048）；将来托管阶段三方开发者成为独立业务线时，也不能登记外部循环，只能用内置循环（重审条件）。循环按 Session 的业务线解析，启动时核对登记（2026-11-25，`cmd/yanshi/loops.go`）：AgentDef 指向的循环在任何业务线都没有登记，或业务线的 `agents.allow` 按名称列出了它却没有登记，启动失败；只经通配允许的只记警告。

8. **一致性套件是对接标准。** 内核提供黑盒的一致性套件（`looptest`），经 HTTP 驱动一个外部循环服务，覆盖：换进程恢复、同一步重复请求、attempt 递增、同一步多个并行调用、被拒与失败的结果、调用 ID 按位置映射、`messages` 不以工具结果结尾（插话、后台结果）、新 Run 与重答时 `state` 为空、中途压缩、状态上限、超时与不合法的回答、流式的最后一行。业务线的循环服务须通过它才能登记上线，与存储实现须通过一致性套件同理。内核同时提供 LangGraph 与 Pydantic AI 的参考适配（原型中的坑由适配处理：LangGraph 的并行调用不能用普通边直连 `ToolNode`，须用 `Send` 扇出或一次交出整组调用；Pydantic AI 的 AG-UI 或消息转换须保留平台的系统指令），见 [Python 接入](../../sdk/python/README.md)。
   2026-11-25 确定：套件是 Go 包 `internal/extloop/looptest`，以 `yanshi looptest -url <服务>` 运行，在 `make check` 中对一个进程内的 Go 参考循环运行（另有一组故意出错的变体，证明套件能查出它们）。黑盒的套件不掌握被测服务用的模型，只查格式就查不出上面那类框架转换错误，所以套件同时托管一个脚本化的 OpenAI 兼容模型，被测服务须能配置模型地址、在测试时指向它：套件据此既检查服务的回答，也检查框架交给模型的内容（系统指令、按位置配对的结果、插话）。参考适配是 `sdk/python` 下的 Python 包（uv 管理、锁定版本），由单独的 `make looptest-adapters` 启动适配并运行 `yanshi looptest`；它需要 Python 与联网安装依赖，与 `make verify` 一样不在 `make check` 中。

9. **内核内部的接缝。** `Worker.callModel` 中"调用模型"的部分抽成决策者接口：外层照旧负责上下文组装、工具解析与祖先交集、配额、调用 ID、内容安全与写日志；内置实现生成的请求逐字节不变，前缀缓存不退化。

## 与 AG-UI 的对应（非规范，供业务线转换）

| yanshi `loop.proto` | AG-UI 1.0 | 说明 |
|---|---|---|
| 一次 `LoopStepRequest` / `LoopStepResponse` | 一次 run（`RunAgentInput` → 事件流 → `RUN_FINISHED`） | 遇到平台工具即结束本次 run |
| `run_id`；`session_id`、`attempt`、`turn` | `threadId`；`forwardedProps` | AG-UI 没有 attempt 与 turn |
| `messages`、`tools`、`system` | `messages`、`tools`、`SystemMessage` | AG-UI 每条消息要求 `id`，由转换方派生 |
| `state`（字节）+ `state_version` | `state`（JSON）/ `STATE_SNAPSHOT` | 二进制须 base64 |
| NDJSON 增量行 | `TEXT_MESSAGE_CONTENT`、`REASONING_*` | |
| `tool_calls` | `TOOL_CALL_START/ARGS/END` | 转换层遇到 `TOOL_CALL_RESULT` 须拒绝（第 4 条） |
| 这一步失败 | `RUN_ERROR` | |

卡片、卡片动作、旁听片段、后台结果等结构化内容块在两边都须渲染为文字，结构化字段在外部服务一侧不可见（来源推导仍由平台从日志进行，不受影响）。

## Considered Options

- **线上协议采用 AG-UI 1.0 的子集**：生态框架（Pydantic AI、Agno、Mastra 等）可直接对接，流式事件现成；但协议与官方适配仍在快速演进，LangGraph 的官方适配不满足无状态与重复请求的要求，内核须跟随外部变动。语义对齐后，业务线自行转换的成本低（用户裁决，2026-11-24）。
- **同时支持自定义协议与 AG-UI**：一致性套件与故障面加倍，没有对应的需求。
- **允许外部服务自存状态**（例如 LangGraph 的持久 checkpointer）：协议更小，但状态不随 Session 删除，回放时拿不回当时的状态（ADR-0041 已否决）。
- **以 `(run_id, attempt, turn)` 为幂等键缓存回答**：接管时 attempt 递增，键对不上；同一键下返回旧回答还会错过插话后的新输入。
- **内容安全拦截后保留状态、让外部服务继续**：外部服务会基于被拦截的那步继续推理，而它看不到拦截发生；与内置循环一致地结束 Run 更简单。

## Consequences

- 不透明状态随回复原子提交。会话删除覆盖状态与派生投影。
- 外部循环按步计量，价格表须配置对应单价，启动时校验，避免绕过金额配额。
- 评测连接正在运行的外部服务。声明模型列表时可替换模型做对照，见 [评测指南](../guides/evaluation.md#3-运行)。
- 自带模型的缓存由外部服务负责，自报用量不计入平台报表或配额。声明 `loop.models` 后经内核网关调用的模型按平台记录计量并执行配额。

## 必须验证

- 模拟测试覆盖超时、非法响应、写入前崩溃、重复请求、迟到回答、审核等待与拦截。回放不得访问外部服务，状态随 Session 删除，禁止泄露给对外事件流。压缩后保留最近一步原文。提交、重试与接管见 [外部循环规约](../formal-verification/external-loop/)。
- 决策者接口重构后：`make check`、`make sim` 通过，`make eval` 无回归且"缓存命中"不退化。
- 参考适配通过 `looptest`；原型分支中的场景全部进入套件，并补上原型未覆盖的：LangGraph 的被拒与失败结果、调用 ID 改写后的按位置映射、`messages` 不以工具结果结尾。

## 重审条件

- AG-UI（或同类协议）出现稳定的版本承诺并被多数目标框架原生支持，业务线普遍要求直接对接时，重审第 1 条；
- 真实业务的状态超过 64 KiB，或需要跨 Run 的状态时，重审第 2 条；
- 需要三方开发的 Agent 作为外部循环接入（含托管阶段的三方业务线）时，重审第 7 条（同时与 ADR-0048 一并修订）。
