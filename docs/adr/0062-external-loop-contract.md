---
status: accepted
---

# 外部循环 v1 单步契约与一致性套件

2026-12-13 整理。以下单步约束适用于 原 v1 外部循环（已按 ADR-0080 退役）。原生 v2 使用[统一执行协议](../../proto/yanshi/v2/execution.proto)，以协商的执行能力为准。两者的受管副作用均遵循 [ADR-0041](0041-external-loops-decide-platform-acts.md) 和 [ADR-0073](0073-kernel-business-layering-and-interaction.md)。

## 决定

1. **协议独立于业务框架。** 使用 Protobuf 描述尝试、步次、带版本的二进制状态及结构化内容块。HTTP 传输使用 protojson，流式草稿见 [ADR-0056](0056-replaceable-context-strategy-and-streaming-loops.md)。v1 解析器会忽略未知 JSON 字段，扩展只能表达可选信息。强制约束、效果和授权语义必须显式协商，无法识别时拒绝执行。

2. **无状态单步，状态只在一个 Run 内有效。** 外部服务不保存任何跨步状态；需要的状态放进 `LoopStepResponse.state`（解码后至多 64 KiB，JSON 中 base64 的膨胀不计入），附外部服务填写的 `state_version`（ADR-0056），随这一步的 `AssistantMessage` 写入日志，同一 Run 的下一步原样带回。新的 Run 与重答（Redo）的第一步 `state` 为空。服务的任何实例都必须能只凭一次请求的内容完成这一步。`state` 不交给客户端：对外事件流只投影授权字段，它只用于下一步请求。

3. **同一步可能被请求多次，以写入日志的那次为准。** Worker 在写入之前崩溃、被接管、提交冲突或等待内容安全恢复（ADR-0054）时，同一步会以相同或递增的 `attempt` 再次请求，带回的是**本 Run 最近一次写入日志的那一步**的 `state`，两次回答可以不同。外部服务**不得**按 `(run_id, attempt, turn)` 去重或缓存回答；框架内部按 Run 区分会话时用 `run_id`，不拼入 `attempt`。外部服务在自己代码里的副作用会因重复请求与重答而重复发生，这是它自己的责任；对用户与平台的影响一律经平台执行的调用（ADR-0041 第 2 条）。

4. **只接受合法回答。** 工具必须在本步授权清单内。状态超限、格式错误、流式终帧缺失或追加非空内容等均按失败处理，不写 `AssistantMessage`。连续出错受 `MaxModelErrors` 限制。外部服务只提议调用，转换层须拒绝 `TOOL_CALL_RESULT` 等自报执行结果。

5. **平台侧的保证**
   - **调用与结果一一对应。** 同一 Run 中，上一步的每个调用在下一步请求中都有且只有一条结果，包括审批被拒、能力拒绝与执行失败；这些结果以 `is_error` 标记，文字是平台写的说明，`loop.proto` 单独传 `is_error`，不靠文字前缀判断。
   - **调用 ID 由平台改写，按位置可映射。** 平台把回答中的调用 ID 改写为全局唯一 ID，之后的上下文都用改写后的 ID。下一步请求另给出"上一步"：该步回答中调用的原顺序、改写后的 ID 与对应结果（含 `is_error`）。依赖自身调用 ID 的框架（如 LangGraph 的中断）按位置映射，不必解析消息尾部。
   - **内容安全拦截即结束 Run。** 回答被内容安全拦截时，平台以拒答文本替换回复、丢弃调用并结束 Run，这一步的 `state` 不写入；同一 Run 不再有下一步。
   - **不依赖消息尾部配对。** 插话、后台结果和通话转写都可能排在工具结果之后。在途插话可能先于本步回复落盘。以 `previous` 按位置关联调用。
   - **压缩保留最近一步。** 截断点须在本 Run 最近一条 `AssistantMessage` 之前，避免插话把下一步仍需的原始调用和结果挤入摘要。

6. **上下文与治理。** `loop.server` 与 `model` 互斥。`context.scope: session` 须指定摘要模型。`scope: run` 可省略，省略时超窗即失败。指令、委托说明、媒体和通话模型沿用各自配置。能力白名单、轮数上限、召回与委托限制同样生效。

7. **只接同一信任域。** 以业务线和名称登记自营服务，按 Session 所属业务线解析。业务线对收到的上下文承担保留与删除责任，登记不等于取得披露权限。启动校验见 原 v1 外部循环启动校验（已按 ADR-0080 退役，见 `internal/kernel/target`）。三方 Agent 走 [ADR-0048](0048-third-party-agents.md) 的出站能力。

8. **一致性套件是对接标准。** 登记上线前通过 [looptest](../../internal/testkit/conformance/)。套件使用脚本模型同时核对回答和模型实际收到的系统指令、插话、调用与结果，覆盖换进程、重复、接管、压缩、状态上限、失败与流式终帧。参考[Python 适配](../../sdk/python/README.md)。
9. **保持内置循环行为。** 可替换的决策者不能跳过授权交集、配额、调用 ID 归一化、审核和原子提交。验证内置路径的请求字节和缓存命中率。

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

- **线上协议采用 AG-UI 1.0 的子集**：生态框架（Pydantic AI、Agno、Mastra 等）可直接对接，流式事件现成；但协议与官方适配仍在快速演进，LangGraph 的官方适配不满足无状态与重复请求的要求，内核须跟随外部变动。语义对齐后，业务线自行转换的成本低。
- **同时支持自定义协议与 AG-UI**：一致性套件与故障面加倍，没有对应的需求。
- **允许外部服务自存状态**（例如 LangGraph 的持久 checkpointer）：协议更小，但状态不随 Session 删除，回放时拿不回当时的状态（ADR-0041 已否决）。
- **以 `(run_id, attempt, turn)` 为幂等键缓存回答**：接管时 attempt 递增，键对不上；同一键下返回旧回答还会错过插话后的新输入。
- **内容安全拦截后保留状态、让外部服务继续**：外部服务会基于被拦截的那步继续推理，而它看不到拦截发生；与内置循环一致地结束 Run 更简单。

## Consequences

- 不透明状态随回复原子提交。会话删除覆盖状态与派生投影。
- 外部循环按步计量，启用金额配额时价格表须配置对应单价，启动时校验，避免绕过金额配额。
- 评测连接正在运行的外部服务。声明模型列表时可替换模型做对照，见 [评测指南](../guides/evaluation.md#3-运行)。
- 自带模型的缓存由外部服务负责，自报用量不计入平台报表或配额。声明 `loop.models` 后经内核网关调用的模型按平台记录计量并执行配额。

## 必须验证

- 模拟测试覆盖超时、非法响应、写入前崩溃、重复请求、迟到回答、审核等待与拦截。回放不得访问外部服务，状态随 Session 删除，禁止泄露给对外事件流。压缩后保留最近一步原文。提交、重试与接管见 原外部循环规约（已按 ADR-0080 退役，统一见 [统一提交与效果](../formal-verification/unified-commit-effects/)）。
- 改动单步契约时同步套件与 Python 参考适配，验证多调用、拒绝、失败、ID 映射和插话。验证范围见[开发约定](../../AGENTS.md)。

## 重审条件

- AG-UI（或同类协议）出现稳定的版本承诺并被多数目标框架原生支持，业务线普遍要求直接对接时，重审第 1 条；
- 真实业务的状态超过 64 KiB，或需要跨 Run 的状态时，重审第 2 条；
- 需要三方开发的 Agent 作为外部循环接入（含托管阶段的三方业务线）时，重审第 7 条（同时与 ADR-0048 一并修订）。
