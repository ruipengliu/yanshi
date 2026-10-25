# 外部循环接入

外部循环由业务线提供 HTTP 服务，每一步只返回回复与调用请求；工具执行、能力白名单、审批、Memory 写入闸门、内容安全、上下文压缩与 Session 删除仍由平台负责（[设计](./design/m5-inputs-triggers-loops.md) §7，ADR-0041）。

## 1. 登记与启用

在 `serve -loops` 指定的目录（默认 `loops/`）中放一份 YAML：

```yaml
name: xinli-loop
business_line: xinli
url: https://xinli.internal/loop/step
headers:
  Authorization: "Bearer ${XINLI_LOOP_TOKEN}"
timeout: 30s
data_policy_accepted: true
```

名称只用小写字母、数字与连字符，最长 24 字节。同一目录内名称不能重复；未知字段、负时限、缺失的环境变量与无效地址会阻止启动。目录不存在表示没有登记。凭证用环境变量注入；请求不跟随重定向。只允许本业务线使用，配置错误使 Run 失败，不会把请求发到其他业务线。

`data_policy_accepted: true` 确认业务线承担完整上下文的保留与删除义务：服务会收到旁听中他人的话、Memory 与设备结果，范围比 MCP 参数大。服务不应保存超出 `state` 的副本；自行保存的副本、日志与备份须遵守 Session 的保留与删除要求，不把内容写入普通访问日志。

在 AgentDef 中启用：

```yaml
loop:
  server: xinli-loop
model: ark/doubao-seed-2-1-lite-260915:minimal
```

`model` 仍然必填，供上下文压缩使用，可以用 `context.summary_model` 单独指定。未声明 `loop` 的 AgentDef 使用内置循环。第一版不提供流式增量，客户端收到完整的已提交回复。

## 2. HTTP 契约

契约由 [`loop.proto`](../proto/yanshi/v1/loop.proto) 定义。平台向登记 URL 发出 `POST`，请求与响应均为 protobuf JSON（`Content-Type: application/json`）。平台发送 camelCase 字段名，解析响应时也接受 snake_case；`bytes` 是 base64，`inputSchema` 是 JSON Schema 对象。

请求包含 `sessionId`、`runId`、`attempt`、`turn`、`endUser`、`agent`、`system`、`messages`、`tools` 与 `state`：

- `turn` 从 1 开始，只有输出写入 Event 日志后才前进；`attempt` 随 Worker 接管改变。
- `messages` 与内置循环使用相同的上下文视图，已经召回与压缩；角色为 `user`、`assistant`、`tool`，工具结果用 `toolCallId` 对应调用。
- `tools` 经过能力白名单过滤，按名称排序；外部循环不能扩大授权。
- `state` 是本 Run 上一步已提交的状态，第一步为空；它不进入 `messages` 或客户端事件流，跨 Run 不继承。

请求还带 `X-Yanshi-Business-Line`、`X-Yanshi-End-User`、`X-Yanshi-Session`，身份来自平台，覆盖登记中对这些头的设置。业务线应验证登记的凭证。

服务返回 HTTP 200 与 `LoopStepResponse`。请求工具的示例：

```json
{
  "toolCalls": [{"capability": "captures", "argumentsJson": "{\"after\":\"new\"}"}],
  "state": "MQ=="
}
```

平台执行工具后，下一步带回结果与 `state`。完成时返回没有调用的回复：

```json
{"content": [{"text": {"text": "已整理好这段交谈。"}}]}
```

`toolCalls` 为空表示 Run 完成；平台重新分配调用 ID，不信任服务给出的 `callId`。参数须是 JSON 对象。回复只接受文字与本 Session 的 `artifact://` 引用，工件元数据由平台填写。内联字节、外部链接、其他 Session 的工件，以及 Card、Capture、UIContext、后台调用结果等平台专属内容会被拒绝。

响应正文至多 8 MiB，解码后的 `state` 至多 64 KiB。状态与回复在同一条 `AssistantMessage` 中落盘，由投影与快照保存，随 Session 日志与快照删除；没有另建状态库。输出被内容安全拦截时，只记录拒答、丢弃调用与该步状态。

## 3. 重试与恢复

- HTTP 失败、超时或无效响应不推进步骤，下一 Step 重试；连续失败达到 `StepErrorBudget`（默认 2 分钟）使 Run 失败。
- 请求被处理但输出尚未写入日志时，Worker 可能崩溃。同一步可以再次请求，回答可以不同，以写入日志的那次为准。服务可以按 `(run_id, attempt, turn)` 去重；接管后的新 Attempt 带不同的 `attempt`，可能从同一 `turn` 继续。
- 输出已提交后，接管者处理待执行的工具，再请求下一步；日志回放不访问服务，压缩不会清除 `state`，`max_turns` 照常限制已提交的步骤数。
- 中断、关闭、删除或被其他 Worker 接管时，在途请求被取消，旧回复不能越过 Attempt fencing。
- 外部服务只返回决定。它自行产生的副作用不受平台审批、去重与恢复保障。

## 4. 计量与配额

成功返回后、写日志前记一条 `kind: loop` 的用量，模型栏为 `loop/<登记名>`，不记 token；外部服务的模型由业务线计量，平台照常计量压缩摘要。

```yaml
currency: CNY
loops:
  xinli-loop:
    per_step: 0.001 # 示例值，元 / 步，部署时按约定填写
```

`GET /v1/usage` 的 `loop_steps` 是外部步骤数，与 token、沙箱时间分开。任一业务线开启配额时，循环及压缩模型都须显式配置价格，零价也须登记；每步之前照常检查配额。成功调用后 Event 追加失败仍计量，回放不重复计量。

指标为 `yanshi_loop_step_duration_seconds{outcome}` 与 `yanshi_usage_cost_micros_total{kind="loop"}`。指标与普通日志不记录上下文、状态、参数或响应正文。

## 5. 验证

`internal/loop` 检查真实 HTTP 契约、业务线隔离、时限、异常响应与重定向；Worker 测试检查接管、回放、审批、白名单、工件归属与输出审核。模拟测试注入超时、错误、重复请求和追加前后故障，用原始日志独立核对下一步状态，并比较内存与 PostgreSQL。

`internal/e2e.TestExternalLoopHTTP` 通过真实网关与 HTTP 往返完成工具调用，检查重试与客户端状态过滤。评测的 `external_loop: true` 使用真实 HTTP 的参考服务调用同一被评测模型；`capture-daytime-external-loop` 与 `capture-daytime-trigger` 使用同样的业务断言，覆盖两次自动整理与深夜汇总。报告单列外部步数，外部模型的 token 与缓存不计入平台统计。
