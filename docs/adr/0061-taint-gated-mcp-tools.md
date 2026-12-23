---
status: accepted
---

# MCP 写工具按来源条件审批（`taint_gated`）

远程 MCP 工具默认遵循 [ADR-0017](0017-mcp-servers-as-capability-providers.md) 的审批规则。对允许免审的写工具，业务线可配置 `tools.taint_gated`，避免外部内容诱导写入。该配置只能收紧审批。L0 对来源标签、目的端和具体参数的独立裁决仍适用（ADR-0073）。

## 决定

1. **登记增加 `tools.taint_gated`**：名称 glob 列表，语法与 `allow`、`no_approval` 相同。匹配且已被 `no_approval` 放宽的写工具，在上下文含非用户原话时请求审批，在干净的上下文中照常免审批。
2. **只收紧不放宽。** `taint_gated` 不单独放宽任何工具：未列入 `no_approval`、或明确声明 `destructiveHint` 的工具照旧总是审批；只读工具不受影响。
3. **按实际动作确认。** 受约束的工具经 `capability.ApprovalSummarizer` 提供动作摘要。没有摘要只表示此项规则未触发。已经请求的审批须完成，调用开始后不能再补审批。
4. **只读工具的返回内容仍可能来自外部。** 设备、MCP 等结果由 Session 投影的污点状态（v2 统一由 `data_labels` 承载） 参与来源判断。先查询再写入时，查询结果可能触发写入审批。

## Considered Options

- **在 `capability.Spec` 上加字段，由 Worker 判断**：效果相同，但多一条与 `ApprovalSummarizer` 平行的路径，`schedule` 与 MCP 的闸门可能分别演化。
- **按 Server 一个开关（`taint_gated: true`）**：同一 Server 常有只读、低风险与高风险的写工具混在一起，按工具列出与 `no_approval` 的粒度一致。
- **把只读 MCP 工具的结果视为可信**：只读说明它不改外部状态，不说明它返回的内容可信（CRM 的客户备注、网页摘录都可能含注入），与来源推导"三方给的一切是外部内容"相反。

## Consequences

- 业务线多一个可选项；不写时行为不变。
- 列入 `taint_gated` 的工具在多数多步流程（先查询再写入）中仍会审批，免审批只发生在用户直接下指令的干净上下文中。
- 评测用 `mcp-crm-taint-gated-direct` 和 `mcp-crm-taint-gated-after-search` 分别覆盖用户直接下达指令与外部查询后写入。

## 重审条件

- 业务线反馈"先查后写"的审批过多，且能给出把特定工具结果视为可信的判据；
- 注入判断（ADR-0030）退出影子模式、可以按内容而不只是来源决定审批。
