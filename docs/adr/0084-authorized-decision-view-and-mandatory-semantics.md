# ADR-0084：授权决策视图、强制语义生命周期与外部结果信任下限

- **状态**：已接受
- **日期**：2026-12-24
- **等级**：一级（决策披露、协议准入与外部证据来源）
- **相关决定**：局部修订 [ADR-0002](0002-device-as-node.md)、[ADR-0073](0073-kernel-business-layering-and-interaction.md) 与 [ADR-0080](0080-pure-l0-v2-single-track-and-five-layer-architecture.md)。沿用 [ADR-0081](0081-authoritative-capability-scope-and-target-binding.md) 的目标绑定和 [ADR-0082](0082-controlled-dispatch-and-receiver-authorization.md) 的受控执行边界。

## 背景

同一执行既可由 Worker 调用远端 Decider，也可由服务端经 HTTP 拉取决策输入。任一路径少做一次披露检查，都可能泄露已封读的快照或结果正文。对端理解协议字段、获准执行命令和有权证明内容来源是三项独立的保证。

## 决定

### 1. 两个入口共用授权决策视图

[Worker](../../internal/kernel/runtime/execution_v2.go) 与 [HTTP 入口](../../internal/gateway/httpapi/execution.go) `POST /v2/sessions/{id}/executions/{exec_id}/decide` 共用[目标选项与请求构造](../../internal/kernel/wiring/kernel_execution.go)。HTTP 要求服务身份或无限制访问权，并核对 Session 归属，缺少授权请求构造器时拒绝，响应设置 `Cache-Control: no-store`。

[BuildDecideRequest](../../internal/kernel/service/execution_decide.go)检查删除、执行状态与调用预算，固定事实上界，只提供本执行的精确恢复状态。请求包含增量事实、被替代区间、有效摘要、效果结果视图以及目标允许的模型与能力。构造完成后复查删除。

两个入口均经 [AuthorizeDecideRequest](../../internal/kernel/runtime/decide_disclosure.go) 按业务线和目标裁决披露。Worker 经提交屏障冲突防抖后，必要时重建请求并再次授权。

- 历史与精确恢复快照是必需输入。构造和披露时均核验快照引用的会话归属、封读和来源撤回。[保留型快照](../../internal/kernel/artifact/artifact.go)经 `StatSnapshot` 核对名称、媒体类型、大小和摘要派生的不可变 ID，不能作为普通附件列举、下载或跨会话复制。缺失或来源已撤回时，构造请求返回 `ErrSourceErased`。
- 效果证据正文逐项授权。正文披露被拒时移除 `inline_body`，置 `inline_omitted` 并保留引用。快照不可用则拒绝整个视图。取消、超时和可识别的分片或数据库不可用错误向上传递。

### 2. 强制语义从协商到派发均有明确归属

1. [目标目录](../../internal/kernel/wiring/target_adapter.go)构造远端循环时，非空 `RequiredMandatoryKinds` 必须配有 `ExecutionMandatory` 验证器。[客户端](../../internal/kernel/decider/client.go)在发送前校验事实约束，[协商](../../internal/kernel/decider/negotiate.go)要求双方支持的强制种类集合一致。
2. [严格解码器](../../api/yanshi/v2/strict_decode.go)校验 JSON、二进制提案和 NDJSON 终帧中的提案。未知字段、未知或未指定的效果类型一律拒绝。提案与意图上的强制约束须有种类、非零版本，且验证器须认可其语义和值。[服务提交](../../internal/kernel/service/execution_proposal.go)对已构造的提案也重新编码并校验。
3. [披露预检](../../internal/kernel/service/effect_disclosure.go)合并提案、意图与来源约束。提案和意图声明在解码与预检时解释，派发复核保留来源继承的强制约束。[事实投影](../../internal/kernel/service/execution_fact.go)剥离内核专用的效果披露和继承披露约束。
4. [效果规划](../../internal/kernel/service/execution_effect.go)拒绝带有 `source_binding`、非空 `model_params_json` 或类型为 `EFFECT_KIND_STREAM_COMMAND` 的意图。协议保留字段不代表执行语义已实现，不能据 [ADR-0075](0075-source-bound-writes.md) 的来源绑定设计放宽裁决。

Python 的 [Decider](../../sdk/python/src/yanshi/decider.py) 与[循环服务](../../sdk/python/src/yanshi_loop/server.py)在 v2 协商和决策入口复用 [load_json 与 decode_message](../../sdk/python/src/yanshi_loop/v2.py)，拒绝重复键、未知字段、同字段的重复别名与冲突的 `oneof` 分支。

### 3. 回执归属与内容来源分开裁决

- **Node 与 Sandbox** 的[在线回执](../../internal/kernel/service/node_results.go)与[迟到回执](../../internal/kernel/service/effect_dispatch.go)汇入 `recordNodeEffectResult`。拒绝端侧提交平台专属的 `Attested` 内容块，写入证据时统一设置 `Untrusted: true`。成功回执不能提升正文的可信度。
- **MCP** 普通结果按不可信处理。仅[同业务线且登记说话人证明的服务](../../internal/extensions/mcp/mcpcap/mcpcap.go)可通过 `yanshi/page` 提供结构化页，丢弃随附的自由内容。[页校验](../../internal/extensions/mcp/mcpcap/page.go)检查字段、页型、引用顺序、说话人、时间与分页预算。[派发边界](../../internal/kernel/wiring/effects_dispatch.go)复核后按说话人推导来源，有任一非 EndUser 片段即保留不可信标记，有片段的页均禁止向第三方 A2A 披露。
- **跨线授权列举**受当前权限约束。[grant.Authority.List](../../internal/kernel/grant/grant.go)核对 EndUser 与业务线归属，启用身份域查询时要求双方均已登记且同属一个非空身份域，并检查双方注销屏障。允许显示的记录包含已撤销或过期的审计历史，不能据此授予读取权。

## 替代方案与代价

分入口拼装请求容易让权限检查随实现分叉。统一视图增加来源复查和逐项证据检查的开销。整包拒绝可简化实现，却会让一项不可披露的可选正文阻断恢复。允许证据只交付引用，调用方须识别正文省略标记。

## 重审条件

- 同一授权状态下两个入口披露范围不同，或已封读快照、已注销主体的授权仍可见。
- 新强制语义需要跨步重新解释，或准备启用当前拒绝的契约字段或效果。
- 出现新的可信内容证明来源，或未通过校验的外部结果可提升来源权限。
