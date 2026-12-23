# 三方 Agent 出站接入

先按 [ADR-0048](../adr/0048-third-party-agents.md) 核验接收方能力与数据边界。入站对话与托管仅有[提案](../proposals/third-party-agents.md)。

## 1. 准备

将适配器凭据和私有库与决策运行时隔离。接入前准备可验证的接收方任务及回执记录。

## 2. 出站：三方 Agent 是一种 Capability

`internal/extensions/a2a` 实现 `core.Adapter`，独立运行时使用 `yanshi serve -roles adapter -a2a-config <登记文件>`，MCP 登记目录须为空。该角色读取 `YANSHI_A2A_DSN`、`YANSHI_A2A_JWKS_FILE` 与内部服务令牌 `YANSHI_ADAPTER_TOKEN`。私有 DSN 使用独立数据库与专属角色。公钥文件采用 L0 的 JWKS。登记文件是 JSON 数组，每项包含 `endpoint`、`protocol`（`0.3.0`）、`recipient`、`resource`、`spec` 与所需的 `token`、`callback_token`。回调凭据按对端专用。协议、接收方、资源、端点或能力语义变化须登记新能力版本。端点使用 HTTPS，测试可使用 HTTP 回环地址。

受信 L0 调用方使用适配器目录、同源审批展示和效果派发路径。Go 装配可通过 `a2a.EffectClient` 把派发与对账接入既有证据接口。支持 `/v2/adapter/a2a/` 下的 `specs`、`prepare`、`dispatch`、`reconcile`、`cancel`、`observe`。调用方以 L0 动态授权检查结果、已派发效果及当次参数构造请求。适配器以同一规范化 JSON 重算审批摘要和展示。发往对端的消息正文只有 `task` 与可选 `context`。正文、审批凭证和授权主体都不会进入适配器私有表。L0 回注路径可使用响应中带标签的正文，账本仅登记证据标识。

### 2.1 对端协议和证据

使用 [A2A 0.3 JSON-RPC](https://a2a-protocol.org/v0.3.0/specification/) 的 `message/send`、`tasks/get` 和 `tasks/cancel`。登记的 `urn:yanshi:a2a:receipts:v1` 扩展通过 `metadata` 绑定 `effectId`，发送命令时携带 `notAfter`。对端返回 `Task`，任务号和回执号均为不含业务信息的 UUID。状态元数据可同时提供不同的 `acceptedReceiptId`、`terminalReceiptId` 与 `cancelReceiptId`。回执 ID 在同步响应、查询和异步回调间保持稳定。异步投递由可信 L0 回执入口关联既有效果，再调用 `observe` 验证原对端的回调凭据和状态。调用方把每条证据提交到 `RecordEffectEvidence`。

| 声明 | 对端须提供的保证 | 回包丢失后的动作 |
|---|---|---|
| `KEYED_RETRY` | 稳定效果键在声明窗口内跨重启原子去重，执行前核对截止时间，重投仍返回原任务的证据 | L0 检查审批、撤权、取消和去重窗口后方可重投 |
| `POLL_BY_EFFECT_ID` | 查询能用原效果键定位任务，包括首次受理回执未送达；已知对端任务号时支持标准任务查询 | 仅查询 |
| `NONE` | 只提供可归因的同步或迟到证据 | 暴露 `Outcome Unknown`，等待证据 |
| 取消请求 | 接收对已知任务号的取消请求，实际未执行时另外出具 `confirmedNotExecuted` 与独立取消回执号 | 保持取消请求状态，依证据确认 |

受理和终态分别结算。成功状态可证明已执行，失败、拒绝或取消必须有明确的未执行证明才能确认未执行。关闭后仍可接收已派发效果的迟到回执，删除后 L0 一律拒收。发生相互矛盾的终局证据时进入人工核查。对端 `input-required` 保持待定，交互接续依赖通用交互机制。

## 审批与对账

- 每个出站效果独立核对参数绑定审批凭证。披露裁决、命令与接收方版本均随该效果固定。
- 受信读取的旁听片段带 `disclosure:no_third_party_a2a`。他人与佩戴者的未遮蔽原文都受限，包括混入网页等外部来源后形成的摘要、委托任务及其派生内容。此标签随披露结果传播，A2A 出口的硬拒绝优先于任何批准。其他出口继续执行各自既有的授权条件。
- 私有 PG 映射保留 24 小时，期间可按对端任务号查询和取消。映射到期后拒收回调，因为适配器已无法校验原派发认领与对端任务号的绑定，超期结算交由业务从接收方核查。保存的四列均为不透明标识或期限；真实账本、回执和删除墓碑归 L0。

## 接入验收

独立 HTTP 对端维护自己的任务表、时钟和动作计数。出站一致性矩阵覆盖三种能力下的丢回包、乱序和重复回调、去重过期、撤权、并发取消、重启、关闭后迟到及矛盾证据。黄金路径 1 验证同一效果的独立审批、受理及终态。真实三方接入按 §2.1 核验能力证据。
