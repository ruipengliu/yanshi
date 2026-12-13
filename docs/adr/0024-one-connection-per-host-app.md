---
status: accepted
---

# 每个 HostApp 实例一条 Connection，兼任 Node 与会话客户端

HostApp 用一条 WebSocket 承担控制面与事件流，复用身份、令牌过期、保活与重连逻辑。它可作为 Node 声明能力并执行调用，也可订阅 Session、提交输入与审批。会话客户端与 HTTP/SSE 共用 `service` 和 `feed`。持久交互的恢复与防重见 [ADR-0077](0077-durable-interactions-and-input-acceptance.md)。

Call 媒体也经该连接转发（ADR-0027），流代次、缺口与播放回报按 [ADR-0076](0076-stream-generation-and-playback-evidence.md) 协商。若另设媒体通道，须从这条 Connection 派生鉴权和生命周期。

## Consequences

- Node 角色变成可选：`Hello.client_only` 的连接不登记为 Node，网页等端也可以接入。
- 会话客户端的慢操作（内容安全检查）不能阻塞同一连接上的设备结果，所以请求并发执行，并按连接限流。
- 协议向后兼容：只新增消息与字段，旧 SDK 不受影响。
- 帧编码跟随 Hello（protobuf 或 protojson），网关要同时支持两种编码。

## 重审条件

（2026-11-14 补充）任一出现即重新评估：

- 除 Call 的实时媒体之外，仍需要第二条长连接（例如推送唤醒后的连接恢复成本不再是主要约束，或某类流量与控制面互相阻塞）；
- 为弱网另开媒体通道时：在设计它的 ADR 中写明它与这条 Connection 的鉴权、生命周期关系。
