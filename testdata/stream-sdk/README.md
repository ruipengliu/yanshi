# 流协议向量

每个 `.bin` 是一条完整的 protobuf WebSocket 帧，文件名前缀表示方向（`GatewayMessage` 或 `NodeMessage`）。测试中的假网关会替换通话 ID，保留载荷。

| 场景 | 向量 |
|---|---|
| 旧端 × 旧网关或新网关的降级输出 | `node-hello-legacy`、`gateway-welcome-legacy`、`*-legacy` |
| 新端 × 旧网关 | `node-hello-modern` 或 `node-hello-receive` 与 `gateway-welcome-legacy` |
| 新端 × 新网关 | `node-hello-modern/receive`、`gateway-welcome-modern/receive` 与 `gateway-ready-modern/receive` |
| 草稿代次切换与取消 | `gateway-draft-*`、`gateway-cancel-draft`，流 ID 为 `run` |
| 通话代次、片序、缺片与取消 | `gateway-audio-*`、`gateway-text-*`、`gateway-done-*`、`gateway-cancel-voice`，流 ID 为 `voice` |
| 端侧控制与累计回报 | `node-interrupt-*`、`node-ack-*`，先观察到缺片 2，收到总代片数后再补上缺片 4–5 |
