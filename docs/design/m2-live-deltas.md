# M2 跨进程实时增量

> 状态：已实现（当前代码基线）· **目标架构演进方向见 [内核与业务线架构](./kernel-business-architecture.md) 与 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)（2026-11-29）** · 依赖：[M0 核心原语](./m0-core-primitives.md) §5 · ADR-0013 · 契约：`AttemptStarted.live_endpoint`
>
> **架构方向调整（2026-11-29，以 ADR-0073 为准）**：现行按 `(run_id, attempt)` 尽力拉取与 `AttemptStarted.live_endpoint` 耦合属迁移前技术选择；按新架构，实时流纳入 L0 模型流网关与双工边缘通道统一治理，须补齐单调流代次（`generation`）、片段序号、终端确认证据及网关拒收旧代次机制，并与取消三层拆分（端侧停播 / 网关停发 / 远端停算）对齐。

## 1. 交付语义

模型的 token 增量经 Session 级的 `live.Bus` 扇出。单进程直接订阅本地总线，跨进程由订阅方从执行进程拉取。增量尽力交付，以 `run_id` 为流标识，并带有代次和片序，由随后提交的完整事件覆盖。停止指定代次的控制帧必须送入订阅队列，控制队列耗尽时关闭连接。晚加入的会话客户端见[多端双工通道](./m3-duplex-channel.md) §4。

本地总线在草稿结束后只保留最近 4096 条流代次或删除水位，拦截近期迟到的旧片，空 Session 立即卸载。各进程通过删除记录观察者清除本地草稿、水位与排队帧，从冷缓存准入时复查删除记录。

## 2. 方案：从执行进程直接拉取

```
客户端 ──SSE──▶ 进程 B（httpapi.stream）
                 ├─ 已提交事件：读日志（不变）
                 └─ 增量：peer.Bus.Subscribe
                       ├─ 本进程 MemBus
                       └─ 跟随日志：当前 Attempt 的 live_endpoint = A → GET A/internal/v1/live/{session}
进程 A：Worker ──Publish──▶ 本进程 MemBus ──▶ peer.Handler（逐行 JSON）
```

- **地址记在 Attempt 上。** Worker 开始 Attempt 时，在 `AttemptStarted.live_endpoint` 中写入本进程的内部地址。一个 Attempt 只存在于一个进程的生命周期内，所以这个地址准确指明了"此刻谁在产生这个 Run 的增量"。不需要额外的服务注册表或心跳。单进程内存模式下该字段为空。
- **订阅方跟随日志。** 订阅者读取该 Session 的日志，找到活跃 Run 的最新 Attempt：
  - Run 处于 running 状态、地址非空、且不是本进程时，连接该地址拉取增量；
  - 出现新的 Attempt（接管或恢复）时，切换到新地址；
  - Run 挂起或进入终态时，断开连接。
  - 连接断开但 Attempt 没变时，按退避间隔重连。执行进程崩溃后，在接管者的 `AttemptStarted` 出现之前，增量是中断的。
- **内部接口与对外 API 分开监听。** 内部接口在独立的 `-peer-addr` 上监听，可以配置共享令牌（`YANSHI_PEER_TOKEN`）。对外 API 输出事件时会清除 `live_endpoint`，不向客户端暴露内部地址。

## 3. 扩展性

- 订阅进程内，同一 Session 的 SSE 和 Connection 共用一条上游连接，最后一个订阅者取消时断开。
- PostgreSQL 保存定位执行进程的 Event，token 增量走进程间连接。

## 4. 暂不做

- **消息中间件实现**：`live.Bus` 是接口。将来如果私有化环境里已有 NATS 之类的组件，可以再提供一个实现。

## 5. 测试

- `peer` 包：两个"进程"共享同一个内存日志，验证：增量能跨进程送达；Attempt 切换到其他进程后，订阅跟着切换；挂起后停止拉取；令牌校验生效。
- e2e：`TestCrossInstanceOnPostgres` 中，API 实例本身没有 Worker，验证它的 SSE 能收到执行实例产生的增量。

## 6. HTTP SSE 帧

`GET /v1/sessions/{id}/stream` 的 `event` 帧以事件序号作 `id`，用于 `Last-Event-ID` 续传。实时 `delta` 与 `stream_cancelled` 帧均无 `id`。

- `event: delta` 的 `data` 是单行 JSON。字段包括 `session_id`、`run_id`、`attempt`、`after_seq`、`stream_id`、`generation`、`chunk_seq`，以及适用的 `text`、`reasoning`、`snapshot`、`end`。`generation` 与 `chunk_seq` 沿用 JSON 整数形状，客户端应以无损整数解析代次。快照片序为已覆盖的最后一片，正常结束帧使用下一片序号。
- `event: stream_cancelled` 的 `data` 使用 `StreamCancelled` 的 protojson 形状，包括 `stream_id`、十进制字符串 `generation`、`cancel_id`、`reason`。客户端应停止并清除对应代次；慢订阅者若无法接收控制帧，连接会结束。[ADR-0076](../adr/0076-stream-generation-and-playback-evidence.md)
