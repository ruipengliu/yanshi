---
status: accepted
---

# 设备即节点：端侧能力经嵌入 HostApp 的 SDK 暴露

- **相关决定**：[ADR-0073](0073-kernel-business-layering-and-interaction.md)、[ADR-0081](0081-authoritative-capability-scope-and-target-binding.md)、[ADR-0082](0082-controlled-dispatch-and-receiver-authorization.md)、[ADR-0084](0084-authorized-decision-view-and-mandatory-semantics.md)。

> **修订（2026-12-23，[ADR-0082](0082-controlled-dispatch-and-receiver-authorization.md)）。** Node 与 Mobile 启动受控动作前须验签、核对命令并在线复核。离线仅允许补传已完成的历史回执。

> **边界补充（2026-11-29，[ADR-0073](0073-kernel-business-layering-and-interaction.md)）**：设备 Node 在新架构中归属**能力适配器**；端侧能力声明须随演进显式提供“幂等 / 可查询对账 / 取消”证据能力，回执丢失且无法对账时须暴露 `Outcome Unknown` 态由业务决断；高危审批须采用参数绑定凭证，禁止伪幂等盲目重派。

手机和电脑上的本地能力，由嵌入业务线 HostApp 的 yanshi SDK 以 Node 身份主动连接云端并声明 Capability 来提供（电脑端同样以 App 形态存在），而不是由一个统一的 yanshi 独立客户端提供。对 Agent 而言，Device 上的 Capability 与云端 Sandbox、云服务的 Capability 是同一种东西，由能力路由统一处理在线状态、Approval、超时与幂等。

## Consequences

- 一台 Device 上多个 HostApp 是多个 Node；Capability 的可见性受 BusinessLine 边界约束。
- Node 必然会频繁离线（移动端后台限制、电脑休眠），离线是一等语义：调用 Device Capability 的 Run 必须能挂起等待，并可经推送唤醒。

## 重审条件

（2026-11-14 补充）任一出现即重新评估：

- 需要接入无法嵌入 HostApp 的端，例如独立的可穿戴设备、车机或其他硬件（目前录音外设经 HostApp 接入，见 ADR-0052 第 1 条）；
- 同一台 Device 上多个 HostApp 各自为 Node 的成本（重复连接、重复登记）成为用户可感知的问题。

## 修订注记（2026-12-24）

保留 HostApp 作为 Node 的接入方式。能力登记拒绝未知或未指定的 `Risk`。受控派发须先协商版本、凭证和在线复核能力，接收端验签、核对实际命令并在线复核后才能启动，协商不足不得降级。在线与补传结果均标为 `Untrusted: true`，拒绝端侧自报 `Attested` 片段。
