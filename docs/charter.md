# yanshi 项目章程

> 状态：草案 v0.2（2026-11-14，按 [ADR 评审](./review/2026-11-14-adr-review.md)同步 §8–§10；v0.1 为 2026-10-08）· 术语以 [CONTEXT.md](../CONTEXT.md) 为准 · 关键决策见 [ADR 索引](./adr/README.md)

## 1. 定位

yanshi 是公司内部的**分布式 Agent 运行时基础设施**，承载多条 C 端业务线。

它让业务线只需定义"Agent 做什么"，不必关心"Agent 如何在云、手机、电脑之间长时间、可靠、安全、低成本地运行"。

## 2. 目标

| # | 目标 | 含义 |
|---|---|---|
| G1 | 多端 | 手机、电脑通过嵌入业务 App 的 SDK 接入；同一 Session 可多端同时在线、跨端接续 |
| G2 | 多模态 | 文本、图片、音频、视频、文件统一为内容块；含全双工实时语音/视频交互（Call） |
| G3 | 长任务 | 单个 Run 可持续小时级；可挂起、恢复、中断、插话、取消；节点故障不丢进度 |
| G4 | 个性化 | 用户级 Memory 归属业务线，同一身份域内可经用户 Grant 跨业务线共享（ADR-0064） |
| G5 | 执行 | API 工具调用（含 Device 提供的本地能力）与云端 Sandbox 代码执行 |
| G6 | 问答 | 低首字延迟的即时问答，与长任务共存于同一 Session |
| G7 | 分布式 | 服务端无状态、线性扩容、高可用；端-云协同执行；跨节点多 Agent 协作 |
| G8 | 生态 | 业务线以声明式 AgentDef + SDK 接入；能力/技能/Agent 可注册、版本化、复用 |
| G9 | 模型中立 | 首选火山引擎模型；更换模型不改业务代码，以评测结果为准入依据 |

## 3. 非目标

- 不训练模型，不自研推理引擎（私有化场景只做模型接入）。
- 不做具体业务应用；只提供参考实现与北极星场景 Demo。
- 不重造通用基础设施（数据库、消息系统、对象存储、容器编排），只做可插拔适配。
- 端侧不预设大模型：端侧智能按"规则 → 经典 ML → 小模型"逐级选用，由具体场景决定。

## 4. 关键约束

- **私有化部署**：不依赖任何公有云托管服务；全部组件可在客户 IDC 的 K8s 上自托管，可在无外网环境运行（移动推送通道等少数必需外联项须显式列出、可配置）。见 [ADR-0001](./adr/0001-private-deployment.md)。
- **规模未知**：并发量级暂无法确定，架构必须支持线性扩容，而非为某个固定规模优化。
- **技术栈**：服务端使用 Go。
- **由 Agent 开发**：主要开发者是 AI Agent，因此"可被 Agent 正确修改"是一等架构约束（见 §5 原则 7–9）。
- **C 端合规**：内容安全审核、个人信息保护、生成式 AI 相关监管要求是基座能力，而非业务线自行实现。

## 5. 设计原则

1. **变与不变分离**：基座只承诺语义稳定的原语（Session、Run、Event、Node、Capability、Policy……）；Agent 循环策略、上下文工程、模型选择、工具协议都是可替换插件。
2. **薄 harness**：不把当下模型的缺陷固化进基座；模型变强时，策略插件变薄，基座不动。
3. **Event 日志是唯一事实源**：Run 的全部状态可由 Event 日志重建；Worker 无状态，故障即重放。见 [ADR-0004](./adr/0004-event-log-as-source-of-truth.md)。
4. **设备即节点**：手机、电脑是执行网络中的 Node，与云端 Sandbox、云服务在 Agent 眼中是同一种 Capability 提供者。见 [ADR-0002](./adr/0002-device-as-node.md)。
5. **快慢分离**：实时交互（Call）走低延迟通道，耗时工作交给后台 Run，两者经 Session 协同。见 [ADR-0005](./adr/0005-realtime-and-async-split.md)。
6. **安全默认**：高风险 Capability 默认需要 Approval；所有外部输入（网页、文件、工具结果）视为不可信数据，不可提升权限。
7. **契约先行**：模块间接口以 IDL 定义；Agent 修改一个模块无需理解全系统。
8. **可验证性第一**：每个模块可独立测试；分布式行为用确定性模拟测试覆盖节点崩溃、网络分区、设备离线。
9. **单进程可运行**：全系统可作为单个二进制在本地启动，开发调试不依赖集群；这同时服务于私有化小规模部署。
10. **评测即基础设施**：换模型、改提示词、改策略都必须经过评测回归与灰度，而非直接上线。

## 6. 北极星场景

**场景 A：跨端长任务**

> 用户在手机上语音说："把我电脑上昨天的会议录音整理成纪要，发给参会的同事。"

覆盖：语音输入 → 云端规划 → 调用电脑 Node 读取文件 → Sandbox 执行处理 → 用户锁屏离开、电脑短暂休眠后任务挂起并恢复 → 结合 Memory 识别"同事" → 发送前在手机上 Approval → 推送结果；过程中可随时追问进度。

**场景 B：全双工实时协作**

> 用户做饭时用手机与助手语音通话："帮我看看电脑上那份 PPT 第三页写了什么……标题改得更口语一点。"

覆盖：Call 全双工、端侧 VAD/回声消除、用户随时打断 → Call 中派生后台 Run 操作电脑 → 结果语音播报 → 跨端状态一致。

## 7. 分层架构（概览）

```
生态层   注册中心(能力/技能/AgentDef) · 业务线 SDK · 开发调试工具 · MCP/A2A 适配
治理层   身份与租户 · Policy/Approval/Grant · 内容安全 · 配额计费 · 可观测与回放 · 评测
能力层   模型网关 · 能力路由(云服务/Device/Sandbox) · Sandbox 服务 · Memory 服务
执行层   Event 日志 · Run 运行时(无状态 Worker + 租约) · 调度 · 多 Agent 编排 · Call 实时通道
接入层   多端长连接网关 · 事件流分发与断线续传 · 推送唤醒 · 设备节点协议 · 端侧 SDK
```

## 8. 成功标准

具体数值待基准测试后确定，此处先定义"怎么算成功"；验收负载与阈值从[扩容压测](./design/m2-scale-test.md)在目标环境实测后补入，不在章程中预设（v0.2）：

- **线性扩容**：Worker 数量翻倍，吞吐近似翻倍，无单点瓶颈。
- **故障透明**：随机杀掉任意 Worker 或网关实例，进行中的 Run 自动恢复，用户仅感知到短暂延迟。
- **模型可换**：仅修改 AgentDef 的模型策略、通过评测报告即可切换模型，无业务代码改动。
- **接入成本**：新业务线通过声明式 AgentDef + SDK 接入，无需修改基座。
- **私有化**：一套部署制品可在无外网 K8s 集群完成部署；单二进制模式可跑通两个北极星场景。
- **Agent 可开发**：任一模块可独立构建、测试；Agent 仅凭仓库内文档与契约即可完成模块级改动。

## 9. 里程碑（不含日期）

| 里程碑 | 内容 |
|---|---|
| M0 骨架 ✅ | 单二进制模式；Session / Run / Event 原语；模型网关（火山）；文本问答；确定性模拟测试框架（见 [设计](./design/m0-core-primitives.md)） |
| M1 设备即节点 🟡 | 设备节点协议 ✅；Go SDK ✅（[移动端 gomobile 绑定](./design/m3-client-sdks.md) ✅，iOS 实测，Android 仅编译检查）；能力路由 ✅；Approval ✅；离线挂起 ✅；推送唤醒（仅桩）；见 [设计](./design/m1-device-nodes.md) |
| M2 长任务与执行 🟡 | Sandbox 代码执行（S1 ✅ Docker 实现、代码解释器；S2 ✅ [工件存储](./design/m2-artifacts.md)，场景 A 数据通路已通；S3 预热池、S4 ✅ 生产 Provider（K8s + RuntimeClass，默认 gVisor，ADR-0053），见 [设计](./design/m2-sandbox.md)）；小时级 Run（[上下文压缩与无进展接管上限](./design/m2-long-runs.md) ✅，经长 Run 模拟验证；真实模型下 40 份文件、3 次压缩与 1 次接管后结果正确，固定为评测用例）；多 Worker 水平扩展（多进程共享 PostgreSQL ✅）与[扩容压测](./design/m2-scale-test.md) ✅（1→4 进程 3.67×，kill -9 不丢 Run）；[跨进程实时增量](./design/m2-live-deltas.md) ✅；[鉴权](./design/auth.md) ✅（业务线签发令牌）；[Session 生命周期与数据删除](./design/m2-session-lifecycle.md) ✅；跑通场景 A（文字版已用真实模型跑通：读电脑文件 → 沙箱处理 → Memory 识别同事 → 审批后写回电脑；按住说话语音输入已实现，见 [语音](./design/speech.md)，推送唤醒仍为桩） |
| M3 实时 🟡 | [多端双工通道](./design/m3-duplex-channel.md)（一条 Connection 兼任 Node 与会话客户端 ✅、晚加入者补齐增量 ✅、在场 ✅、Agent 提问（ask_user）✅、界面上下文 ✅、输入去重 ✅、提醒 ✅（推送通道为桩））；[端侧 SDK](./design/m3-client-sdks.md) ✅（网页 TypeScript、移动端绑定）；[Call](./design/m3-call.md) ✅（豆包 Seeduplex 经网关中转、run_task 派生 Run 并回注、网页通话页；场景 B 以合成语音评测跑通：读电脑文件并口语转述、改写经审批写回）；Go 与移动端 SDK 的通话接口、语音审批、Opus 与弱网待做 |
| M4 个性化与治理 🟡 | [Memory 与 Grant](./design/m4-memory-grant.md) ✅（已用真实模型验证）；[评测](./design/m4-eval.md) ✅（固定用例集 + 基线，线上回放只经导出）；[配额与用量计量](./design/m4-quota-usage.md) ✅（业务线月度 + EndUser 日度，按价格折算，超额挂起）；[AgentDef 灰度](./design/m4-agent-rollout.md) ✅（按 EndUser 稳定分流，撤回版本在下一个 Run 切换）；[内容安全](./design/m4-moderation.md) 🟡（检查点已实现，提供商为模拟实现，上线前接入真实提供商，见[上线检查清单](./launch-checklist.md)） |
| M5 生态 🟡 | 注册中心；声明式 AgentDef 规范；[MCP 适配](./design/m5-mcp.md) ✅（远程 HTTP 与设备端桥接；A2A 待做）；跨节点多 Agent 编排：[委托](./design/m5-multi-agent.md) ✅（Agent 即 Capability、派生子 Session，ADR-0031；注册中心与 A2A 待做）；[判断分层](./design/m6-decisions.md) 🟡（ADR-0030；设备歧义消解的规则层、调用结果注入检测的影子模式已实现，工具折叠待做）；[输入、触发与外部循环](./design/m5-inputs-triggers-loops.md) ✅（外部循环与内核模型端点、一致性套件与参考适配，ADR-0041、ADR-0062、ADR-0063）；建会话幂等 ✅（ADR-0059）、业务线定义访问 ✅（ADR-0060）、结构化追踪 ✅（ADR-0065） |
| M7 Persona 🟡 | [整体架构](./design/persona-architecture.md)：内核 / Persona / 应用三层（ADR-0043、ADR-0071）；旁听原文在业务线，内核只采信结构化片段（ADR-0052，整合 ADR-0036、0039、0050；Capture 正文存储 ADR-0044、交付确认 ADR-0049、流上的触发 ADR-0040 已取消）；[内核补充](./design/m7-kernel-primitives.md)：定时（ADR-0045）、出站流（ADR-0046）、单次调用（ADR-0047）、档位、重答；[Agent 生态](./design/m7-agent-ecosystem.md)：A2A 出站与入站、三方托管（ADR-0048）。P0–P4 ✅（2026-10-30 最终回归），A2A 与三方 Agent 未实现；真实硬件、识别供应商与渠道接入另列阶段 |

## 10. 待决架构问题

| 问题 | 备注 |
|---|---|
| ~~Event 日志存储选型~~ | 已定 PostgreSQL 并实现：[ADR-0007](./adr/0007-postgresql-as-storage-baseline.md) |
| ~~持久执行：自研 vs Temporal~~ | M0 已按 ADR-0004 自研（日志 fencing + 租约队列），经确定性模拟验证 |
| ~~设备节点协议~~ | M1 已定：WebSocket + protobuf，SDK 以 call_id 去重（[设计](./design/m1-device-nodes.md)） |
| ~~端侧 SDK 实现方式~~ | 已定：手机与电脑共享 Go 核心（gomobile），网页按协议以 TypeScript 实现，消息类型一律从契约生成（[ADR-0026](./adr/0026-client-sdks-share-the-contract.md)） |
| ~~Sandbox 隔离方案~~ | 自托管隔离是基线（私有化为硬约束），云厂商沙箱只作为公有云部署可选的 Provider；按安全边界、IDC 可部署性、运维成本与压测比较后（2026-11-21），默认 gVisor（不依赖 KVM），有 KVM 的部署可选 Kata，均经 RuntimeClass 配置，见 [ADR-0053](./adr/0053-self-hosted-sandbox-isolation-baseline.md) |
| 弱网 Call | 设备经 Connection 送 PCM 到网关，由网关中转到实时语音模型。达到 [ADR-0027](./adr/0027-call-relayed-through-the-gateway.md) 的重审条件时评估 Opus 或独立媒体通道 |
| 私有化下的模型接入 | 火山私有化方案与开源模型自托管推理服务的统一网关抽象 |
| ~~Memory 的数据模型与 Grant 粒度~~ | 已定：业务线对加类别授权，召回记录为 Event（[设计](./design/m4-memory-grant.md)，ADR-0016） |
