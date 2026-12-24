# ADR 索引

先从下表查适用的决定和重审条件。已接受的决定约束设计，是否已实现须核对[代码、协议与测试](../../AGENTS.md)。分层与扩展接口遵循 [ADR-0073](0073-kernel-business-layering-and-interaction.md)，具体验收见[架构总纲](../architecture.md)。

一级决定影响系统根基，二级决定约束结构，三级决定约束局部做法。“单线”表示仅在一个产品中验证过，接入下一条业务线时复核。

## 管理规则

- 不可逆变更写新 ADR，记录替代方案、代价和可观测的重审条件。同步索引、相关决定与受影响的[开发约束](../../AGENTS.md)。
- 修订时注明日期、保留的保证和改变的边界，删除失效指引。整份决定失效时，先将有效保证和重审条件迁入现行 ADR，再删除旧文件并更新引用。历史正文和实施记录通过 Git 查阅。
- 编号不复用。末表的旧编号直接链接现行依据，最后一列列出所有有效的接替编号，供 [docrefs](../../scripts/docrefs/main.go) 检查。

## 内核 ADR

| ADR | 标题 | 状态 | 分级 | 重审条件（摘要） | 取代关系 | 单线 |
|---|---|---|---|---|---|---|
| [0001](0001-private-deployment.md) | 私有化部署，不依赖公有云托管服务 | 已接受 | 一 | 不再承接私有化；某项必需能力无法自托管 | — | |
| [0002](0002-device-as-node.md) | 设备即节点 | 已接受 | 二 | 需接入无法嵌入 HostApp 的端 | 分层见 0073，风险声明、受控派发与结果来源由 0081、0082、0084 修订 | |
| [0003](0003-memory-owned-by-business-line-shared-by-grant.md) | Memory 归属业务线，经 Grant 共享 | 已接受 | 二 | 新的分类或以 EndUser 为单位的授权；共享 Memory 的业务线分属不同单元 | 补充约束见 0064 | |
| [0004](0004-event-log-as-source-of-truth.md) | Event 日志是唯一事实源 | 已接受 | 一 | 重放超出恢复目标；Session 内部分删除的法定要求 | 边界补充见 0073 | |
| [0005](0005-realtime-and-async-split.md) | Call 与 Run 分离 | 已接受 | 二 | 实时模型能安全地直接调用能力；回注延迟成瓶颈；弱网 | 边界补充见 0073 | |
| [0006](0006-protobuf-as-contract-idl.md) | Protobuf 作跨端与存储契约 | 已接受 | 一 | 新端无代码生成；破坏性变更反复出现 | 边界补充见 0073 | |
| [0007](0007-postgresql-as-storage-baseline.md) | PostgreSQL 作存储基线 | 已接受 | 一 | 单分片写入接近压测上限 70%；停写超预算 | — | |
| [0008](0008-sandbox-trust-boundary.md) | 沙箱内无受信组件 | 已接受 | 一 | 命令通道成瓶颈；隔离技术不支持该结构 | — | |
| [0009](0009-session-scoped-sandbox-workspace.md) | 每个 Session 一个沙箱工作区 | 已接受 | 三 | 工作区间需共享大文件、工件交接不够；隔离选型无法保留工作区 | — | |
| [0011](0011-s3-api-as-artifact-storage-contract.md) | S3 API 作工件存储契约 | 已接受 | 三 | 私有化客户无 S3 兼容存储；需预签名直传 | — | |
| [0012](0012-context-compaction-as-event.md) | 上下文压缩记为 Event | 已接受 | 三 | 压缩相关评测回归；需多级或选择性压缩 | 方向修订见 0073 | |
| [0013](0013-live-deltas-pulled-from-executing-process.md) | 实时增量从执行进程拉取 | 已接受 | 二 | 进程间无法直连；连接数超线性 | 边界补充见 0073 | |
| [0014](0014-business-line-signed-tokens.md) | 业务线签发身份令牌，L0 分域签发步令牌、审批凭证与执行许可 | 已接受 | 二 | 需统一身份或业务线无法签发身份令牌、须即时吊销身份令牌、内核密钥隔离或公钥轮换无法满足要求 | 步令牌见 0063、0073，跨线 Grant 身份域见 0064，受控派发边界由 0082 修订 | |
| [0015](0015-session-deletion-by-physical-removal.md) | Session 物理删除 | 已接受 | 一 | 备份须即时失效、Session 内部分删除的法定要求 | 0074 确认删除优先，0083 补充派生数据写入屏障 | |
| [0016](0016-memory-recall-as-event-and-category-grants.md) | 召回记为 Event，按类别授权 | 已接受 | 二 | 多业务线分类或统一授权需求、召回开销过高 | 同意见 0022，身份域见 0064，分层见 0073 | |
| [0017](0017-mcp-servers-as-capability-providers.md) | MCP Server 作能力提供者 | 已接受 | 三 | 三方 MCP 需按用户 OAuth 且业务线无法代理；需云端 stdio | 边界补充见 0073 | |
| [0018](0018-evaluation-with-fixed-suites-and-cross-family-judge.md) | 固定用例集与跨系列评分 | 已接受 | 三 | 评分模型或与人工一致性漂移；耗时跟不上改动 | 方向修订见 0073 | |
| [0019](0019-usage-metered-outside-the-log-with-soft-quotas.md) | 用量在日志之外计量，软配额 | 已接受 | 二 | 对账差额超容忍度；硬配额需求 | — | |
| [0020](0020-agent-rollout-by-end-user-with-switch-events.md) | AgentDef 按 EndUser 灰度 | 已接受 | 三 | 需多进程即时一致；需按 EndUser 外的维度分流；需业务方自助发布 | 方向修订见 0073 | |
| [0021](0021-moderation-before-the-log-fail-closed.md) | 内容安全写前审核，审核不可用时禁止放行 | 已接受 | 二 | 审核故障超过等待上限；流式草稿的监管要求 | 输入与输出的故障处理见 0054 | |
| [0022](0022-health-memories-behind-business-line-consent.md) | 健康类 Memory 须单独同意 | 已接受 | 二 | 新的权威同意主体；评测显示写入指令不可靠 | 方向修订见 0073 | |
| [0023](0023-memory-write-gate.md) | Memory 写入闸门 | 已接受 | 二 | 多语言业务线；误报漏报越过阈值 | 来源绑定见 0075 | |
| [0024](0024-one-connection-per-host-app.md) | 每个 HostApp 实例一条控制连接 | 已接受 | 二 | 媒体之外仍需第二条长连接 | — | |
| [0025](0025-questions-as-calls-routed-to-the-user.md) | 提问是路由到用户的调用 | 已接受 | 二 | 需他人回答、富交互或通话口答 | 交互索引见 0077 | |
| [0026](0026-client-sdks-share-the-contract.md) | 端侧 SDK 共享契约 | 已接受 | 二 | 网页需 Node 角色；gomobile 成主要成本 | — | |
| [0027](0027-call-relayed-through-the-gateway.md) | Call 经网关中转，通话工具由 L1 编排 | 已接受 | 二 | 同 0005，或厂商支持设备短期凭证 | 流代次与播放证据见 0076 | |
| [0028](0028-shard-keys.md) | 按 Session 或 EndUser 分片 | 已接受 | 一 | 跨 EndUser 原子需求；停写超预算；热点槽位 | — | |
| [0029](0029-work-classes.md) | 工作队列按类别认领 | 已接受 | 二 | 需动态调度；长任务误判；准入拒绝率 | — | |
| [0030](0030-decisions-as-events.md) | 判断记为 Event，只收紧不放宽 | 已接受 | 三 | 判断需放宽才有价值；只能用托管模型；判断事件成日志主要增长 | 分层见 0073、0080，来源审批与结果信任边界见 0061、0084 | |
| [0031](0031-delegation-as-routed-calls.md) | 委托是路由到子 Session 的调用 | 已接受 | 二 | 超出 0055 的并行或工件交接范围、子会话设备调用转后台 | 方向修订见 0073 | |
| [0032](0032-cards-as-show-card-results.md) | 卡片是 `show_card` 的结果 | 已接受 | 三 | 固定组件集外的需求超过两次；需模型直出结构化内容 | 方向修订见 0073 | |
| [0033](0033-server-side-fault-injection.md) | 服务端故障注入只在调试部署 | 已接受 | 三 | 生产需演练式故障注入 | — | |
| [0034](0034-reasoning-streamed-and-recorded.md) | 思考过程流式推送并写日志 | 已接受 | 三 | 截断妨碍排障；思考审核成主要成本 | — | |
| [0035](0035-background-calls-for-offline-devices.md) | 离线设备的调用转入后台 | 已接受 | 三 | 离线常超后台时限；子 Session 设备调用需转后台；宽限期明显不合适 | 方向修订见 0073 | |
| [0038](0038-superseded-memories-are-kept.md) | 被取代的 Memory 保留历史 | 已接受 | 三 | 历史挤占存储或召回；法规要求更正即删 | 方向修订见 0073 | |
| [0041](0041-external-loops-decide-platform-acts.md) | 外部循环只做决定，平台执行 | 已接受 | 二 | 上下文策略不够用 | 契约被 0062 修订；方向演进见 0073 | |
| [0045](0045-schedules-in-the-kernel.md) | 定时是内核的原语 | 已接受 | 二 | 第二条业务线接入、新需求超出现有语义 | 承接 0040 的有效保证，安全修订见 0073，关闭后 `ScheduleSkipped` 纳入 0074 白名单 | 是 |
| [0046](0046-business-line-outbox.md) | 拉取式出站流 | 已接受 | 二 | 第二条业务线接入、推送式投递或跨单元消费 | 0074 补充关闭后迟到证据的出站信封 | 是 |
| [0047](0047-oneshot-model-calls.md) | 无会话的单次调用 | 已接受 | 二 | 第二条业务线接入、流式、多模态或工具调用需求 | 准入见 0078 | 是 |
| [0048](0048-third-party-agents.md) | 三方 Agent 出站适配器 | 已接受 | 二 | 入站对话或三方托管实施前、接收方证据协议变化、请求读取旁听原文 | 出站证据沿用 0074 | |
| [0051](0051-shard-slots-and-id-location.md) | 固定槽位、裸 ID 定位与停写迁移 | 已接受 | 一 | 同 0028；停写超 15 分钟；8 片不够 | — | |
| [0052](0052-attested-results-and-provenance.md) | 旁听原文在业务线，内核只采信结构化片段 | 已接受 | 二 | 第二类可信结构化内容；说话人角色扩展；注入判断改为阻断；容量 | 整合并取代 0036、0039、0050 与 0037 内核部分；方向修订见 0073 | |
| [0053](0053-self-hosted-sandbox-isolation-baseline.md) | 生产沙箱以自托管隔离为基线；默认 gVisor，经 RuntimeClass 选择 | 已接受 | 二 | 不再承接私有化；gVisor 与 Kata 都无法部署；gVisor 逃逸未及时修复；进程或小文件密集负载占比显著；目标集群冷启动 p95 超过 3 秒；apiserver 成为 exec 瓶颈 | 取代 0010 | |
| [0054](0054-recoverable-wait-on-moderation-outage.md) | 审核基础设施故障时，Run 可恢复地等待 | 已接受 | 二 | 决定保存待审结果时另立 | 修订 0021 | |
| [0055](0055-bounded-parallel-delegation-and-artifact-handoff.md) | 有界并行委托与工件交接 | 已接受 | 二 | 设备或沙箱需要并行，或需按部分结果提前继续 | 修订 0031；方向修订见 0073 | |
| [0056](0056-replaceable-context-strategy-and-streaming-loops.md) | 流式外部循环与上下文策略边界 | 已接受 | 二 | 草稿需展示前审核、跨步恢复或状态迁移受限 | 流式保证见 0062，策略归属见 0073 | |
| [0058](0058-background-delegation.md) | 委托在宽限期后转入后台 | 已接受 | 二 | 子 Session 设备调用也需转后台；需显式前台/后台选择；后台委托成主要成本 | 修订 0035 第 7 条、0031；方向修订见 0073 | |
| [0059](0059-idempotent-session-creation-by-derived-id.md) | 建会话以幂等键派生 Session ID | 已接受 | 三 | 需按键查询或键过期；需平滑轮换密钥；线上观察到复查失败消耗键 | — | |
| [0060](0060-business-line-definition-access.md) | 业务线声明可用的定义；MCP Server 以 (业务线, 名称) 为键 | 已接受 | 二 | 需同名而内容不同的定义；需自助或分别发布共享定义；需撤销已有 Session 的使用权 | 定义管理与信任边界见 0073 | |
| [0061](0061-taint-gated-mcp-tools.md) | MCP 写工具按来源条件审批（`taint_gated`） | 已接受 | 二 | 业务线反馈先查后写审批过多且有可信结果判据；注入判断退出影子模式 | 补充 0017、0023，安全边界见 0073 | |
| [0062](0062-external-loop-contract.md) | 外部循环的契约：自定义协议、无状态单步与一致性套件 | 已接受 | 二 | AG-UI 等协议稳定且被目标框架普遍原生支持；状态超 64 KiB 或需跨 Run；三方 Agent 需作外部循环 | 修订 0041（契约）；补充 0056 的流式保证；方向修订见 0073 | |
| [0063](0063-loop-model-gateway-and-step-token.md) | 外部循环模型端点与平台签发的步令牌 | 已接受 | 二 | 模型覆盖不足、端点主导步时延、三方托管或密钥隔离需求变化 | 补充 0062，v2 分钥见 0014、0082，单轨与目标绑定见 0080、0081 | |
| [0064](0064-identity-domains-for-cross-line-grants.md) | 业务线声明身份域，限制跨业务线 Memory Grant | 已接受 | 二 | 不同域出现节点 ID 碰撞；需跨不同账号体系映射共享；客户要求统一身份；拆域需不可逆清除旧授权 | 补充约束 0003、0014 | |
| [0065](0065-run-tracing-as-structured-span-logs.md) | 按 Run ID 关联的结构化追踪记录 | 已接受 | 二 | 需接入 OTLP；采集量超预算；需外部上下文传播；合规要求按 Session 删除 | — | |
| [0066](0066-input-status-by-server-side-scan.md) | 按输入 ID 查询接受证据 | 已接受 | 二 | 查询 p99 超过 250 ms、读量 p99 超过 2048 条事件、跨线复用或按接受序号查询 | 扫描方案由 0077 的持久索引取代 | 是 |
| [0072](0072-kernel-only-repository.md) | 仓库保留内核及公开契约 | 已接受 | 一 | 影子等价、真实小流量、连续两窗无旧流量且旧模块清理后重审仓库、构建与发布单元 | 取代 0043 的仓库分层，包边界见 0073，关闭后对账见 0074 | |
| [0073](0073-kernel-business-layering-and-interaction.md) | 内核与业务线四部分分层及统一异步交互契约 | 已接受 | 一 | 业务仍须自建持久化队列或并发提交、业务规则变动连续触发内核发版、L1 可绕过 L0 动用高危凭据、单会话串行提交成瓶颈、旧模块退场 | 取代 0071，修订 0012/0016/0018/0020/0022/0027/0032/0038/0047/0048/0052/0055/0056/0058/0060/0062 等。同步修订 0014、0063、0072，关闭后对账见 0074，授权、派发与决策披露由 0081、0082、0084 修订 | |
| [0074](0074-session-closed-late-effect-evidence.md) | 会话关闭后仅接收已开始派发效果的迟到证据 | 已接受 | 一 | 删除后仍须接收结算证据、可信迟到证据持续无法关联原效果 | 补充 0073 的关闭语义，沿用 0015 删除优先与 0045 定时跳过，扩展 0046 的 Outbox 信封，删除屏障见 0083 | |
| [0075](0075-source-bound-writes.md) | 来源绑定写入 | 已接受 | 二 | 新来源、规则或同 Run 部分撤回需求 | 修订 0023，补充 0073 的披露裁决 | |
| [0076](0076-stream-generation-and-playback-evidence.md) | 流代次与播放证据 | 已接受 | 一 | 需跨洞播放证明或逐代崩溃恢复 | 补充 0027、0073，沿用 0074 的关闭白名单，通话工具恢复按 0080 分层装配 | |
| [0077](0077-durable-interactions-and-input-acceptance.md) | 持久交互和输入接受索引 | 已接受 | 一 | 单 Session 回填或写入瓶颈、跨 Session 消费需求 | 补充 0025、0032、0066、0075 与 0073 | |
| [0078](0078-model-call-ownership-and-admission.md) | 模型调用所有权与准入 | 已接受 | 一 | 新增无 Session 的调用种类、需要跨进程使用句柄，或厂商提供可验证的终止与恢复接口 | 补充 0014、0063、0076 | |
| [0079](0079-kernel-v2-decoupling-and-multi-module-delivery.md) | 纯 L0 内核解耦、独立二进制与多模块轻量 SDK 交付 | 已接受 | 一 | 旧 v1 演示与评测全部迁至独立 L1 进程与 v2 事件模型后重审移除 v1 兼容装配 | 补充 0072、0073、0074、0076；单轨 v2 收敛与五层目录见 0080 | |
| [0080](0080-pure-l0-v2-single-track-and-five-layer-architecture.md) | 纯 L0 单轨 `yanshi.v2` 收敛与五层单向目录架构 | 已接受 | 一 | 一致性套件不足覆盖新语义；五层出现环依赖；OTel 采样影响延迟；需不兼容主版本 | 承接并收敛 0072、0073、0079，授权、派发、删除与决策边界由 0081、0082、0083、0084 修订 | |
| [0081](0081-authoritative-capability-scope-and-target-binding.md) | 权威能力范围与确定性目标解析 | 已接受 | 一 | 空交集越权、风险误放行、目标版本漂移、需分版本披露或父链复查成瓶颈 | 修订 0002、0073、0080，接收端授权见 0082 | |
| [0082](0082-controlled-dispatch-and-receiver-authorization.md) | 受控派发与接收端授权闭环 | 已接受 | 一 | 无授权高危执行、非幂等双写、撤回失效、移动端复核失败或 p99 显著升高、公钥滞后、主版本不兼容或连续两窗无遗留读取 | 修订 0002、0014、0073、0080 | |
| [0083](0083-crash-safe-erasure-and-derived-data-barriers.md) | 崩溃安全的物理删除与派生数据屏障 | 已接受 | 一 | 清扫后残留、同片或事务可见性改变、锁等待或重放超出恢复目标 | 修订 0015、0074、0080，沿用 0004 | |
| [0084](0084-authorized-decision-view-and-mandatory-semantics.md) | 授权决策视图、强制语义生命周期与外部结果信任下限 | 已接受 | 一 | 入口披露分歧、撤权失效、新强制语义或可信来源、启用保留字段 | 修订 0002、0073、0080，沿用 0081、0082 | |

## 已取代、迁出或不实施的内核 ADR

2026-12-13 整理。旧编号仅供追溯，点击可查看现行决定。已迁出的 0042、0043 和已回滚的 0067–0070 保留编号。

| 旧编号 | 主题 | 状态 | 现行依据 |
|---|---|---|---|
| [0010](0053-self-hosted-sandbox-isolation-baseline.md) | 生产沙箱隔离 | 被取代 | 0053 |
| [0036](0052-attested-results-and-provenance.md) | 旁听与说话人身份 | 被取代 | 0052 |
| [0037](0052-attested-results-and-provenance.md) | 旁听保留期 | 内核决定被取代，业务策略已迁出 | 0052 |
| [0039](0052-attested-results-and-provenance.md) | 采集来源 | 被取代 | 0052 |
| [0040](0045-schedules-in-the-kernel.md) | 定时与[可信片段](0052-attested-results-and-provenance.md) | 原触发方案不实施 | 0045、0052 |
| [0044](0052-attested-results-and-provenance.md) | 原文存储与擦除 | 被取代 | 0052 |
| [0049](0052-attested-results-and-provenance.md) | 交付确认与读取位置 | 被取代 | 0052 |
| [0050](0052-attested-results-and-provenance.md) | 旁听原文归属 | 被取代 | 0052 |
| [0057](0051-shard-slots-and-id-location.md) | 旧格式 ID 迁移 | 不实施 | 0051 |
| [0071](0073-kernel-business-layering-and-interaction.md) | 扩展接口与信任边界 | 被取代 | 0073 |
