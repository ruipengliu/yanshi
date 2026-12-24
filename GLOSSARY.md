# yanshi

yanshi 是承载多条 C 端业务线的分布式 Agent 运行时基础设施。本文件是内核术语表：内核的代码、注释、文档使用同一套名词。

分层依据见[架构总纲](docs/architecture.md)与 [ADR-0073](docs/adr/0073-kernel-business-layering-and-interaction.md)。

## 架构分层与契约（ADR-0073）

**L0（可信执行内核与一等标准设施）**:
平台不可绕过的裁决核心（身份与能力衰减授权、并发修订提交、持久等待、副作用三轴账本与对账、硬预算与审计）及四项随平台一等交付的 Agent 标准设施（双工边缘通道、模型流网关、工件存储、不可信沙箱）。
_Avoid_: 业务底座、全功能平台

**L1（无特权用户态运行时）**:
运行在 L0 契约之上、可替换且无绕过特权的运行时层，渐进暴露三类业务入口：托管标准循环（入口 A）、持久编排 SDK（入口 B）与外部循环桥接（入口 C）。
_Avoid_: 内核插件（易误解为享有内核特权）

**L2（业务领域层）**:
归业务方独立演进的领域状态机、产品规则、Prompt 与上下文价值判断、记忆 Schema/召回、多端 UI 卡片体验与业务评测体系。
_Avoid_: 业务插件

**Capability Adapter（能力适配器）**:
连接私有业务 API、端侧 Device、MCP Server 或外部系统的执行适配出口；保管高危执行凭据，并显式声明接收方的幂等、可查询对账与取消证据能力。
_Avoid_: 工具脚本、普通客户端

**ControlledDispatch（受控派发信封）**:
在一次投递中同时携带派发请求、绑定命令和授权材料的版本化信封。受控派发 v1 是单轨 v2 契约内的协商版本。[ADR-0082](docs/adr/0082-controlled-dispatch-and-receiver-authorization.md)

**Receiver（接收端）**:
持有受控执行入口、负责验签、核对实际命令和在线复核的执行方。其身份由 `receiver_id` 标识，与命令的业务目的端 `recipient` 分开。

**Trusted Adapter Catalog（受信适配器目录）**:
由部署方显式配置的能力与版本清单，限定受信接收端、审批模式、幂等、对账、取消和证据保证。未声明的能力或授权模式一律拒绝。

**Proposal / Fact（提案与事实）**:
L0 与 L1/L2 之间统一异步提交契约的基本交互单元：决策侧基于快照与事实游标提交带预期修订号的 `Proposal`（新快照、待发意图、等待或结束）；L0 原子校验并派发受控效果，将执行结果或 `Outcome Unknown` 作为 `Fact` 回灌。
_Avoid_: 同步业务 RPC

**Outcome Unknown（结果未知）**:
效果已进入 `dispatch_started`，但回执丢失或对账无结论，因而无法确认接收方是否执行时的外部结果知识状态。L0 将这一状态告知业务，供其决定人工核查、放弃或发起独立受控补偿，后续可信证据仍可用于对账。
_Avoid_: 超时失败（timeout 不等于未执行）

**Effect Evidence（效果证据）**:
可归因于已开始派发效果的可信回执、查询结果或取消证明，用于更新结果知识或取消处置。关闭后的合格迟到证据记为 `EffectEvidenceRecorded`，随同事务的 Outbox 信封送达业务线。[ADR-0074](docs/adr/0074-session-closed-late-effect-evidence.md)
_Avoid_: 新输入、审批

**Interaction（交互）**:
Session 内由稳定的 `interaction_id` 标识的一次可消费等待或动作。L0 核验主体、期限、载荷安全与持久防重，开启、消费与失效由不可变 Event 决定。同一张卡片中的各个动作各有交互键。[ADR-0077](docs/adr/0077-durable-interactions-and-input-acceptance.md)

**Input Acceptance（输入接受）**:
带客户端 `input_id` 的普通提交被 Run 接受的事实。按 Session 查询可得原 Run、接受序号及插话或回答回执；旧历史同键多接受保留为冲突。[ADR-0077](docs/adr/0077-durable-interactions-and-input-acceptance.md)

**执行代次（Execution Epoch）**:
同一 `exec_id` 的执行权版本 `exec_epoch`。接管后旧代次不能再提交提案。校验执行权时须区分 Worker 的 Attempt、终端输出的流代次和模型流所有权代次（ADR-0063、0076、0078）。

**DataLabel（数据流标签）**:
L0 在信封上维护的来源与敏感分类污点标记；模型混读多来源时保守继承，外发出口（正文、附件、URL、卡片、工具与外部 Agent）据以执行目的端与意图绑定控制。
_Avoid_: 业务标签（泛指时）

**SafetyProjection（安全投影）**:
与实际渲染或执行的载荷同源绑定的可检查投影，供 L0 确定性抽取待展示文本与受管媒体引用，并核验内容安全、工件归属、外链及目的端。目的端要求检查时，缺少忠实投影即拒绝该载荷。[ADR-0073](docs/adr/0073-kernel-business-layering-and-interaction.md)
_Avoid_: 展示文案、安全标签

**确定性重放（Deterministic Replay）**

在已授权的只读 Session 日志上固定 `through_seq`，仅用已录事实归约投影。影子回放让两个版本共享这段历史和冻结的请求构造材料，比较结果并汇总差异。删除、撤权与原文不可用各有独立跳过原因。

**创建绑定（Session Creation Binding）**

新建 Session 时固化在 `SessionCreated` 信封的入口 A 实现版本。创建键重试、在途执行和恢复沿用绑定，委托子 Session 继承父绑定。发布开关只影响首次分配。

## 主体

**BusinessLine（业务线）**:
接入 yanshi 的一条 C 端业务，是租户隔离、配额与计费的单位。
_Avoid_: 租户（泛指时）、客户、应用

**EndUser（终端用户）**:
使用某条业务线产品的自然人；同一 EndUser 可同时使用多条业务线。
_Avoid_: 用户（有歧义时）、账号、客户

**ConsentOrigin（同意标签来源）**:
声明数据须取得某类单独同意的 BusinessLine。混读同一类别的多个来源时，每个声明方都须有权威同意。转交或合并数据沿用原声明方。
_Avoid_: 读取方、目标业务线

**IdentityDomain（身份域）**（ADR-0064）:
共享同一套 EndUser 账号体系的一组 BusinessLine 的声明标识，配置在业务线的 `identity_domain` 字段中。跨业务线的 Memory Grant 只在声明了相同非空身份域的两条已登记业务线之间创建与生效；为空表示独占，不与任何其他业务线共享。
_Avoid_: 租户组、单元（一个单元可以承载多个互不共享的身份域）

## 节点与能力

**Device（设备）**:
EndUser 持有的物理终端，例如手机或电脑。只经某个 HostApp 接入的外设（如领夹录音器）不是 Device：yanshi 只看到那个 HostApp。
_Avoid_: 端、终端、客户端

**HostApp（宿主应用）**:
嵌入了 yanshi 端侧 SDK 的业务线 App；一台 Device 上可以有多个 HostApp。
_Avoid_: 客户端、插件

**Node（节点）**:
向 yanshi 提供 Capability 的执行端点。Device 上的每个 HostApp 实例、每个 Sandbox、每个云端服务连接器都是一个 Node。
_Avoid_: Worker、Agent、端

**Sandbox（沙箱）**:
由 yanshi 在云端托管、隔离的代码执行环境，每个 Session 一个，是一种 Node；其中只运行不可信代码，由沙箱外的受信控制器驱动。
_Avoid_: 容器、VM、执行器

**Workspace（工作区）**:
Sandbox 中跨 Run 保留的文件系统（`/workspace`）；Sandbox 空闲回收时计算资源释放而工作区保留。
_Avoid_: 磁盘、卷、目录

**Connection（连接）**:
HostApp 实例与网关之间的一条长连接（WebSocket）。它可以作为 Node 声明 Capability，也可以作为会话客户端订阅 Session、提交输入与审批，或两者兼任（ADR-0024）。
_Avoid_: 通道、长链接、Socket

**Presence（在场）**:
哪些 Device 此刻订阅着某个 Session，以及它是否显示在前台、用户是否正在输入。易失、带有效期，不进 Event 日志。
_Avoid_: 在线状态（指 Node 是否连接时）、已读

**Question（提问）**:
入口 A 通过 `ask_user` 向 EndUser 提出的可点选或填写的问题。调用派发到 `@user` 后才可回答，回答作为该调用的结果回到 Run（ADR-0025）。
_Avoid_: 表单、弹窗、确认框（与 Approval 区分）

**UIContext（界面上下文）**:
EndUser 提交输入时所在界面的内容（界面、对象、选中文字、可见内容），由 HostApp 附在输入上，帮助模型理解"这个""这里"指什么；按不可信数据对待。
_Avoid_: 屏幕内容、页面状态

**Notification（提醒）**:
需要 EndUser 注意（待审批、待回答的提问、长 Run 结束）而他没有在看时，推送到他最近使用的一台 Device 的消息；只含种类与 ID。
_Avoid_: 通知（泛指时）、推送（指通道时）、消息

**Inbox（收件箱）**:
某个 Node 待投递的 Capability 调用集合；Node 上线后由网关投递，结果回写日志后移出。
_Avoid_: 队列、任务列表

**Capability（能力）**:
Node 声明的一项可被 Agent 调用的动作，带有输入输出契约和风险等级。
_Avoid_: 工具（指声明时）、插件、函数

**CapabilityScope（权威能力范围）**:
按能力 ID 与版本限定的授权范围。`Restricted` 为真时仅允许 `Allowed` 中的能力，空集即禁止全部。为假时本层不再过滤。委托按创建上界和当前祖先授权逐层取交集。[ADR-0081](docs/adr/0081-authoritative-capability-scope-and-target-binding.md)

## 执行

**AgentDef（Agent 定义）**:
一份版本化的声明，描述一个 Agent 的指令、技能、可用 Capability、模型策略与预算。
_Avoid_: Bot、智能体配置、Prompt

**Release（发布配置）**:
某个 AgentDef 名下各版本的发布状态：稳定版本、灰度版本（Canary）与比例、撤回的版本；新 Session 据此决定使用哪个版本。
_Avoid_: 上线配置、版本策略

**Canary（灰度版本）**:
按比例（按 EndUser 稳定分流）或白名单分给一部分 EndUser 的 AgentDef 新版本，用于在全量之前比较效果。
_Avoid_: 实验组、Beta

**Withdraw（撤回）**:
回滚一个 AgentDef 版本：新 Session 不再使用它，已有 Session 在下一个 Run 开始时切换到稳定版本。
_Avoid_: 下线、删除版本

**Session（会话）**:
EndUser 与某个 AgentDef 之间长期存在的交互容器，可被多个 Device 同时接入。
_Avoid_: 对话、聊天、线程

**SessionClosed（会话关闭）**:
使 Session 立即停止接受新输入、新执行与新派发的终态事件，关闭后不唤醒 L1。关闭后仅允许追加定时跳过 `ScheduleSkipped` 和符合条件的迟到证据 `EffectEvidenceRecorded`，删除墓碑优先于这两种追加。[ADR-0074](docs/adr/0074-session-closed-late-effect-evidence.md)
_Avoid_: 中断、删除

**Run（运行）**:
Session 内由一次输入触发的一段执行，可被插话与中断，终态为 completed、failed 或 interrupted。一个 Session 同一时刻至多一个未终态的 Run。
_Avoid_: 任务、Job、Turn

**Schedule（定时）**（ADR-0045）:
属于 Session 的一次性或周期性定时声明。到期时向原 Session 提交平台来源的输入，保留创建时的来源与授权上界。旁听静默由业务线判断（ADR-0052）。
_Avoid_: cron、定时任务、提醒（指业务线按承诺期限推送时）

**Oneshot（单次调用）**（ADR-0047、0078）:
无 Session 的一次具名请求。只收文本并按声明返回结果，允许受限的结构修复重试。无工具和会话历史，仍受计量、配额与内容审核约束。
_Avoid_: 函数调用、补全接口、Task

**具名操作句柄（Named Operation Handle）**:
L0 为一次无 Session 请求授予的临时模型调用权限，绑定业务线、EndUser、具名操作、版本、一个模型、期限和调用次数。入口 A 的单次调用和 Schema 修复共用同一个句柄及并发名额。

**Outbox（出站流）**（ADR-0046）:
业务线服务端按分片和代次拉取的事件信封序列，至少一次交付。消费方按 ID 读取事件，用于离线追赶、收件箱和渠道转发。普通信封与事件原子提交，删除信封与删除记录原子提交。游标恢复与换代见 [ADR-0046](docs/adr/0046-business-line-outbox.md)。
_Avoid_: webhook、消息队列、事件订阅

**Outbox partition（出站逻辑分区）**（ADR-0046）:
业务线内独立消费与恢复的流，由不透明句柄标识。分区世代决定游标是否有效，拓扑版本供重新发现；恢复先保存安全起点 H，补读后从 H 追赶。

**Outbox envelope（出站流信封）**（ADR-0046）:
出站流的一条稳定 ID 记录，只含 ID 与运行元数据；普通信封随 Session 删除。session_deleted 表示逻辑删除，不含 EndUser 或 Event seq，不随 Session 删除，按出站保留地板淘汰；消费方按信封 ID 去重。
_Avoid_: Event（删除信封不是事件）、通知正文

**Loop（循环）**（ADR-0041、ADR-0073）:
决定 Run 下一步动作的 L1 组件。托管标准循环、持久编排 SDK 与外部循环桥接共用 L0 的提交和效果契约。
_Avoid_: 策略（那是 Policy）、插件、编排

**授权决策视图（DecideRequest）**:
L0 以当前执行的恢复状态和固定事实窗口构造、按目标裁决披露的决策输入。Worker 外发与 HTTP 拉取共用同一边界，证据正文可按权限省略。[ADR-0084](docs/adr/0084-authorized-decision-view-and-mandatory-semantics.md)

**Step Token（步令牌）**（ADR-0063）:
L0 为指定执行签发的短期令牌，v2 绑定 `exec_id` 与 `exec_epoch`，仅用于模型流网关与受管只读查询。单轨 v2 按业务线使用 Ed25519 密钥，禁止跨线回退。
_Avoid_: API key（它只在一步内有效，不是长期凭证）、会话令牌

**模型准入句柄（Local Model Admission）**:
L0 向同进程 L1 决策注入的当步模型调用权限，绑定 Session、Run、Attempt、模型白名单和租约。按现有提交屏障复查删除。跨进程调用以 StepToken 准入。

**Attempt（尝试）**:
某个 Worker 对一个 Run 的一次执行；故障接管即开启新的 Attempt。Attempt 号是写入日志的 fencing 令牌。
_Avoid_: 重试、执行实例

**追踪记录（span 记录）**（[ADR-0065](docs/adr/0065-run-tracing-as-structured-span-logs.md)）:
内核运行环节结束时发出的结构化运行日志，记录环节、结果与耗时。网关、Worker 与沙箱控制器中已定位到同一 Run 的记录共享由 Run ID 派生的 trace ID，同步调用以父子 span ID 关联，委托的父子 Run 之间以 `link_trace_id` 关联。
_Avoid_: Event、Event 日志

**Call（通话）**:
Session 内的一段全双工实时音视频交互。网关在 L0 中转媒体、记录播放证据并投递通话工具事实。入口 A 在 L1 选择通话上下文、注册 `run_task` 并编排任务结果（ADR-0027、ADR-0076）。代码中"调用"（call_id、ToolCall）指一次 Capability 调用，与 Call 无关：表示通话的标识符一律带 Call 前缀（`CallStarted`、`CallEvent`、`State.ActiveCall`、`from_call`）。
_Avoid_: 实时会话、语音模式、Live

**流代次（Stream Generation）**:
同一流内由服务端分配的一次逻辑生成的单调编号。文本流以 Run ID 为流标识，通话以 `CallStarted` 事件 ID 为流标识。端侧用流标识和代次拒收已取消的输出。

**模型流所有权代次（Model Stream Owner Epoch）**:
同一模型流控制记录的租约封代编号。清扫方在租约过期后递增此编号并结清孤儿流。它与 L1 执行代次和端侧输出代次独立。[ADR-0078](docs/adr/0078-model-call-ownership-and-admission.md)

**播放证据（Playback Evidence）**:
以源音频采样为单位，分别记录生成、发送、终端接收、确认已播与可能已播的水位。缺省表示无证据，零表示已知为零。助手转写只有在相应范围已确认播放并通过审核时才可标为 `CONFIRMED`。缺少消费水位时适用 [ADR-0076](docs/adr/0076-stream-generation-and-playback-evidence.md) 的 `UNVERIFIED` 条件。

**通话媒体计划（MediaPlan）**:
L1 通话编排器从授权事实与公开配置选择的实时模型、音色、工具与初始历史。L0 核验模型准入，通过模型流网关打开媒体会话。

**通话工具回执（StreamToolSettled）**:
当前通话中未被接受的工具请求的持久终态。按流标识、代次和提供商工具调用 ID 绑定已有请求。工具请求被接受时，派生输入事件的因果引用就是回执。[ADR-0076](docs/adr/0076-stream-generation-and-playback-evidence.md)

**通话租约（Call Presence Lease）**:
网关持有 Call 时按 `CallStarted` 事件 ID 续期的在场记录。到期后 Janitor 锁定租约并在日志中结清通话。通话租约不参与对外的设备在场列表。[ADR-0076](docs/adr/0076-stream-generation-and-playback-evidence.md)

**PlaybackAck（播放确认）**:
已协商终端回报同一代次的累计接收和播放器实际消费水位。水位指连续前缀首个未覆盖的源采样，缺口使用片号。

**StreamCancelled（流取消）**:
网关通知终端停止并清空指定流代次的控制信号。`cancel_id` 关联停播回报，端侧停播、网关拒发旧代与远端算力终止各自结算。

**Event（事件）**:
Session 中只追加、不可修改的一条记录；Run 的全部状态都可由 Event 重建。
_Avoid_: 消息、日志条目

**投影快照（SessionSnapshot）**:
可由日志重建的 Session 投影缓存。读取时用事件校验锚点，写入与清扫受持久墓碑约束。[ADR-0083](docs/adr/0083-crash-safe-erasure-and-derived-data-barriers.md)

**Exact Execution Snapshot（精确恢复快照）**:
随提案接受事件原子提交的小体量无损执行态，保存续跑所需的当前阶段、待完成分支、等待标识与消费游标。它属于事件事实源，载荷对 L0 不透明，仅向绑定的执行主体开放恢复读取。[ADR-0073](docs/adr/0073-kernel-business-layering-and-interaction.md)
_Avoid_: 投影缓存、摘要检查点

**Summary Checkpoint（有损摘要检查点）**:
L1/L2 组装模型上下文时使用的有损摘要，记录覆盖区间、直接与传递的来源版本依赖、策略版本和摘要引用。来源删除、更正或相关 Consent 撤回时级联失效，精确恢复始终依据事件历史与精确恢复快照。[ADR-0073](docs/adr/0073-kernel-business-layering-and-interaction.md)
_Avoid_: 恢复检查点、精确恢复快照

**Capture（旁听）**:
EndUser 与他人的日常对话转写，带结构化说话人标签，不是对 Agent 说的话。原文由业务线保存，内核只采信登记来源提供的分段证据并在写日志前审核；佩戴者的话可作用户原话，他人的话按外部内容处理。佩戴者与他人的未遮蔽旁听原文均带 `disclosure:no_third_party_a2a`，随摘要和委托继承，专门约束三方 A2A 出口。原文副本随工作 Session 删除。旧的内核 CaptureAppended 事件已删除，旁听片段只出现在 attested 结果中（ADR-0052）。
_Avoid_: 录音、输入（指它时）、CallTranscript（那是 Call 的转写）

**Erasure（擦除）**（ADR-0052）:
EndUser 删除一天中的部分谈话：业务线删除原文、按依据级联派生对象，再删除当天的工作 Session，删除原因为 Erasure（`erasure`）：保留该 Session 的既有 Memory，撤回迟到的新写入，清理后列出依据可能落在被删范围内的有效 Memory 由用户决定。内核不按范围清除日志中的文字。
_Avoid_: 删除（指整个 Session 时）、屏蔽、隐藏

**CaptureCorrection（原文修订）**（业务线的操作，内核没有对应原语，ADR-0052）:
EndUser 对旁听文字的纠正由业务线修订原文。日志中的历史副本不随之改写。使用时仍须复核来源版本、撤回与期限，依赖旧版本的摘要须失效（ADR-0052、0073）。
_Avoid_: 编辑、覆盖

**Attested result（可信结构化片段）**（ADR-0052）:
`attests_speakers: true` 登记的同业务线 MCP Server 返回的结构化旁听页（片段的引用、说话人、时间、文字与页的元数据）。L0 严格校验 `yanshi/page` 后按说话人推导来源，含他人片段的结果仍不可信。Node 与 Sandbox 不得自行提交 `Attested` 内容块（ADR-0084）。
_Avoid_: 业务线返回的旁听文字、可信结果（不指明结构化时）

**ContentBlock（内容块）**:
Event 中承载一段多模态内容（文本、图片、音频、视频、文件引用）的单元。
_Avoid_: 消息体、Part

**Compaction（上下文压缩）**:
把 Session 早期历史压缩成供模型使用的有损摘要（ADR-0012）。记录覆盖范围与来源依赖，来源被删除或更正后须失效。恢复执行仍依赖事件历史和精确快照（ADR-0073）。
_Avoid_: 截断、记忆（与 Memory 区分：Compaction 只作用于本 Session 的模型上下文）

**Artifact（工件）**:
属于某个 Session、不可变、可被独立引用和下载的文件（录音、图表、表格等）；Event 中只以 `artifact://<id>` 引用，不内嵌内容。删除遵循先封锁受管访问、再按登记追踪清除的证据边界（ADR-0073）。
_Avoid_: 附件、输出、文件（泛指时）

**Interrupt（中断）**:
EndUser 让进行中的 Run（或 Call 中的发言）立即停止；Session 可继续接收输入。按 ADR-0073，取消拆分为端侧停播、网关停发并拒旧代次、远端算力终止三层，历史仅以端侧确认已播或保守可能已播区间沉淀。
_Avoid_: 取消、停止

**Suspend（挂起）**:
Run 等待外部条件（审批、设备结果）时，当前 Attempt 正常结束、不占用任何 Worker；条件满足或超时后由任意 Worker 恢复。
_Avoid_: 暂停、阻塞、睡眠

**Background Call（后台调用）**（ADR-0035）:
设备离线超过宽限期，或委托达到后台阈值后，Run 可继续推进，Session 独立跟踪该调用。结果或到期作为输入送达，每个调用至多结清一次。到期仅表示停止等待，不能证明对端未执行（ADR-0035、0058）。
_Avoid_: 异步任务、离线队列、延迟调用

**Steer（插话）**:
EndUser 在 Run 进行中追加输入，以改变其后续方向而不终止它。
_Avoid_: 追加消息、打断

**Redo（重答）**（[提交契约](docs/adr/0077-durable-interactions-and-input-acceptance.md)）:
EndUser 让 Session 中最后一个符合 `session.State.RedoBlocker` 条件的 completed Run 以同一输入重新回答。接受即替代，旧 Run 不再进入模型上下文，其中卡片动作按 call_id 失效。日志与安全来源完整保留。决策和冲突响应只标明被替代事实的原始序号区间，不返回其内容。
_Avoid_: 重试（那是故障后的接管）、重新生成（产品文案可用）

**Worker**:
无状态的执行进程，认领 Session 并以 Attempt 推进其中的 Run。
_Avoid_: Node（Node 提供 Capability，Worker 执行 Run）、执行器

**Card（卡片）**（ADR-0032、ADR-0073）:
Agent 经入口 A 的 `show_card` 展示的结构化内容。随 v1 调用结果写入日志的兼容 Schema 由 L1 定义，L2 和客户端负责业务 UI，L0 对实际公开载荷做安全校验。
_Avoid_: 富文本消息、组件、Widget

**Card Action（卡片动作）**:
用户在卡片上点按钮或点选列表项并提交的输入。L1 按卡片版本校验字段并生成模型文案。L0 以旧 `(call_id, action)` 映射交互键和输入 ID，统一处理审核、跨端防重和过期拒绝。
_Avoid_: 回调、按钮事件、Postback

**Fault Rule（故障规则）**（ADR-0033）:
调试部署（`serve -faults`）中向本进程注入一种服务端故障的规则：类型（模型错误、限流、流中断、延迟、Worker 崩溃、内容安全不可用、设备目录不可用）、可选的 Session 与次数。
_Avoid_: 混沌实验、Mock 故障

**Delegation（委托）**（ADR-0031）:
一个 Run 把任务交给另一个 AgentDef 执行：在同一 BusinessLine、同一 EndUser 下派生子 Session 与 Run，父 Run 挂起等待其终态作为调用结果。Agent 在模型眼里是一种 Capability（`agent__<名称>`），子 Run 的能力不超出任何祖先的白名单。
_Avoid_: 编排、子 Agent（指 AgentDef 时）、多 Agent（泛指时）

**Artifact Handoff（工件交接）**（ADR-0055）:
委托的父子 Session 之间经平台复制传递 Artifact：父 Run 在委托参数中点名的工件复制进子 Session，子 Run 最后一条回复提到的子 Session 工件复制回父 Session。副本是目标 Session 的新工件，日志记 `ArtifactCopied`；工件本身从不跨 Session 共享。
_Avoid_: 共享工件、移交（Handoff 指 Worker 交出 Run）

**Decision（判断）**（ADR-0030）:
对"给定状态、有限合法选项"的问题由规则、小模型或 LLM 作出的选择，只缩小候选、追加约束或触发默认路径，从不放宽安全要求；影响后续执行的 Decision 记为 Event。
_Avoid_: 分类、路由（指模型路由时）、System 1（指模型类型时可用）

**Handoff（移交）**:
Worker 主动结束自己的 Attempt，把 Run 交给其他 Worker：以 `handoff` 挂起并立即归还 Session，由任意 Worker 恢复。用于优雅停机，以及只认领交互工作的 Worker 交出已成为长任务的 Run（ADR-0029）。与接管不同，它不是故障，不计入接管次数。
_Avoid_: 迁移、转交、让出

**长任务**:
按已完成的工作量达到后台调度阈值的 Run。标准循环累计模型回合、上下文压缩与输出 token，阈值见 [`workqueue.Classify`](internal/kernel/workqueue/workqueue.go)。长任务由通用 Worker 认领（ADR-0029）。
_Avoid_: 慢任务、后台任务

**恢复名额**:
用户对长任务做出审批或回答后，它在后台池中先被认领的一次机会，由下一个 Attempt 消费，不可叠加（ADR-0029）。它不让长任务回到交互池。
_Avoid_: 插队、加急

## 存储归属

**Shard（分片）**:
承载一部分 Session 或 EndUser 数据的独立存储单元；同一类键的同一个值，其数据归属同一分片。
_Avoid_: 槽位（槽位是映射单位）、业务线（业务线不是内核分片键）

**Slot（槽位）**:
由所属键稳定决定的逻辑归属单位，再由部署配置映射到分片；扩容时改变槽位的归属，不改变键到槽位的规则。
_Avoid_: 分片号、库号

**Control shard（控制库）**:
分片号为 0 的库，保存删除请求等单元控制数据。槽位表必须登记它。无效或无版本的持久 ID 不可回退到该库（ADR-0051）。
_Avoid_: 兼容库、槽位 0（它不等于控制库）

## 个性化与治理

**Memory（记忆）**:
跨 Session 留存的个性化信息，默认归属产生它的 BusinessLine。L0 管理隔离、Consent、Grant、审计与擦除屏障，L1/L2 定义分类、提炼、去重、召回与冲突处理。
_Avoid_: 画像、上下文、知识库

**来源绑定写入（SourceBinding）**:
以本 Run 已消费的日志事件、块选择器、原文字节摘要及规则版本约束最终写入命令。ADR-0075 记录其设计。当前 v2 效果规划拒绝携带 `source_binding` 的意图（ADR-0084）。

**Recall（召回）**:
入口 A 在 Run 开始时由 L1 检索 EndUser 的 Memory，L0 记录受管访问审计和 `MemoryRecalled` Event（ADR-0016）。当前 Run 的召回随该 Run 的输入进入模型上下文。
_Avoid_: 注入、加载（泛指时）

**Grant（授权）**:
EndUser 允许同一身份域中的另一条已登记业务线读取其在来源业务线中指定类别的 Memory。可撤销或设定期限，敏感类别还须满足来源方的 Consent（ADR-0064）。
_Avoid_: 共享、权限

**Consent（单独同意）**（ADR-0022、ADR-0073）:
由 BusinessLine 为 EndUser 登记的单独同意，按类别和声明方核验。撤回时立即封锁相应的受管访问。开启业务线功能不能代替个人同意。
_Avoid_: 授权（那是 Grant）、审批（那是 Approval）、opt-in、开关（指业务线配置时）

**Approval（审批）**:
执行高风险 Capability 前，由有权主体做出的单次确认。按 ADR-0073，高危凭据收口到受控适配器，审批须生成参数绑定凭证（绑定主体、动作、资源、关键参数与有效期；修改关键参数原批准失配）。效果审批以 Effect ID 作为跨端待办标识，拒绝记为派发前取消。
_Avoid_: 确认框、授权（与 Grant 区分）

**ApprovalProof（参数绑定审批凭证）**:
Gateway 在有权主体批准后签发的短期凭证，绑定批准主体、效果、能力版本、接收方、动作、资源、命令参数、安全投影摘要及有效期。凭证只对指定效果有效，执行方须验签并校核命令绑定及撤销代次。[ADR-0073](docs/adr/0073-kernel-business-layering-and-interaction.md)
_Avoid_: 身份令牌、步令牌

**ExecutionProof（执行许可）**:
Worker 为特定效果的一次投递签发的短期凭证，绑定接收端、命令摘要、期限、撤回代次与审批要求。免审效果也须持有执行许可并在线复核。[ADR-0082](docs/adr/0082-controlled-dispatch-and-receiver-authorization.md)

**Token（令牌）**:
由 BusinessLine 签发、证明调用方身份的短期凭证。用户令牌代表一个 EndUser，服务令牌代表业务线服务端；yanshi 只验证，不签发。
_Avoid_: 会话（与 Session 区分）、票据、凭据（泛指时）

**KernelKeyring（内核密钥环）**:
L0 按用途（`step_token`、`approval_proof`、`execution_proof`）及隔离域（单元、业务线）分隔的 Ed25519 密钥环。私钥仅由对应的 L0 签发角色持有，验签方从 JWKS 或公钥包获取公钥。[ADR-0014](docs/adr/0014-business-line-signed-tokens.md)
_Avoid_: 业务线身份签发密钥、共享密钥

**Retention（保留策略）**:
业务线为 Session 定义的闲置关闭与关闭后删除期限，可按 AgentDef 覆盖。另有绝对删除期限时取较早者。按保留期删除 Session 时保留已提炼的 Memory（ADR-0052）。
_Avoid_: 过期策略、TTL（泛指时）

**Usage（用量）**:
一次模型调用或沙箱执行消耗的资源（模型 token、执行时长）及按价格表折算的金额；独立于 Event 日志长期保存，不含 Session 与内容。这里的 token 指模型计量单位，与 Token（令牌）无关。
_Avoid_: 账单、消费记录

**Execution Call Budget（执行树调用预算）**:
根执行启动时固定的受管能力调用次数上限，整棵执行树共享。按派发计次，结果未知仍占用预留。

**Quota（配额）**:
在一个周期内允许的 Usage 金额上限：BusinessLine 每月一份，EndUser 每日一份。超出时拒绝新 Run、挂起进行中的 Run。
_Avoid_: 额度（指剩余量时可用）、预算（与 Policy 中的预算区分）、限流

**Tier（档位）**（[档位配置](docs/guides/configuration.md)）:
BusinessLine 为 EndUser 设置的配额档次（如会员等级），决定其每日 Quota；由业务线以服务令牌设置、内核按 EndUser 保存。权益本身由业务线管理。
_Avoid_: 会员、套餐、等级（指权益时）

**PriceList（价格表）**:
部署配置中每个模型的 token 单价与沙箱的时长单价，用于把 Usage 折算为金额。
_Avoid_: 费率、定价策略

**Moderation（内容安全）**:
对 EndUser 输入与模型输出的合规检查，在写日志之前进行；违规输入被拒绝、违规输出被替换为拒答文本。由可替换的提供商完成。
_Avoid_: 审核（泛指时）、过滤、风控

**Provenance（来源）**（ADR-0052、ADR-0073）:
一段内容由谁产生、是否对 Agent 说（本人、他人、外部、平台或模型），由可信接入点与平台推导，不由写入方自报。按 ADR-0073，受外部内容影响创建的定时或子任务须继承来源污点，不再通过平台定时洗白；并与 `data_labels` 一同保护所有外发出口（正文、附件、URL、卡片、工具与外部 Agent）。
_Avoid_: 出处、标签、说话人（那只是旁听中区分本人与他人的字段）

**Policy（策略）**:
约束 Run 能做什么的规则集合，涵盖 Capability 访问、Approval 要求、预算与内容安全。
_Avoid_: 规则、配置

**Execution Target（执行目标）**（ADR-0079）:
纯 L0 内核（`internal/kernel/target`、`cmd/yanshi`）维护的领域中性执行路由与硬安全上界登记，包含远端 Decider 端点、可选实时通话 `PrepareURL`、允许模型/实时模型白名单、能力集、修订上限、调用预算与委托深度/扇出，不含业务 Prompt、上下文策略或记忆 Schema。Session 以 `TargetRef` 固定目标 ID 与版本，后续按绑定查询（ADR-0081）。
_Avoid_: Agent 配置（指 L1 提示词与策略时）

**Data Grant（跨线数据授权）**（ADR-0064、ADR-0079）:
L0 维护的领域中性跨业务线授权记录（`internal/kernel/grant`、`data_grants`），以不透明 `Scope` 标识授权范围，由内核强制校验同身份域、有效期、即时撤销与 EndUser 注销级联清除。
_Avoid_: 记忆授权（仅限旧向量记忆子集时）
