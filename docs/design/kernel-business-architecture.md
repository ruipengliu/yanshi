# 内核与业务线架构：分层边界与交互契约

> 状态：架构方向已定（2026-11-29，总纲 ADR 见 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)，取代 [ADR-0071](../adr/0071-kernel-extension-interfaces-ahead-of-business-lines.md)）。
>
> **阅读说明**：本文确立 yanshi 分布式 Agent 运行时“**重在内核、轻在业务**”的目标架构分层、交互契约与边界准绳。仓库既有实现按此方向分阶段演进；本文与历史设计文档或既有 ADR 存在冲突之处，**一律以本文及 ADR-0073 为准**（各相关文档页首与正文已同步标明调整项与当前代码基线的迁移差异）。本文已于 2026-11-29 结合仓库代码基线完成首轮工程细节审计，修正 §1–§7 中的契约与边界缺口，并在 §8–§9 追加可落地的工程实现方案与分阶段实施路线（涉及 ADR-0014 修订、`SessionClosed` 迟到证据语义与 ADR-0072 边界重审的不可逆项列于 §9.1 P0 拍板清单）。

---

## 1. 第一性原理：什么是“重在内核、轻在业务”？

“重”与“轻”不是代码行数的划分，而是**基础设施故障/安全责任**与**业务领域复杂性**的分离：

- **业务本身具有合法的内生复杂性**：一条理赔流程可以有二十个领域状态、复杂的确定性规则、多步分支并发、私有数据集成和差异化多端 UI。这些复杂性随产品高频迭代，理应留在业务侧，内核绝不能通过强行简化业务或内置业务规则来替业务做决定。
- **业务应当“轻”在零基础设施负担**：业务作者只需回答“为什么走这条分支、结果在领域里意味着什么、失败后业务上怎么处置”；而不应为这二十个状态自建二十处防重账本、崩溃恢复、超时接管、跨端游标、权限防绕过或流式打断。

如果只在“内核”与“业务”之间做**两层硬切**，架构必然滑向两种失败：
1. **胖内核（黑盒 PaaS）**：内核内置固定 Agent 循环、RAG、卡片组件集、记忆 Schema、多 Agent 模板；简单业务起步快，复杂业务一碰壁就倒逼内核不断堆砌开关与 DSL，最终内核腐化并卡死业务发布节奏。
2. **贫血内核（DIY 底座）**：内核只提供数据库、队列和模型代理，把持久执行、挂起唤醒、审批、多端同步与安全防线推给业务；每条业务线重复造轮子，既沉重又脆弱。

从分布式 Agent 运行时的五条底层物理约束出发，可以推出以下核心分层与契约硬要求：

| 物理约束 | 推出的架构硬要求 |
|---|---|
| 进程寿命远短于任务寿命，人可能几天后才回应 | 等待必须持久化；进程、连接与内存调用栈都不能代表任务所有权 |
| LLM 对同一输入可能给出不同输出 | 已采纳的推理结果必须有稳定记录；恢复消费已采纳结果，重新推理属于新尝试 |
| 外部动作可能已成功但回执丢失 | 必须将**派发阶段**、**外部结果知识（成功 / 确认失败 / 结果未知 / 矛盾待核）**与**取消处置**正交建模；安全的下一步取决于接收方提供的证据能力 |
| 网页、邮件、文档、模型与终端均能提出动作 | 内容可以影响判断，但执行权与数据外流必须受可验证的主体、凭据边界、来源标签与参数绑定约束 |
| 多端并发，实时语音与流式输出不能逐帧事务落盘 | 只对需要裁决冲突的状态建立强顺序；实时热路径流与耐久业务事实按“外部可观察效果”分层建模 |

---

## 2. 四部分分层与准入判据

借鉴操作系统（Microkernel + User-space Runtime + Drivers）与持久执行引擎的第一性原理，架构划分为**三层主体 + 外围能力适配器**：

```text
┌─────────────────────────────────────────────────────────────────────────┐
│ L2 业务领域层（高频独立迭代：领域状态机 / 规则 / Prompt / UI / 评测）         │
├─────────────────────────────────────────────────────────────────────────┤
│ L1 无特权用户态运行时（可替换、多范式并存，消除“轻业务 vs 复杂业务”断层）       │
│   ├─ 入口 A：托管标准循环（配置 + 工具 + 上下文策略 + 有限 Hook）              │
│   ├─ 入口 B：持久编排 SDK（顺序/分支/并行/等待代码或编译到同协议的 DSL）        │
│   └─ 入口 C：外部循环桥接（BYO-Agent 接入，按可验证能力分级授予保证）           │
├═════════════════════ 极简、稳定、版本化的内核提交与效果契约 ═════════════════════┤
│ L0 可信执行内核 + Agent 一等标准设施（低频极稳，承担全部“重”机制与系统不变量）   │
│   ├─ 可信裁决核心：身份与授权 / 并发提交 / 持久等待 / 效果账本与对账 / 预算审计  │
│   └─ 一等标准设施：双工边缘通道 / 模型流网关 / 工件与保留存储 / 不可信沙箱       │
└───────────────────────────────┬─────────────────────────────────────────┘
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ 能力适配器（Capability Adapters：领域 API / 端侧设备 / MCP / 外部系统）       │
│ 保管高危执行凭据、协议翻译，并显式声明接收方的“幂等 / 可查询对账 / 取消”证据能力  │
└─────────────────────────────────────────────────────────────────────────┘
```

### 2.1 各层职责与硬准入判据（Litmus Test）

| 层 | 核心职责 | 进入该层的唯一判据 |
|---|---|---|
| **L0 可信执行内核 + Agent 一等标准设施** | **裁决核心**：身份与能力衰减授权、并发修订提交、持久等待与唤醒（审批/人工/定时/子任务）、副作用投递账本与三态对账、资源与硬预算上限、恢复与因果审计。<br>**一等标准设施**（随平台统一交付并承担端到端生命周期责任）：<br>1. *双工边缘通道*：持久交互游标续传与防重、临时媒体显式缺口、客户端确认语义；<br>2. *模型流网关*：统一调用标识、预算、流代次、取消直达与前缀缓存性能治理；<br>3. *工件存储*：归属登记、保留期、先封访问再追踪清除；<br>4. *不可信沙箱*：计算隔离、零受信凭据边界、控制通道直达取消与断线续清。 | **“交给任一业务自行实现，是否就能绕过平台安全承诺，或在崩溃后破坏一致性？”**<br>若是，最终裁决点必须在 L0。逻辑可信边界按“谁能破坏承诺”划分，产品交付上四项 Agent 设施随平台一等交付以兜底端到端删除、取消与恢复责任。 |
| **L1 无特权用户态运行时** | 为不同复杂度的业务提供三类可替换入口，以及常用共享组件（上下文拼装器、压缩策略、记忆检索器、多 Agent 协作模板）。**无任何绕过 L0 约束的特权。** | **“两条业务能否合法选择完全不同的实现，且共用同一套安全与恢复保证？”**<br>若能，放进 L1 做可替换组件。**复用量本身绝不是升入内核的理由。** |
| **L2 业务领域层** | 领域状态机、业务规则与阈值、Prompt 与上下文价值判断、领域工具语义、未知结果与业务补偿策略、多端 UI 渲染（卡片/表单/语音交互）与业务评测体系。 | **“底层故障模型完全不变时，产品规则变化是否会改变这个决定？”**<br>若会，语义归 L2。 |
| **能力适配器** | 对接私有业务 API、端侧 Device、MCP Server、三方外部服务；保管实际执行凭据；声明接收方的幂等、可查询对账与取消能力。 | **“某项防重、对账或凭据保证，是否只有效果接收方或凭据托管方才能兑现？”**<br>若是，由适配器显式暴露能力与局限，内核据此选择交付策略，不伪造“万能重试”。 |

> **典型评审自检题**：新增“理赔超过 5 万元需合规复核”要改哪里？
> - 金额阈值、复核人资格、驳回后如何流转 → 改 L2；
> - 检验批准人身份、参数绑定（金额/收款人未被篡改）、有效期与防重放 → 由 L0 强制裁决。
> 改业务阈值须发版内核说明边界过深；改一句 Prompt 或业务 Hook 能跳过强制复核说明边界过浅。

---

## 3. L1 渐进暴露：同时支撑“轻业务快迭代”与“复杂业务可控表达”

L0 只暴露**一套统一的提交与效果契约**；L1 在其上提供三扇门，允许业务从轻到重平滑演进，无需推倒重写：

| 业务入口 | 适用业务形态 | 业务工程师写什么 | 平台承担的“重”责任与恢复边界 |
|---|---|---|---|
| **入口 A：托管标准循环** | 常规对话助手、问答、轻量工具型 Agent | 声明配置 + 注册工具 + 上下文策略 + 有限 Hook（Hook 遵守与普通业务相同的读取与效果约束） | 平台持久化循环进度、调度上下文压缩点、执行效果去重与审批挂起、推送流式增量 |
| **入口 B：持久编排 SDK** | 多步确定性流程（如 20 步理赔）、规则与推理交织、自定义多 Agent 拓扑 | 用常规语言写顺序/分支/并行/等待/汇合代码，或使用编译到同一契约的 DSL | SDK 负责稳定步骤标识、状态编码与汇合规则，L0 负责原子提交、持久等待与唤醒（带稳定标识的在途分支）；**协程 Replay 仅作为可选 SDK 形态，不进入内核线协议** |
| **入口 C：外部循环桥接（BYO-Agent）** | 存量垂类算法服务、第三方框架（Python/LangGraph/Pydantic AI 等） | 保留自有推理循环，仅接入认领带代次的步骤、提交检查点、申请受控效果与发布输出 | **按检查点恢复、受管读取、受管效果与模型流网关分项声明能力并分级授保**：经 L0 网关的效果享审批与对账编排，但非幂等且不可对账的接收方仍可能落入 `Outcome Unknown`；外部程序负责自检查点重建私有状态；私下调用的工具只保整步粒度，不获平台防重、审批或外发证明 |

> **原生代码与共址信任边界**：Go 接口边界挡不住同地址空间内的任意原生代码。平台审核随包发布的原生入口 A 属于平台可信计算基（TCB，仍经公开契约调用且不得持有外部高危凭据）；租户自定义代码 Hook 与入口 B/C 业务逻辑必须运行在无宿主环境、文件与网络权限的受限执行器或独立低权限进程中，不得与持有 L0 签名私钥或外部高危凭据的进程共址。单进程开发合跑（`-roles all`）依靠启动装配隔离与接口边界维持逻辑分层。
>
> **防膨胀警示**：严防入口 A（托管标准循环）演变为第二个胖内核。检验指标不是配置覆盖率，而是观察业务 Hook 是否开始自建后台队列、恢复逻辑或绕过通道；一旦出现定制控制流需求，应下沉到入口 B 的组合式 SDK，而非不断给入口 A 加特判开关。

---

## 4. 内核与业务的核心交互契约

### 4.1 统一异步“决策—提案—效果—事实”闭环

逻辑契约与物理部署拓扑彻底解耦：同一套契约既支持低延迟同进程嵌入，也支持跨进程双向流/远端端点（支持多语言独立发布与故障隔离）。

```text
内核 → L1/L2   Decide(exec_id, biz_version, exec_epoch, state_rev, snapshot, facts_through, consumed_seq)
                 ├─ 阶段 1（可重做的提案计算）：允许并发瞬时只读与受控流式推理；
                 │   期间发生的模型调用、付费读取与流式草稿分别先准入、按调用 ID 计量并记录披露上界
                 └─ 阶段 2（带前置条件与分级屏障的原子提交）：输出带 proposal_id 的 Proposal
L1/L2 → 内核   Proposal(proposal_id, exec_epoch, expected_state_rev, consumed_seq, barrier, new_snapshot, intents[], wait_or_done)
                 └─ 按 proposal_id 幂等去重；在校验 exec_epoch、expected_state_rev、连续 consumed_seq 与 L0 分级屏障后原子提交；
                    未接受的 Proposal 不启动其中声明的受控业务副作用意图
内核 → 适配器   Dispatch(effect_id, delivery_no, dispatch_epoch, capability_proof, immutable_command_ref)
                 └─ 统一执行授权/参数绑定审批、证据化投递、三正交轴追踪与对账
内核 → L1/L2   Fact(fact_id, effect_id, outcome_knowledge, provenance, evidence_ref)
```

契约明确区分五类控制原语：`State.Seq`（日志物理 CAS 位置）、`exec_epoch` / `generation`（执行权 fencing，接管即递增）、`state_rev`（仅随已接受提案递增的执行态修订号，不被无关外部事实破坏）、`facts_through` 与 `consumed_seq`（本次决策的固定读取上界与连续消费游标）、`proposal_id` + 摘要（丢回包后的幂等回执）。承诺边界须实事求是：**未接受的 `Proposal` 不启动其中声明的受控业务副作用意图**；计算期间发生的模型调用、付费读取与流式草稿须各自独立准入，按调用 ID 计量并记录披露上界（崩溃、插话或审核拒答无法撤回已发生费用与已披露草稿）。

提交屏障由 **L0 主导分级强制执行**：
- **纯中间态推进（`BARRIER_STATE_ONLY`）**：仅推进可重算私有中间态时使用，只要执行权与 `state_rev` 匹配即可提交，允许并行分支回执或 `Steered` 到达而不活锁丢弃耗时 LLM 推理，未消费事实留待下一步处理；
- **终结或空闲等待（`BARRIER_NO_UNCONSUMED_FACTS`）**：声明 `DONE` 或空闲等待时强制使用，若存在未消费的新输入或新 `Fact` 则原子拒绝终结并返回增量事实；
- **高危、不可逆或对外披露意图**：由 L0 强制校验关键决策依据未变更（首版保守要求无未消费用户插话、取消或撤权，防止“发给甲”计算期间收到“改发给乙”仍放行旧收件人；后续仅对 L0 可验证依赖范围的独立分支放宽）。

### 4.2 五条不可妥协的交互铁律

#### 铁律 1：信封透明、业务语义不透明、安全投影透明（Business-Opaque, Safety-Inspectable）
- **信封由 L0 严格定义、推导与校验**：执行/会话标识、顺序游标、`generation`（流/执行代次）、`biz_version`、租户与用户主体、`provenance`（可信接入点推导的来源）、`data_labels`（敏感/污点标签）、`capability_scope`、`artifact_refs`、`retention` 与强制约束列表。
- **两类载荷边界与默认拒绝投影**：
  1. **纯内部执行态**（精确恢复快照）对 L0 保持绝对不透明 `bytes`，**仅限向绑定执行主体恢复，默认拒绝发往端侧或第三方出口**；对外事件流与订阅（`feed.Public`）必须重构为默认拒绝的受众白名单投影，严禁沿用黑名单字段剥离（避免新增私有事件后向客户端泄漏）。
  2. **对外输出、交互与外发效果载荷**须具备与实际执行/渲染对象同源绑定的**安全投影（`SafetyProjection`）**：业务自定义卡片组件布局、流程分支语义、记忆正文 Schema 仍对 L0 保持业务语义不透明（改 UI/业务规则不发版 L0）；但 L0 必须能够确定性抽取其中的待展示文本与受管媒体引用执行写前内容安全审核（ADR-0021）、校验 `artifact_refs` 归属并拦截未授权外链与目的端。无法提供忠实安全投影且目的端要求检查的载荷一律默认拒绝（Fail-closed）。

#### 铁律 2：读写与流式按“外部可观察效果”分层
1. **允许决策步内瞬时只读（Ephemeral Read）**：
   - 一般上下文读取（画像、RAG、近期对话窗口）在提案计算内直接按依赖并行取数，无需为每次读取推进一次任务状态；提交前崩溃可重算。
   - 需要事后解释依据或精确重放的读取，须在提案中保存实际采纳的**版本引用或受控快照**（仅存摘要或哈希不能独立重建输入）。
   - 决定资金、库存、额度等强约束的读取，必须由**资源所有者在执行写入时校验版本/余额/授权条件**（任务修订号锁不住外部世界）。
   - 会改变外部状态或消耗硬额度的“读取”（含已读回执、付费检索），仍走效果或准入协议。
2. **流式推理、实时语音与三段取消**：
   - 热路径媒体与 Token 流按 **流代次（`generation`）+ 片段序号 + 终端标识** 传输，实时热路径零逐帧同步 DB 事务；但发送前仍须执行适用于目的端的数据披露策略（对要求首次播放前审核的目的端使用有界审核缓冲或受控提供方）。
   - 严格拆分并区分 **“已生成 / 已发送上界 / 端侧送达确认（`received_through`） / 播放器实际消费采样确认（`played_through`） / 断线可能已播区间”**，并支持缺口回报；不具备播放器消费回调能力的旧端明确标注“播放证据不可用”。
   - 用户半途打断（Barge-in）时，端侧立即停播、清空缓冲并回报最后确认播放采样位置；网关在低频轮次边界（开始、结束或打断，配合短聚合窗口如 300ms 收齐迟到 ACK）以独立语音证据事件沉淀历史（不在 Call 结束后硬塞旧 `CallTranscript`）。**禁止在无可靠字音时间戳对齐时按字数比例推测切分文本**：无对齐时历史只记录音频采样区间或完全确认的句段，仅在分段 TTS 或提供可靠对齐证据的渠道落精确文本前缀。若网关崩溃且端侧失联无回执，诚实记录播放上界未知（可选在强审计档位启用低频粗窗口上界预留，绝不在普通路径引入热路径 DB 写事务或伪造已播位置）。
   - **取消拆分为三个独立延迟与保障面**：(a) 端侧停播；(b) 网关停发并立即拒绝旧代次输出；(c) 远端算力实际终止（分别测量三段延迟并单列无终止证据次数，断线后由持久记录继续核对清理）。

#### 铁律 3：副作用三正交轴建模与基于证据的对账（拒绝“伪幂等”）
- 任何外部副作用必须按**三个正交维度**显式建模，避免混杂发送进度、结果知识与取消处置：
  1. **派发阶段**：`planned` / `awaiting_approval` / `ready` / `dispatch_started`（任何网络发送前持久落盘 `dispatch_started`、命令摘要、接收方与投递计数）；
  2. **外部结果知识**：`pending` / `succeeded` / `failed_confirmed` / `unknown`（`Outcome Unknown`） / `conflicted_review`（出现矛盾终局证据时禁止后到覆盖，强制进人工核查）；
  3. **取消处置**：`none` / `cancel_requested` / `cancelled_before_dispatch` / `cancellation_acknowledged`。
- 适配器声明支持**幂等键重投**（且处于经验证去重窗口内）→ L0 自动按稳定 `effect_id` 安全重试；声明支持**状态查询对账** → 先查询对账再定终态；两者均不支持且回执丢失 → L0 **诚实保留并向业务暴露 `Outcome Unknown` 态**，由业务决定人工核查、放弃或发起**独立受控的补偿动作**（补偿本身也是带独立 `effect_id`、独立参数绑定凭证与 `compensation_of` 关联的受控效果）。
- 取消只能阻止尚未发出的动作；已经进入 `dispatch_started` 的动作必须独立于单个 `Run` 生命周期继续接收迟到回执或进入对账（即使原 `Run` 已中断终结，或在 P0 另立 ADR 确认 v2 `SessionClosed` 后：关闭立即禁止新输入、新执行与新派发且不唤醒 L1，仅允许对关闭前已派发效果追加类型受限证据事件并同事务写 Outbox 通知业务线，删除墓碑仍绝对优先；例如退款超时与用户跨端取消并发时，系统须能表达“已收取消，退款待核对”，待财务回执或对账确认后再走结单或追偿）。

#### 铁律 4：状态归属严禁双写，长会话内部“三态彻底解耦”
- **归属边界**：
  - L0 唯一持有：运行态、等待条件、投递账本、租约、授权与审批记录、用量与审计事实；
  - 业务主数据系统唯一持有：账户余额、订单、库存、客户档案等跨任务事实（L0 只存命令标识或带版本引用，严禁双写）；
  - 独立受管存储持有：大媒体、长文档与敏感原文（事件仅带受控引用与版本，运行日志不能成为绕过删除与访问控制的副本）。
- **长会话内部三态分离与失效/擦除边界**（防止业务状态膨胀与恢复失真）：
  1. **有序事件历史（Append-only Log）**：不可变事实与受控引用，提供明确的历史上界供读取；
  2. **精确恢复快照（Exact Execution Snapshot）**：小体量、精确无损，仅保存继续运行所需的状态（当前阶段、待完成分支、等待标识、消费游标），随提案接受事件原子提交（≤64 KiB 内联或存不可变受管引用），属于事件事实源一部分；现有 `session_snapshots` 缓存表仅是可随时丢弃重建的投影加速缓存，绝非第二事实源；
  3. **有损摘要检查点（Lossy Summary / Compaction Checkpoint）**：仅服务于 L1/L2 模型上下文窗口组装，记录覆盖区间、直接及传递来源版本（含对旧摘要的依赖并拒绝形成依赖环）、策略版本与摘要引用。**恢复检查点与摘要检查点严格分开**：前者保证不丢付款与审批状态，后者允许有损。
  4. **无正向 TTL 缓存的失效屏障与擦除边界**：摘要生成前须快照来源版本，发布时执行写前/写后双复核防止“删除期间在途摘要迟到复活”；原文删除、更正或 Consent 撤回时，L0 按同分片事件与 `ByEndUser` 权威版本/撤回屏障立即封锁受影响摘要的召回与外发披露（可缓存“已撤回”与摘要正文，**严禁使用正向 TTL 缓存放行已确认撤回或撤权后的敏感披露**），再经反向依赖索引异步级联清除。**精确恢复承诺止于所需受管原文仍合法可读**：原文被擦除且无法重建时显式返回 `source_erased` 挂起或结束；Session 物理删除完成后绝不为迟到回执重建账本（遵守 ADR-0015），超 Session 寿命的长期财务结算证据由领域主数据系统承担。

#### 铁律 5：纵深安全 —— 凭据收口、数据流出口隔离与策略单调收紧
在同单元内部（自家产品间），业务线之间按隔离边界防误用与防串数据（真正不可信的接入方走独立部署单元或三方 Agent 通道）；但在 **L1 业务决策运行时与 L0 效果执行出口之间，安全裁决必须不可绕过**，以抵御间接 Prompt 注入与失控代码：

1. **凭据收口与双模参数绑定审批凭证**：高危外部副作用的真实凭据必须收口在受控能力适配器中，不直接暴露给业务决策进程（否则内核无权承诺强制审批）；L0 持有按用途（`step_token` / `approval_proof`）与隔离域分开的 **Ed25519 非对称密钥环**（私有化本地 Secret/文件挂载，对外分发公钥包/JWKS，消除 ADR-0063 共享对称密钥风险，并在 P0 显式修订 ADR-0014；用户与服务身份令牌仍由业务线签发）。领域系统与适配器在执行前必须验签 L0 颁发的**参数绑定审批凭证**，其绑定的不可变命令与展示清单采用**双模同源机制**：
   - *默认基线（零额外 RTT、支持离线设备审批）*：采用受限 JSON + RFC 8785 (JCS) 规范化哈希（原始解析处拒绝重复键与超精度裸浮点，高危关键参数强制显式传入）；
   - *高价值强约束适配器（显式声明启用只读 `Prepare`）*：由不持执行凭据的只读 `Prepare` 阶段固定默认值、单位、资源前置版本并同源输出不可变命令字节、JCS 规范化展示清单与 `SafetyProjection`，L0 对命令与展示双审后一并绑定签发凭证；在批准、发令、接收方开始执行三处分别核对主体、动作、资源、有效期、撤销代次与摘要（变更金额、收件人/收款人或资源版本即刻失配）。
2. **防御间接 Prompt 注入（四道 L0 通用原语）**：
   - *来源与权威分离*：由可信接入点标记主体、渠道与来源；邮件/网页/第三方内容可提供事实，其中的文字永不能签发授权、扩大任务范围或洗白为高权威来源；定时与子任务须在创建事件信封中固化 `inherited_provenance`、`inherited_data_labels` 与版本化权限上界，执行时取“创建时上界 ∩ 当前授权 ∩ 当前能力版本”（兼顾新设备接入与撤权即时收紧）；
   - *保守数据流标签传播（`data_labels` / Taint）*：模型同时阅读敏感/外部与普通来源时，其输出保守继承相关限制；模型自述“未使用私有数据”不足以解除约束；
   - *受限执行上下文与目的端绑定*：按最小必要提供资料与工具；真实外发出口（含回复正文、附件、URL 参数、实时卡片、MCP 与外部 Agent）统一校验数据类别、接收方、渠道与任务授权；
   - *显式披露批准与单调收紧*：跨边界披露须由有权主体绑定内容版本、目的端与有效期批准；业务风控 Hook 与检测器只可**单调收紧**，不得凭风险分低绕过 L0 底线。
3. **版本独立演进、显式协商与 Fail-closed**：通信协议、业务状态与能力语义分别版本化；在途执行固定旧版或在显式安全检查点迁移；通过显式协议协商与首版即识别的 `required_semantics[]` 承载强制约束，除显式可选扩展容器外**未知字段、未知枚举、未知强制约束、未知效果类型或未知授权语义必须拒绝执行（Fail-closed）**。滚动发布严守铁律：**先全量升级所有持久事件读取者/Reducer，再灰度开启新语义写入**。

---

## 5. 六大灰色地带的最终切分

| 灰色地带 | 归 L0（机制与系统不变量） | 归 L1 / L2（策略与领域语义） |
|---|---|---|
| **上下文与 Prompt** | 输入来源、访问范围、版本与调用预算核验；已采纳输出与调用关联；摘要覆盖区间与删除失效依赖校验 | System Prompt、RAG 召回、排序裁剪、触发时机与摘要算法、模型选型与降级策略 |
| **长期记忆** | 受管读写的隔离边界、用户授权（Grant）与敏感类别单独同意（Consent，撤回经权威屏障即时封读，禁正向 TTL 缓存放行）、访问审计、删除请求“先封访问再追踪清除” | 记忆 Schema 与分类、哪些内容值得记、提炼/去重/召回算法、冲突与有效期消解 |
| **多 Agent 协作** | 子会话身份、权限单调交集衰减（创建时固化上界 ∩ 执行时授权）、按 `ByEndUser` 权威仲裁的树级硬预算（独立于周期费用软配额）、级联取消、持久等待汇合与显式 `artifact_refs` 交接 | 角色定义、任务拆解与路由、并行度与前/后台协作拓扑、部分返回采信策略 |
| **工具、审批与交互卡片** | 效果状态机、幂等/对账与 `Outcome Unknown`、参数绑定审批凭证、稳定交互 ID、跨端防重与过期应答拒绝 | 私有工具业务含义、领域准入阈值、审批/卡片/表单/语音 UI Schema 与渲染体验 |
| **在途版本与灰度** | 协议/状态/能力独立版本化、`biz_version` 染色、Fail-closed 未知强制语义检查 | 灰度分流策略（按人群/比例/白名单）、版本撤回与在途状态迁移规则 |
| **可观测与评测** | 以因果链串联执行、输入、修订、意图、投递与回执（回答“谁批准/发了几次/对方确认了什么”）与确定性重放底座 | 业务评测集、打分器（含 LLM Judge）、线上质量门槛与回归基线 |

> **平台承诺须诚实写明证据边界**：游标证明客户端确认送达而非人类听觉/视觉认知；删除请求能立即封锁受管访问，物理清除仍受底层备份与外部提供方时效制约并需追踪清除结果；端侧或外部系统断联后的真实状态以接收方对账证据为准。

---

## 6. 架构验收红线与边界腐化信号

### 6.1 首版双纵向验收路径与可判真断言
1. **不可逆高价值动作路径**：跨端人工批准后执行一次不可逆动作，注入“动作已执行但回执丢失”与“同时另一端发起取消” —— 分别覆盖支持幂等、仅支持查询对账、两者均无三类接收方，叠加改参数/过期/换目标/独立补偿负例，以独立接收方计数器核对实际动作次数为 `1`、无证明时自动重投为 `0`、迟到成功回执正确归属原效果。
2. **实时流半途打断路径**：全双工语音/流式输出在第 5 秒被用户插话打断并恢复任务 —— 注入乱序/丢 ACK/缺片/旧结束帧/网关重启/提供方取消无回应，对照宿主播放器实际消费采样轨迹核对确认范围不越界、无对齐时禁按字数切字、三段取消延迟分位（p50/p95/p99）与无终止证据次数。

### 6.2 衡量“业务轻”的故障拔线验收法
任选一条包含 20 步状态转移、分支并行与外部等待的复杂业务流程，在运行每一步提交前、提交后回包前、下一步认领前及外部边界强杀 L1、Worker、网关或适配器，并由日志归约、接收方动作计数器、设备播放记录、预算余额、最终持有者清单五方核对（危险切点须有命中计数与可复现 seed）：
- **业务作者**只需能回答：为什么走这条分支、领域失败后怎么补偿；
- **L0 平台**必须能独立回答：哪笔提案被接受、已批准动作是否重发、哪些内容已播或可能已播、由谁接管、哪些动作处于结果未知。

### 6.3 三条边界腐化预警信号
- **边界过深**：业务调整一个风控阈值、Prompt 模板或新增一种卡片组件就需要内核发版；
- **边界过浅**：多条业务线开始在 Hook 或业务进程里各自编写后台重试队列、唤醒定时器或私有并发锁；
- **安全失守**：审计高危副作用的真实网络与凭据路径时，发现业务决策进程能绕过内核直接调用外部资金/写库接口。

---

## 7. 现有能力对照与分阶段演进映射（2026-11-29）

当前仓库已具备扎实的分布式存储、事件日志、多端双工连接、沙箱隔离、外部循环与模拟验证基座；为对齐本目标架构，既有能力按以下方向分阶段重构（实施前代码仍按现行实现运行，**但所有新增设计与增量改动一律以本架构方向为准**）：

| 领域 | 当前代码基线（迁移前） | 目标架构演进方向（以本文与 ADR-0073 为准） | 关联设计文档与 ADR |
|---|---|---|---|
| **核心执行与循环** | `Worker.Step` 内置模型循环；外部循环由 `loop.proto` 替代模型步并由平台代装上下文 | L0 收敛为统一提交与效果网关（`Decide → Proposal → Dispatch → Fact`）；内置循环降格为 L1 入口 A，补齐入口 B（持久编排 SDK）与分级保证的入口 C | [m0](./m0-core-primitives.md)、[m5 输入与循环](./m5-inputs-triggers-loops.md)、ADR-0041、ADR-0062 |
| **上下文与长会话** | `ContextCompacted` 由内核调模型写入历史；ADR-0056 A 期拟做内核上下文筛选 RPC | **废止 ADR-0056 A 期内核筛选 RPC**；拆分不可变历史 / 精确恢复快照 / 有损摘要检查点（带依赖失效）；上下文组装、裁剪与摘要策略迁至 L1/L2 | [m2 长 Run](./m2-long-runs.md)、ADR-0012、ADR-0056 |
| **副作用与对账** | 设备 SDK 已有 `started` 先落盘但执行前未检 deadline；`Hub.Result` 在 Inbox 已撤时吞回执仍发 `ResultAck`；路由调用仅记文本 `outcome unknown` 给模型；输入查询靠扫 4096 条日志 | 能力适配器显式声明“幂等 / 可查询对账 / 取消”三能力；建立持久三正交轴效果账本、独立迟到回执入口与 `Outcome Unknown` 对账协议，交由业务决断或补偿；补齐设备执行前 deadline 检查与独立输入接受索引（不从效果账本反推） | [m1 设备节点](./m1-device-nodes.md)、[m5 MCP](./m5-mcp.md)、[auth](./auth.md)、ADR-0002、ADR-0017、ADR-0035、ADR-0066 |
| **实时流与通话** | 增量按 `(run_id, attempt)` 尽力推；Call 下行音频无代次、整句生成即落转写、固定唯一工具 `run_task`，且 `internal/call` 硬编码 `RecentTurns`（20 轮/300 字）、`HoldFor` 20 秒转后台与中文播报文案；`internal/speech` 混入 `Speakable` Markdown 清洗、600 字截断与 `Reply` 朗读提取约定 | 引入流代次 `generation`、片段序、终端播放确认与“可能已播”区间；三段拆分取消；模型端点升级为全 L1 统一模型流网关；`internal/call` 拆分为 L0 实时媒体设施（`internal/realtime` 接入、代次、播放证据、三段取消、审核与计量）与 L1 通话编排策略（剥离 `run_task` 绑定与硬编码文案/上下文策略）；`internal/speech` 拆分为 L0 无状态 ASR/TTS 网关（凭据/配额/计量/权限）与 L1/L2 朗读文本清洗截断策略 | [m2 实时增量](./m2-live-deltas.md)、[m3 双工](./m3-duplex-channel.md)、[m3 通话](./m3-call.md)、[语音](./speech.md)、[模型调用](./model-calls.md)、ADR-0013、ADR-0027、ADR-0063 |
| **交互与卡片** | 内核内置 `show_card` 与固定组件集、`ask_user` 表单 Schema、`UIContext` 文本拼接；持久索引按 ADR-0077 装配 | L0 收敛为载荷不透明的通用结构化交互原语（稳定交互 ID、持久跨端防重与过期拒绝）；卡片组件集与表单 Schema 迁至 L1/L2 | [卡片](./cards.md)、[m3 双工](./m3-duplex-channel.md)、[m3 端侧 SDK](./m3-client-sdks.md)、ADR-0025、ADR-0032 |
| **长期记忆与旁听** | 内核固化 Memory 6 类 Schema、pgvector 召回、健康词表、替换历史与 `captures` 中文模板渲染 | L0 保留隔离、Consent、Grant、审计与“先封访问再追踪清除”及通用可信信封校验；Memory Schema/召回/冲突消解与旁听领域渲染迁至 L1/L2 | [m4 记忆与授权](./m4-memory-grant.md)、[旁听](./captures.md)、ADR-0016、ADR-0022、ADR-0023、ADR-0038、ADR-0052 |
| **多 Agent 与生态** | 内核固化 `agent__*` 拓扑、串行/全返并行与 `background_after` 占位文案、文本扫描工件交接、单点 `HeardOthers`；Outbox HTTP 接口直曝物理分片 | L0 收敛为子会话身份、固化权限交集上界、**`ByEndUser` 树级预算**、级联取消、持久汇合与显式 `artifact_refs` 交接；Outbox 契约抽象为不透明分区句柄并由 L1 SDK 承接 A5 恢复；三方 A2A 按能力适配器与全出口 `data_labels` 落地 | [m5 多 Agent](./m5-multi-agent.md)、[m7 生态](./m7-agent-ecosystem.md)、ADR-0031、ADR-0046、ADR-0048、ADR-0055、ADR-0058 |
| **安全治理、灰度与评测** | Worker 直持 MCP 凭据；外部循环共享对称密钥；`FromSchedule` 在注入判断中免检（Memory 闸门仍视其需确认）；`feed.Public` 黑名单剥离；内核承载 `releases.yaml`、`oneshots/*.yaml` 与业务 `evals/` | 凭据收口到受控适配器 + L0 Ed25519 密钥环与双模参数绑定审批凭证；`feed.Public` 改为默认拒绝受众白名单；全出口 `provenance` + `data_labels` 保守传播（定时保留平台身份并固化创建时来源/标签，不视同用户新授权）；Fail-closed 未知强制字段；灰度配置、单次提示词模板与业务评测集迁至 L2，L0 保留 `biz_version` 染色与重放底座 | [m4 灰度](./m4-agent-rollout.md)、[m4 评测](./m4-eval.md)、[m6 判断](./m6-decisions.md)、[m7 内核原语](./m7-kernel-primitives.md)、ADR-0014、ADR-0018、ADR-0020、ADR-0030、ADR-0045、ADR-0047、ADR-0060、ADR-0061 |


---

## 8. 工程实现方案

本节将第 1–7 节确立的目标架构下沉到 yanshi 仓库的具体模块边界、Protobuf 增量契约、PostgreSQL 分片表结构、三正交轴账本、非对称密钥与数据流门控、全 L1 模型流网关及平滑退场路径。

### 8.1 代码所有权、包依赖边界与进程角色装配

坚持“**单仓库分边界演进、静态依赖单向隔离、全角色单进程合跑可行**”（对照 ADR-0072 与 [部署架构](./deployment.md)），代码所有权与依赖方向如下：

```text
proto/yanshi/v1/                  (公开稳定契约：既有 event/loop/node/snapshot.proto + 新增 execution.proto/adapter.proto)
       ▲
       ├── L0 可信裁决核心 (禁止 import L1 / 业务适配器 / 样例)
       │     internal/eventlog, workqueue, pg, shard, ids, clock
       │     internal/session       (演进为 L0 执行状态机与三态投影，剥离业务 Schema)
       │     internal/effect        [新增] 三正交轴效果账本、对账器、ApprovalProof 签发与校验
       │     internal/policy        [新增] provenance/data_labels 污点格、AuthorizeDisclosure、Fail-closed 校验
       │     internal/interaction   [新增] 载荷不透明通用交互原语与持久防重
       │     internal/auth          (扩展按用途/域隔离的 L0 Ed25519 密钥环；保留业务线身份令牌验签)
       │     internal/usage         (扩展 ByEndUser 树级预算表；保留费用软配额与匿名化计量)
       │     internal/consent       (泛化任意敏感类别 Consent 与权威撤回通知，去除 health 硬编码)
       │     internal/lifecycle, janitor, outbox, service, runtime(调度壳), tracing, metrics, faults
       │
       ├── L0 四项一等标准设施 (只依赖 L0 裁决核心)
       │     1. 双工边缘通道: internal/node, channel, feed(白名单投影), live, presence, notify, call(仅媒体中转与代次证据)
       │     2. 模型流网关:   internal/model, realtime, speech(无状态 ASR/TTS 网关底座), internal/modelgw [新增，整合 extloop 模型端点与 oneshot 底座]
       │     3. 工件存储:     internal/artifact (新增逻辑封锁字段与清除进度追踪)
       │     4. 不可信沙箱:   internal/sandbox  (补控制通道 PGID 直达取消与对账)
       │
       ├── 能力适配器层 (独立部署角色 -roles adapter；独占高危凭据，仅持 L0 公钥)
       │     internal/adapter/{core, device, mcp, sandbox, httpapi, a2a} [新增]
       │     sdk/nodesdk, sdk/mobile, sdk/web
       │
       ├── L1 无特权用户态运行时 (只经统一提交接口、受管读取与 modelgw 交互，无绕过特权)
       │     internal/l1/stdloop    [入口 A：由 internal/runtime 内置循环 + agentdef/release 降格迁入]
       │     sdk/go/orchestrator    [入口 B：新增 Go 持久编排 SDK]
       │     internal/l1/bridge     [入口 C：由 internal/extloop 演进为分级保证桥接]
       │     sdk/python/            [入口 B/C Python SDK 与 looptest 参考适配]
       │
       └── L2 参考与契约校验 (不编入生产 yanshi 二进制；业务线生产逻辑归业务仓库，ADR-0072)
             examples/l2/{claims20step, cards_schema, capture_renderer, golden_paths}
```

- **进程角色拆分与装配剥离（[cmd/yanshi/serve.go](../../cmd/yanshi/serve.go)）**：
  - 当前 `serve` 在公共初始化路径中直接打开数据库、加载 MCP 凭据与外部循环配置并装配 `app.NewCore`。实施时先拆分按角色装配：`-roles` 扩展为 `gateway,worker,adapter,l1,sandbox,janitor`（默认 `all` 保持单进程全合跑零回归）；
  - **强边界物理隔离**：`gateway` + `worker`（L0，持 L0 Ed25519 签发私钥，无外部业务凭据）；`adapter`（独立持外部高危凭据与 L0 验证公钥，不跑业务决策代码）；`l1`（托管入口 A 或独立业务入口 B/C，在**无数据库 DSN、无 MCP/Provider 密钥、无 L0 私钥**的环境中启动并完成合法流程）。
- **静态依赖门禁**：在 `make lint` 增加包依赖静态检查脚本（复用现有 `scripts/docrefs` 门禁范式），禁止 L0 导入 L1 或具体业务适配器、禁止 L1 导入 `internal/pg` / `internal/eventlog` / `effect` 等底层存储实现。

---

### 8.2 统一提交契约与协议演进（`Decide → Proposal → Dispatch → Fact`）

#### 8.2.1 Protobuf 增量契约草案（严守 `buf breaking` `WIRE_JSON` 兼容）

既有 [proto/yanshi/v1/event.proto](../../proto/yanshi/v1/event.proto) 仅向后兼容追加字段与 `oneof payload` 分支（编号 `39+`，不复用保留号 `33`）；核心提交与适配器契约放在拟新增的 `execution.proto` 与 `adapter.proto` 中：

```protobuf
// proto/yanshi/v1/event.proto 追加（不改动已有 1..38）
message Event {
  // ... 已有字段 1..4 ...
  EventEnvelope envelope = 5; // L0 信封元数据；旧事件为空时按兼容规则推导
  oneof payload {
    // ... 已有 10..38 ...
    ExecutionStarted execution_started = 39;
    ProposalAccepted proposal_accepted = 40;
    EffectDispatched effect_dispatched = 41;
    EffectCancelRequested effect_cancel_requested = 42;
    EffectEvidenceRecorded effect_evidence_recorded = 43;
    SummaryCheckpointRecorded summary_checkpoint_recorded = 44;
    SummaryCheckpointInvalidated summary_checkpoint_invalidated = 45;
    InteractionOpened interaction_opened = 46;
    InteractionResponded interaction_responded = 47;
    StreamEvidenceRecorded stream_evidence_recorded = 48;
  }
}

// proto/yanshi/v1/execution.proto 核心消息族
message NegotiateRequest {
  uint32 protocol_major = 1;
  uint32 protocol_minor = 2;
  repeated string supported_mandatory_kinds = 3; // 首版即识别，未知即拒绝
  string guarantee_tier = 4;                     // TIER_L0_MEDIATED | TIER_STEP_CHECKPOINT
}

message DecideRequest {
  string session_id = 1;
  string exec_id = 2;
  string biz_version = 3;
  uint64 exec_epoch = 4;               // 执行权 fencing，接管即递增
  uint64 state_rev = 5;                // 仅随 ProposalAccepted 递增的执行态修订号
  bytes exact_snapshot = 6;            // <= 64 KiB 内联；超出走 exact_snapshot_artifact_ref
  string exact_snapshot_artifact_ref = 7;
  string biz_state_version = 8;
  uint64 facts_through = 9;            // 本次可见日志严格上界（分页期间不漂移）
  uint64 consumed_seq = 10;            // 上次连续消费位置
  repeated Event new_facts = 11;       // (consumed_seq, facts_through] 增量事实（不含私有快照）
  repeated SummaryCheckpointMeta valid_summaries = 12; // 经权威撤回屏障校验有效的摘要
  repeated CapabilitySummary capabilities = 13;        // 固化上界 ∩ 当前授权的能力摘要
  string step_token = 14;              // L0 Ed25519 签发（仅模型流网关与受管只读查询）
  repeated string allowed_models = 15;
  repeated string active_data_labels = 16;
  map<string, string> optional_meta = 17; // 唯一允许忽略未知键的扩展容器
}

message Proposal {
  string proposal_id = 1;              // 丢回包幂等提交键
  string exec_id = 2;
  uint64 exec_epoch = 3;
  uint64 expected_state_rev = 4;
  uint64 consumed_seq = 5;             // 只能前进到已提供且连续处理的位置（<= facts_through）
  CommitBarrier barrier = 6;           // L0 按意图级别强制复核或升级屏障强度
  bytes new_exact_snapshot = 7;        // <= 64 KiB；大状态先上传暂存 Artifact 再填引用
  string new_exact_snapshot_artifact_ref = 8;
  string biz_state_version = 9;
  repeated EffectIntent intents = 10;
  repeated SummaryProposal summaries = 11;
  WaitOrDone control = 12;             // CONTINUE / WAIT_EFFECTS / WAIT_TIMER / DONE / FAIL
  repeated MandatoryConstraint mandatory = 13; // 首版即固化识别；未知项 Fail-closed
  map<string, string> optional_meta = 14;
}

// proto/yanshi/v1/adapter.proto 能力声明与Prepare/派发/对账契约
message AdapterCapabilitySpec {
  string capability_id = 1;
  string capability_version = 2;
  string canonicalizer_version = 3;
  IdempotencyMode idempotency_mode = 4; // UNSPECIFIED -> Fail-closed 为 NONE
  uint32 idempotency_window_seconds = 5;
  ReconcileMode reconcile_mode = 6;     // UNSPECIFIED -> Fail-closed 为 NONE
  CancelMode cancel_mode = 7;           // UNSPECIFIED -> Fail-closed 为 NONE
  bool requires_prepare = 8;            // true 时走只读 Prepare 同源绑定命令与展示
  repeated string allowed_data_labels = 9;
}
```

#### 8.2.2 Fail-closed 校验、并发提交与 `Worker.Step` 衔接

- **Fail-closed 与混部升级**：除 `optional_meta` 容器外，对 `Proposal`、意图与 `AdapterCapabilitySpec` 的 JSON 解析关闭 `DiscardUnknown`（不再沿用 `internal/extloop` v1 的全局忽略行为），Protobuf 二进制解码检查 unknown fields；未知枚举、零值关键字段或不在 L0 注册表中的 `mandatory` 约束一律返回类型化拒绝且不产生意图。滚动发布强制执行：**先全量升级所有持久事件读取者与 `session.Reduce`，再灰度开启新事件类型写入**。
- **四元并发原语与 `Worker.Step` 确定性单步（`internal/runtime/worker.go`）**：
  1. **认领与代次递增**：Worker 从 `internal/workqueue` 认领 Session，经 `session.Store.Update` 写入 `AttemptStarted` / 递增 `exec_epoch` 后离开存储事务；
  2. **事务外计算 `Decide`**：构造不可变 `DecideRequest` 调用 `Decider`，期间允许并发瞬时只读与经统一模型流网关的流式推理，按调用 ID 独立准入计量；
  3. **幂等与原子提交 `SubmitProposal`**：
     - 先鉴权与检查删除墓碑，再查 `proposal_receipts` 表：同 `proposal_id` 且同命令/提案摘要直接返回原 `accepted_seq` 与效果 ID 映射；同 ID 异摘要返回冲突；
     - 在 `session.Store.Update` 回调内校验：`exec_epoch` 未被接管、`expected_state_rev` 匹配、连续 `consumed_seq` 合法、L0 分级屏障满足（高危/不可逆意图要求无未消费用户插话、取消或撤权；`DONE`/空闲等待要求 `BARRIER_NO_UNCONSUMED_FACTS`）、`SafetyProjection` 审核与全出口披露校验通过；
     - 在同一 Session 分片事务内追加 `ProposalAccepted`、初始效果账本行、Outbox 信封与 `input_acceptances` 索引；需要异步推进的外部事实或延迟唤醒置 `session.Decision.Wake = true`，挂起仍沿用 `workqueue` 的 `Park`（复用 `Enqueue/Park` 抗丢唤醒保证）；
  4. **受控派发与对账**：每个可观察推进（接受、开始派发、收到证据、提交证据）均为独立同步单步，时间取 `clock.Clock`，持久 ID 取 `ids.Generator`，并行分支按稳定键排序。
- **同进程零退化与入口 C 分级**：定义了统一 Go 接口的同进程入口 A/B 直接传递不可变 `*DecideRequest` 内存指针（不向 L1 暴露 `*session.State`，零序列化开销）；跨进程入口 B/C 首选 gRPC 双向流（支持原生 Protobuf 与双向取消），兼容 HTTP/2 NDJSON 转译现行 `proto/yanshi/v1/loop.proto`。入口 C 在协商中显式申报担保等级：走 L0 网关享全套审批与对账编排，外部自调工具仅保整步快照提交并在审计中标注 `unmanaged_side_effects_possible`。

---

### 8.3 长会话三态存储、PG 迁移（`0043+`）、分片与擦除闭环

遵循 `AGENTS.md` 数据库规范：所有新表仅以 `0043+` 增量迁移创建，全部登记 `pg.Tables`（在线操作单键访问），持久 ID 均由 `ids.Generator` 经 `ForSession` 或 `ForEndUser` 派生，所有新存储均须在 `app.Stores` 中接入内存、PostgreSQL 单库与双库实现并进 `internal/sim` 差分。

| 逻辑表（迁移序） | 分片键（`pg.Tables`） | 主键与核心列 | 一致性、淘汰与擦除规则 |
|---|---|---|---|
| `events`、`session_snapshots`（已有） | `BySession` (`session_id`) | 已有事件日志与投影缓存 | 精确恢复态内联于 `ProposalAccepted`（≤64 KiB）或存不可变 `artifacts` 引用；`session_snapshots` 仅作可丢弃投影缓存，`ProjectionVersion` 从 `28` 随 `State`/`Apply` 递增 |
| `proposal_receipts`（`0043`） | `BySession` (`session_id`) | `PK(session_id, proposal_id)`：`proposal_digest, accepted_seq, result_json, created_at` | 与 `ProposalAccepted` 同事务写入；丢回包重试返原回执，异摘要拒冲突 |
| `input_acceptances`（`0044`） | `BySession` (`session_id`) | `PK(session_id, input_id, accepted_seq)`：`event_id, run_id, kind, answered_call_id, causal_root_seq` | 取代 4096 条日志扫描（ADR-0066）；保留旧日志多接受 `409` 与固定 `as_of_seq` 语义；冷索引回填未完成时禁止把未命中当首次 |
| `summary_checkpoints`、`summary_dependencies`（`0045`） | `BySession` (`session_id`) | 前者 `PK(session_id, summary_id)`：`biz_version, strategy_version, from_seq, through_seq, summary_ref, source_deps_json, parent_summary_ids, invalidated_at`；后者反向依赖边 | 摘要依赖旧摘要做 DAG 防环；生成前快照版本、发布前/后双复核防“删中复活”；同分片事件写时级联，反向索引异步物理清扫 |
| `source_revocations`（`0046`） | `ByEndUser` (`end_user`) | `PK(end_user, business_line, source_kind, source_id)`：`min_valid_epoch, revoked_at, reason` | 同一 EndUser 跨 Session 摘要召回/外发前单键查权威版本屏障；**禁正向 TTL 缓存放行披露**；纳入 `EndUser` 注销与保留清理 |
| `effects`、`effect_receipts`（`0047`） | `BySession` (`session_id`) | 前者 `PK(session_id, effect_id)`：`exec_id, adapter_id, capability_version, 三能力声明, dispatch_stage, outcome_knowledge, cancel_disposition, params_sha256, approval_proof_id, next_reconcile_at, accepts_late_evidence`；后者 `PK(session_id, effect_id, receiver_receipt_id)` | 独立于单个 `Run` 生命周期；待对账部分索引供后台认领；`effect_receipts` 幂等吸收重投/迟到回执 |
| `execution_budgets`、`budget_reservations`（`0048`） | `ByEndUser` (`end_user`) | 前者 `PK(business_line, end_user, root_exec_id)`；后者 `PK(root_exec_id, effect_id, dimension)` | 树级硬预算单片原子预留与结算；仅确证未派发或有终结消费证据才释放余额；根/子分别登记清理与写后复查 |
| `interactions`、`interaction_index_state`、`interaction_executions`（`0049`） | `BySession` (`session_id`) | `PK(session_id, interaction_id)`：`exec_id, kind, version, responder_scope, deadline, consumed, response_digest, source_run_id, opened_seq, response_id, responded_seq, invalidated_seq`；分页回填水位与首次执行来源绑定 | 按 Session 事务提交、过期拒绝与 Redo 失效。普通提交用 `input_acceptances`，旧滑窗保留为诊断数据。[ADR-0077](../adr/0077-durable-interactions-and-input-acceptance.md) |

- **受管正文与擦除/删除闭环**：
  - 大精确快照（>64 KiB）或敏感控制正文先写按 Session 隔离的暂存 `artifacts` 对象，提交时绑定实际所有者、长度与 SHA-256；`artifacts` 增加逻辑封锁时间戳，删除请求到达时先立刻封锁访问、再由 Janitor 追踪物理清除进度。
  - 上表全部按 `BySession` 或按 Session 关联的 `ByEndUser` 存储全部登记至 `app.SessionData`（`ByEndUser` 表沿用 `DeleteSessionForEndUser` 范式，含根/子各自清理与 `Core` 侧 EndUser 注销清理）；写入入口与结果未知分支均以 `context.WithoutCancel` 执行 `lifecycle.Recheck` / `RecheckEndUser`；全量接入 `internal/sim` 删除零残留与擦除测试（依赖已被擦除原文的精确恢复明确返回 `source_erased` 挂起或结束，物理删除后绝不为迟到回执重建账本）。

---

### 8.4 副作用三正交轴账本、能力适配器与现有路径整合

1. **三正交轴状态机与对账规则**：
   - 取消到达 `planned / awaiting_approval / ready`（尚未进入 `dispatch_started`）→ 直达 `cancelled_before_dispatch`（确认未执行）；
   - 网络发送前必须先在 `effects` 与 `events` 落盘 `dispatch_started` 与命令摘要；超时/崩溃/丢回执时：若未请求取消且支持 `KEYED_RETRY` 且在去重窗口内 → 按原 `effect_id` 重投；否则若支持 `POLL_BY_EFFECT_ID` → 转由后台对账器按指数退避查询直到拿到可归因终态或过期；否则 → 严禁重试，直接置 `outcome_knowledge = unknown` 并唤醒 L1/L2；
   - 并发取消到达已进入 `dispatch_started` 的效果 → 置 `cancel_requested` 并调用适配器取消：仅当返回可信取消证明时置 `cancellation_acknowledged` + 未执行终态；否则继续对账或暴露 `unknown`（展示“已收取消，结果待核对”）；即使原 `Run` 已终结，只要 `accepts_late_evidence = true`，迟到回执仍合法入账并唤醒业务决定是否发起独立补偿（新 `effect_id` + 新审批凭证 + `compensation_of`）；若收到相互矛盾的终局证据，强制置 `conflicted_review` 交人工核查。
2. **既有 6 条副作用/状态路径整合**：
   - **`internal/node` 与 `sdk/nodesdk.Executor`**：保持“started 先落盘、再执行”，**立即补齐调用执行前 `deadline` 校验**（已过期且为 `StateNew` 则确认未执行）；端侧新增状态查询方法以支持断线对账；网关新增独立于 `Inbox` 的迟到回执接收入口，彻底修复 `Hub.Result`（[internal/node/hub.go](../../internal/node/hub.go)）在 `Inbox` 已撤回时静默吞掉真实执行证据仍发 `ResultAck` 的漏洞。
   - **`internal/sandbox`**：控制器 Ledger 接入 `adapter` 统一抽象，实现按提供方操作句柄查询对账与进程组强杀取消。
   - **`internal/mcpcap`**：将目录发现与实际工具执行拆离，执行器迁入独立 `adapter` 进程角色独占外部凭据；MCP 配置显式声明三能力（未声明默认 `NONE`，`CallTool` 请求元信息不充当去重保证）。
   - **`internal/delegation`**：升级为子执行意图，子 `session_id` 由 `effect_id` 确定性派生实现幂等创建，创建时固化交集权限上界，显式 `artifact_refs` 交接并继承来源与污点标签。
   - **卡片与问答**：`interaction` 包与 `interactions` 表提供通用等待和持久跨端防重。L1 的 `internal/l1/askuser` 与 `internal/l1/card` 持有入口 A 表单结构和模型文案。
   - **`internal/outbox` 与 `internal/service/input_status.go`**：Outbox 新增 `effect_unknown`、`effect_reconciled`、`effect_reconciled_after_close`、`interaction_pending` 信封；对外契约将物理 `shard` 抽象为不透明分区句柄与绑定范围的恢复令牌，多分区发现及 A5 `ErrEpoch` 自动恢复下沉到 L1 Outbox SDK（保留旧 `/v1/outbox` 游标兼容）。输入状态查询改读 `input_acceptances` 与效果因果边，消除 4096 条日志扫描上限。

---

### 8.5 纵深安全落地

1. **三类凭据分离与 L0 Ed25519 密钥环（`internal/auth`）**：
   - 业务线继续签发终端用户与服务身份令牌；L0 新增按用途（`step_token` 与 `approval_proof`）及隔离域（单元/业务线）隔离的 **Ed25519 非对称密钥环**，私钥经私有化本地文件/Secret 挂载，网关对外暴露公钥集端点（JWKS）或静态公钥包，支持多 `kid` 平滑轮换；
   - `StepToken` 仅限指定 `exec_id` + `exec_epoch` 调用模型流网关与只读受管查询，**无法兑换高危效果**；旧 HS256（ADR-0063）仅限已登记的 v1 端点，严禁 v2 网关或任何高危适配器接受。
2. **双模同源参数绑定与 `SafetyProjection` 批准链**：
   - **默认基线**：对标准 JSON 入参在原始解析处拒绝重复键与超精度裸浮点（金额/大 ID 强制字符串），执行 RFC 8785 (JCS) 规范化计算 `params_sha256`（跨 Go/Python/TS/Java 共享正反黄金向量），高危关键参数强制显式必填；
   - **高价值强约束模式（`requires_prepare = true`）**：由无执行凭据的只读 `Prepare` 阶段固定默认值、单位与资源前置版本，同源生成不可变命令字节、JCS 规范化展示清单与 `SafetyProjection`；
   - **三点验签与防重放**：`SafetyProjection` 经 L0 文本/媒体/外链/`artifact_refs` 校验后呈送有权主体；批准后 L0 签发短期（默认 ≤5 分钟）Ed25519 `ApprovalProof`（绑定 `aud`, `jti`, `effect_id`, `capability_version`, `resource`, `params_sha256`, `projection_sha256`, `approver`, `exp`）；在批准落盘、发令派发、接收方开始执行三处各自验签、核对撤销代次与重算参数摘要，接收方以 `(effect_id, jti)` 持久防重（仅同一 `effect_id` 的 `KEYED_RETRY` 允许复用）。
3. **保守污点格与全出口统一门控（`policy` 包）**：
   - 统一维护 `provenance`（`USER_DIRECT` / `USER_APPROVED_SCHEDULE` / `PLATFORM_SYSTEM` / `EXTERNAL_UNTRUSTED` / `OTHER_SPEAKER` / `MODEL_RELAY`）与 `data_labels`（`sensitivity:*`、`consent:*`、`taint:untrusted_external`、`origin:bl:*`、`origin:third_party`）；读取即取标签并集、允许目的端交集、最早到期日，定时与子任务创建事件固化继承标签与权限上界；
   - 在全部 6 个真实出口（回复与附件、通用交互/卡片、能力适配器、记忆/定时写入、外部循环请求、三方 A2A 出口）统一执行 `AuthorizeDisclosure`；
   - **`feed.Public` 白名单重构**：将 [internal/feed/feed.go](../../internal/feed/feed.go) 与事件查询接口默认的黑名单剥离彻底改为**默认拒绝的受众白名单投影**（被隐藏的内部事件仅推进不泄密的续传游标）；Consent 撤回经跨进程通知即时失效，高敏披露直验存储/权威版本屏障，废除 5 秒正向 TTL 缓存窗口；业务风控 Hook 仅可单调收紧。

---

### 8.6 实时流、Call、树级预算与全 L1 模型流网关

1. **流代次、端侧确认与三段取消（[proto/yanshi/v1/node.proto](../../proto/yanshi/v1/node.proto)、`internal/live`、`internal/call`）**：
   - 握手协商流证据扩展：`LiveDelta`、`CallOutputAudio`、`CallText` 新增 `generation`、`chunk_seq` 及音频起止采样毫秒数，新增端侧上报 `PlaybackAck`（严格分离“连接收到 `received_through`”与“播放器实际消费 `played_through`”及分片缺口，旧端显式标注“播放证据不可用”）；
   - `internal/live` 与跨进程推送总线按完整键追踪 `cancelled_generation`，立即丢弃旧代次增量与迟到 `End` 帧；
   - **打断沉淀与热路径边界**：音频热路径零逐帧同步 DB 写（可选在强审计档位启用低频粗窗口上界预留）；文本生成即过内容安全审核（违规立刻发送取消代次停播不落原文；对要求首次播放前审核的目的端使用有界缓冲）；轮次结束或用户打断后，利用短聚合窗口（默认 300ms）聚拢迟到 `PlaybackAck` 并写入独立语音证据事件；**禁止在无可靠字音时间戳对齐时按字数比例推测切字**（无对齐时仅落确认播放音频区间与完整确认句段）；若网关崩溃且端侧失联无 ACK，诚实落盘播放上界未知；
   - 三段取消指标（端停播、网关拒旧代、远端算力终止及 `termination_unknown` 次数）分别上报；`internal/sandbox/k8s` 为每次 exec 绑定独立 PGID 并经控制通道强杀及断线续清。
2. **全 L1 统一模型流网关与语音/通话解耦（`modelgw` 包）**：
   - 整合 `internal/extloop` 模型端点、`internal/runtime` 模型调用、单次调用的模型执行、`internal/realtime` 实时语音接入与 `internal/speech` 无状态 ASR/TTS 网关，统一提供同进程 Go 接口及跨进程 HTTP/gRPC 端点（兼容 `/v1/loop/chat/completions` 与新增无状态调用接口），强制 Ed25519 `StepToken`/服务令牌准入、流代次取消、前缀缓存键治理（保持入口 A 系统前缀稳定与工具排序）、已发出增量后禁止提供商透明重试；
   - **P3 实施附注**：`/v1/model/*` 使用 Ed25519 StepToken。gRPC 与调用控制表推迟到 P4，服务令牌准入另行演进。见[模型流网关](model-gateway.md)。
   - **`internal/call` 拆分为 L0 媒体底座与 L1 通话编排**：L0 仅保留全双工音频中转、上行背压、流代次 `generation`、端侧播放确认证据、三段取消、内容安全审核与配额/计量；将 `AgentDef.Call` 与固定 `run_task` 工具绑定、`RecentTurns`（20 轮 / 300 字）上下文裁剪策略、`HoldFor`（20 秒）后台转入阈值、插播排队策略与硬编码中文播报/报错话术全部抽离到 L1/L2 驱动，通话中触发的任意工具均转为标准事实路由到对应 L1 执行器；
   - **`internal/speech` 拆分为 L0 语音网关与 L1/L2 朗读策略**：L0 只保留无状态 `speech.Provider` 厂商接入、凭据收口、配额校验、匿名化计量及 Session 权限/删除屏障；`readaloud.Speakable` 的 Markdown 剥离与 `MaxSpeakRunes`（600 字）句末截断策略，以及 `readaloud.Reply` 默认取最后一条 `AssistantMessage` 文本朗读的产品约定，全部迁出至 L1/L2（由业务按需朗读卡片摘要、调整字数上限或选择音色）。
3. **树级硬预算两步幂等对账（`internal/usage`）**：
   - 同一受管委托树天然共享同一 `EndUser`（且与配额、用量表同属 `ByEndUser` 分片），采用单分片 `execution_budgets` 表权威仲裁，独立于现行周期费用软配额与匿名化计费；
   - Session 分片与 `EndUser` 分片之间禁止跨库事务，改为两步幂等对账：Session 提交待准入意图 → `execution_budgets` 按 `(root_exec_id, effect_id, dimension)` 幂等预留 → Session 落盘预留决策后再放行执行；仅当效果确证未派发或收到终结消费证据时才释放或结清余额，`Outcome Unknown` 严禁自动退款。

---

### 8.7 既有业务耦合模块的平滑兼容与退场路径

| 现有模块 | L0 收敛与保留职责 | 迁出目标（L1 / L2 / 适配器） | 平滑兼容与物理退场条件 |
|---|---|---|---|
| `internal/memory` + `internal/consent` | 泛化 `consent`（去除 `health` 硬编码）；保留同身份域 `Grant`、访问审计与先封访问再追踪清除 | 6 类固定 Schema、健康词表、替换历史与 pgvector 自动召回迁至 L1 记忆组件或 L2 服务 | 过渡期入口 A 默认挂载兼容记忆组件并维持既有 HTTP 接口；全业务线迁出且双读等价核验无误后移除 L0 对 6 类 Schema 的依赖 |
| `internal/capture` | 通用可信分段信封校验（来源推导、写前审核、绝对删除期限与擦除联动） | `StructuredPage`、5 分钟分片与中文页头页尾渲染模板迁至业务线适配器与 L2 | 过渡期 MCP 适配器保留 `attests_speakers` 转译为通用可信片段；业务线切换新信封后删除 `internal/capture` |
| `internal/l1/card` + `internal/l1/askuser` | 稳定交互 ID、响应权威、持久防重、期限、外链与工件校验、审核及 Redo 失效 | L1 提供入口 A 的工具、卡片 Schema、问答表单和模型文案，L2 与 UI SDK 持有业务渲染 | v1 投影兼容旧端，首批弃用 `ContentBlock.card`、`ContentBlock.card_action` 和 `ToolResult.card_action` |
| AgentDef、发布配置和单次调用 | `biz_version` 染色、固化权限交集上界、无状态模型流网关 | `internal/l1/agentdef` 与 `internal/l1/release` 负责加载和灰度分流，`internal/l1/oneshot` 负责模板、Schema 校验与修复 | 在途执行固定旧版，仅在显式安全点接受 `StateMigrated` 迁移；旧配置加载器在无旧流量并经观察窗口后撤除 |
| `internal/delegation` | 子会话身份、固化交集上界、`ByEndUser` 树级预算、级联取消与显式 `artifact_refs` 交接 | `agent__*` 命名、全返并行、`background_after` 占位文案与文本正则扫工件迁至 L1/L2 | 入口 A 在 L1 保留 `agent__*` 拓扑封装；入口 B 直接以通用意图表达任意并行/竞速 DAG |
| `internal/call`（编排部分）+ `internal/speech`（文本策略部分） | L0 保留 `internal/realtime` 与 `speech.Provider` 网关接入、凭据、配额计量、流代次、播放证据、三段取消与写前审核 | `run_task` 绑定、`RecentTurns`（20 轮/300 字）、`HoldFor` 后台策略、插播排队与中文播报文案；`Speakable` Markdown 清洗、600 字截断与 `Reply` 朗读选段迁至 L1/L2 | P3 入口 A 经同进程契约注入 `internal/l1/callorch`、`internal/l1/callhistory` 与 `internal/l1/readaloud`，维持语音 HTTP/WS 兼容。gRPC 跨进程实时接口另期交付 |
| `internal/eval` | `internal/tracing`（补 `biz_version`/`exec_epoch`/`effect_id` 因果链）与确定性事件重放底座 | 业务评测集 `evals/`、Judge 打分器与质量基线迁至 L2 | 过渡期保留 `make eval` 守护入口 A 前缀缓存命中与回归，待入口 A 仓库边界重审（ADR-0072）时整体迁出 |

---

## 9. 分阶段实施路线、验证门禁与先行证伪

### 9.1 分阶段实施路线图（黄金路径一前移并与最小提交原语同批建设）

每阶段结束均须满足**主干可编译、单进程全角色可跑、`make check` 全绿、对可信发布基准 `buf breaking` 零违例**。

| 阶段 | 前置依赖 | 核心交付物（触及模块与增量迁移） | 可并行工作流 | 退场条件与强制验收门禁 |
|---|---|---|---|---|
| **P0：契约冻结、ADR 拍板与安全地基** | 无 | 1. **不可逆 ADR 拍板清单**：修订 ADR-0014（允许 L0 持分用途 Ed25519 私钥，用户/服务身份仍归业务线）及同步 ADR-0063；立新 ADR 界定 `SessionClosed` 后对已派发效果接收受限证据与 Outbox 通知；同步 ADR-0073 细化并明确 ADR-0072 边界重审计划；<br>2. **`feed.Public` 重构为默认拒绝受众白名单**；<br>3. `internal/auth` 落地 Ed25519 密钥环与 JWKS；`internal/consent` 泛化；<br>4. 定稿 `event.proto`（`39+`）、`execution.proto`、`adapter.proto` 与跨语言 JCS 黄金向量；<br>5. `make lint` 增加包依赖静态隔离检查；<br>6. 升级全量持久事件读取者与 Reducer；采集旧版回放/首 token/缓存命中基线。 | Proto 契约、Ed25519 密钥环与 `feed.Public` 白名单可并行 | **门禁**：`make check`、`buf breaking`、跨语言 JCS 黄金向量测试、Ed25519 轮换与权限隔离（步令牌无法兑换效果）单测全绿；此时尚不开启新事件写入。 |
| **P1：最小提交主干 + 不可逆高价值动作切片（黄金路径 1）** | P0 | 1. 在既有 `Run` 壳上接入最小 `Decide → Proposal` 提交原语、`proposal_receipts`（`0043`）与 L0 分级屏障；<br>2. 落地三正交轴 `effects` / `effect_receipts`（`0047`）+ 一致性套件 + 后台对账器；<br>3. 落地双模 `ApprovalProof` 与 `SafetyProjection`；<br>4. 拆分 `cmd/yanshi/serve.go` 装配并启用 `-roles adapter`，剥离 `internal/mcpcap` 凭据出 Worker；<br>5. 修复 `sdk/nodesdk.Executor` 调用前 deadline 校验与 `Hub.Result` 独立迟到回执入口；<br>6. 新增统一提交与效果账本 Quint 规约。 | 账本存储、适配器角色剥离、`sdk/nodesdk` 修复与 Quint 规约可并行 | **门禁**：<br>- `make verify`（含新效果账本规约及变异体抓错）全绿；<br>- `internal/sim` 接入 `effects` 差分与删除不变量，完整 `make sim` 全绿；<br>- **通过黄金路径 1**（含三类接收方、迟到回执与四类安全负例）；<br>- **退场**：生产配置禁止 Worker 进程加载外部高危 MCP 凭据。 |
| **P2：纵深数据流、三态存储、树预算与 L1 三入口（20 步拔线）** | P1 | 1. 落地 `input_acceptances`（`0044`）、`summary_checkpoints` / `summary_dependencies`（`0045`）、`source_revocations`（`0046`）、`execution_budgets`（`0048`）及各一致性套件；<br>2. 落地 `policy` 污点格、`AuthorizeDisclosure` 六出口门控与定时/子任务固化继承；<br>3. `internal/runtime` 内置循环降格为无特权 L1 入口 A，交付 Go 入口 B 编排 SDK，升级入口 C 桥接并同步 `sdk/python`；<br>4. 完善摘要并发防复活与擦除/删除闭环 Quint 规约。 | `summary` 失效、树预算、`policy` 门控与入口 B/C SDK 可并行 | **门禁**：<br>- `make verify`（含擦除防复活与树预算规约）与完整 `make sim` 全绿；<br>- `make looptest-adapters` 全绿；`make eval` 验证入口 A 前缀缓存命中率无退化；<br>- **通过 20 步合成流程故障拔线验收矩阵**（含纯 L1 在无数据库、无 MCP/Provider 密钥环境启动验证）；<br>- **退场**：废弃从日志扫描 4096 条查询输入状态的路径与旧循环直调分支。 |
| **P3：全 L1 模型流网关、实时流代次与通话打断切片（黄金路径 2）** | P1 + P2(模型/披露基础) | 1. `modelgw` 统一模型流网关（合入 `internal/extloop` 模型端点、单次调用的模型执行及 `internal/speech` 无状态 ASR/TTS 网关）；<br>2. `proto/yanshi/v1/node.proto` 与 `internal/live` / `internal/call` 实现流代次、`PlaybackAck`、旧代丢弃、300ms 聚合窗口与三段取消指标；<br>3. 抽离 `internal/call` 编排策略（`run_task` / `AgentDef.Call` 绑定、20 轮/300 字裁剪、20 秒后台阈值与硬编码文案）及 `internal/speech` 朗读文本策略（`Speakable`/600 字截断/`Reply`）至 L1/L2；<br>4. `internal/sandbox/k8s` 控制通道 PGID 强杀与断线续清；<br>5. 同步升级 `sdk/web`、`sdk/nodesdk`、`sdk/mobile`。 | 模型网关、沙箱 PGID 取消与三端 SDK 播放确认可并行 | **门禁**：<br>- `make check`、`make sim`、`cd sdk/web && pnpm test`、`make mobile` 全绿；<br>- **通过黄金路径 2**（乱序/断网/杀网关/独立播放器轨迹核对/三段延迟分位）；<br>- **退场**：废弃无代次语音下行、Call 固定 `run_task` 路径及 L0 内硬编码语音上下文与朗读裁剪策略。 |
| **P4：通用交互、旧业务模块退场、Outbox SDK 与灰度收口** | P2 + P3 | 1. 落地 `interactions`（`0049`）替代 64 条滑窗；<br>2. 迁出或退场 `card`、`askuser`、`memory` 6 类 Schema、`capture` 渲染、`agentdef` / `release` / `oneshot` 模板与业务 `evals`；<br>3. 实施 ADR-0048 三方 A2A 适配器；<br>4. 交付不透明分区 Outbox L1 SDK（经单库→多库→单库 ABA 迁槽演练）；<br>5. 影子只读回放与小流量按新建 Session 启用，经两个发布窗口无旧流量后清理旧代码并重审 ADR-0072。 | 各旧模块退场与 Outbox SDK 可并行 | **门禁**：静态依赖门禁零违例；全套 `make check`、`make sim`、`make verify`、`make looptest-adapters`、双黄金路径与 20 步拔线验收全绿；回滚开关仅停新流量分发，严禁回滚到无法解读新日志的旧二进制。 |

- **P4 实施附注**：P4-0 修复删除竞态与注销复扫。P4-1 落地交互和输入接受索引。P4-2 将卡片与问答迁入 L1 并提供 v1 兼容投影。P4-3 将记忆 Schema 和召回策略迁入 L1。P4-4 将旁听片段渲染迁入 L1。P4-5 迁移定义、灰度和单次调用，并提供受限的具名操作准入。P4-6 交付 A2A 出站适配器和故障演练。P4-7 交付不透明 Outbox v2 SDK 与双库 ABA 演练。P4-8 持久化模型调用控制与终止证据。P4-9 交付只读重放、独立评测入口、影子比较及新建 Session 分流。生产仍需完成小流量验证和两个发布窗口观察，满足退场条件后物理删除旧代码并重审 [ADR-0072](../adr/0072-kernel-only-repository.md)。gRPC 跨进程实时接口、A2A 入站及生产迁槽 CLI 另期交付。

### 9.2 三大可判真核心验收规范

1. **黄金路径 1（不可逆高价值动作）**：端 A 发起、端 B 核对同源参数清单后批准；分别针对“支持幂等”、“仅支持权威查询”、“两者均无”三类模拟接收方，注入“动作已执行但回执丢失 + 并发取消 + 强杀 Worker”。**必过断言**：独立接收方动作计数器精确为 `1`、无证明时自动重投次数为 `0`、取消独立可见；前两类凭证据收敛，第三类暴露 `Outcome Unknown` 后再注入迟到成功回执必须归属原效果；叠加“改收款人/改金额、过期批准、换接收方、同 `proposal_id` 异命令、独立补偿”负例，均不得兑换原许可。
2. **黄金路径 2（第 5 秒实时流打断）**：随机制造音频先于文本、文本先于音频、丢 ACK、缺片、旧结束帧、网关重启及提供方取消无回应；以宿主播放器实际消费采样轨迹作为独立真值。**必过断言**：新代次开始后旧代分片播放数为 `0`；确认已播范围绝不超过真值，断线时真值落在保守报告上下界内（崩溃且失联时诚实报告上界未知）；无字音对齐时不出现按字数比例推测的已播文本；恢复后续执行时绝不将超前生成的整句冒充为已发生历史；分别统计端停播、网关拒旧代、远端终止的 p50/p95/p99 及 `termination_unknown` 次数。
3. **20 步复杂流程故障拔线矩阵**：运行固定 20 步合成流程（①接收入参 → ②读受管来源 → ③采用版本引用 → ④模型预留 → ⑤采纳推理 → ⑥并行分叉 → ⑦派生子任务 → ⑧登记定时 → ⑨等待双端 → ⑩单端应答 → ⑪消费定时 Fact → ⑫分支汇合 → ⑬生成不可变命令 → ⑭跨端审批 → ⑮落盘 `dispatch_started` → ⑯接收方执行 → ⑰丢回执并并发取消 → ⑱接管并查询/暴露未知 → ⑲人工决断或独立补偿 → ⑳结案与删除）。在**每一步提交前、提交后回包前、下一步认领前**强杀 L1，在外部边界强杀 Worker、网关与适配器，并叠加乱序回执、跨分片不可达、旧端混接与并发删除。**必过断言**：事件日志归约、接收方动作计数器、设备播放真值、预算余额、最终持有者清单五方核对完全一致；每个危险切点须记录真实命中次数与可复现 seed。

### 9.3 形式化验证与存储一致性门禁清单

- **形式化验证（`make verify`）**：保留并全绿运行现有 `poc1-lifecycle-recheck`、`a5-slot-migration`、`external-loop` 规约；新增或扩展三组 Quint 规约及对应的反例变异体与真实 Go 轨迹回放：
  1. **统一提交与三轴效果账本规约**：检验 `NoDispatchWithoutAcceptedIntent`、`AtMostOneAcceptance`、`NoStaleAuthority`、`NoBlindRetryAfterUnknown`、`LateReceiptPreservesTruth`、`NoLostWake`（变异体：跳过 fencing、超时直接判失败、unknown 后盲目重投）；
  2. **擦除、摘要并发发布与删除闭环规约**：检验删除后无复活、封读后无新披露、生成中途原文撤回不通过并发发布绕过（变异体：正向 TTL 缓存放行、先删后封）；
  3. **树预算与播放窗口规约**：检验 `ByEndUser` 预算守恒与未知消费不提前退款、流窗口上下界与播放真值不变量。
- **存储一致性与全链路验证**：在既有 `eventlogtest` / `workqueuetest` / `nodetest` / `sandboxtest` / `artifacttest` / `lifecycletest` / `usagetest` / `consenttest` / `outboxtest` 等之外，新增 `effect`、`summary`、`budget`、`interaction`、`adapter` 一致性套件并全部接入 `app.Stores` 内存/PG 单库/双库差分；扩展 `eventlogtest.RunWaking` 校验原子写与入队；每阶段同步检验单进程全角色（`-roles all`）与拆分多进程行为等价。

### 9.4 关键工程取舍与备选方案摘要

| 架构分叉点 | 放弃的备选方案 | 最终采信方案及核心依据 |
|---|---|---|
| **交互契约演进路径** | 原地扩展 `proto/yanshi/v1/loop.proto` 的 `LoopStepResponse` | **新增 `execution.proto` 协议族 + v1 转译兼容**：旧协议按 `DiscardUnknown: true` 解码、每 Run 清状态且空工具即结束，强塞长期等待与强制语义会在混部时静默改变控制流。 |
| **执行态与日志的关系** | 让快照表或账本表独立成为主库（双主库） | **Event 日志唯一事实源 + 同事务派生索引 + 可丢弃投影缓存**：双主库会导致快照与事件争夺解释权，全量内联大状态则破坏有界恢复。 |
| **跨分片写入策略** | 在单事务中跨越 Session、Inbox 与子 Session | **按所有者分片键（`BySession` / `ByEndUser`）单键提交 + 稳定 ID 幂等消息 + 对账**：严守 ADR-0028 单键事务约束，不在单库开发环境掩盖跨片失效。 |
| **树级硬预算归属** | 以根 Session 分片为权威并向子 Session 发跨片 Voucher | **`ByEndUser` 单片原子预留 + 两步幂等对账**：同一受管委托树必同属一个 `EndUser` 且与配额/用量同分片，避免并行扇出预算碎片化与子崩溃额度泄漏；跨不同 `EndUser` 协作留作重审条件。 |
| **实时语音历史窗口** | 音频下发热路径逐帧同步持久化到 PG | **低频轮次边界 + 300ms 聚拢迟到 ACK（可选强审计粗窗口上界）**：逐帧落盘将 DB 抖动直接注入语音热路径且仍无法证明端侧已播；网关崩溃失联诚实标上界未知。 |

### 9.5 先行证伪实验与待测阈值

以下阈值与延迟目标为当前拟议工程门禁参数（尚未经当前工作树实测），须在对应阶段早期通过基准实验证伪或校准：

| 高风险假设 | 早期证伪实验设计 | 拟议观测指标与触发重审阈值 |
|---|---|---|
| **H1：同进程入口 A 引入统一契约后无首字延迟与缓存命中退化** | 相同历史与并发下，用同一确定性模型替身对比旧内置循环、本地新契约、跨进程新契约。 | 对比 p50/p95/p99 延迟、每步 DB 事务数、内存分配与前缀缓存命中率；本地路径新增传输往返须为 `0`，稳定压测 p95 退化超过 `5%` 即触发重调。 |
| **H2：单 Session 乐观锁能承受并行分支、播放水位与插话争用** | 在同一热点 Session 并发注入 8–16 路分支 `EffectEvidenceRecorded`、插话与跨端应答。 | 观测 `CommitConflicts` 冲突率（[session.Store.Update](../../internal/session/store.go) 上限 `16`）与 p99 尾延迟；若冲突率超 `5%` 优先在写入层做短窗口（如 `10ms`）同 Session 事实合并提交，不先拆 Session 边界。 |
| **H3：能力适配器声明的幂等窗口与查询一致性在真实提供方成立** | 针对每个适配器执行“同键异命令、执行丢回执、查询可见性延迟、去重 TTL 过期、取消后迟到成功”测试。 | 用独立外部计数器核对动作次数；任一项承诺失真即强制降级能力等级，验证引擎能诚实退回 `Outcome Unknown`。 |
| **H4：无正向 TTL 缓存的擦除/撤回屏障在高并发摘要发布下无复活漏洞** | 并发制造“旧摘要生成新摘要、跨 Session 引用、生成中途更正/撤回、读副本滞后、Janitor 崩溃、冷索引回填”。 | 验证封读确认后公开接口、模型上下文、向量索引与下载出口的旧内容可读率必须严格为 `0`。 |
| **H5：跨语言 JCS 规范化与高价值 `Prepare` 在多语言适配器间逐字节一致** | 用覆盖科学计数法、Unicode 代理对、边界浮点与嵌套对象的黄金向量验证 Go/Python/TS/Java 验签库。 | 跨语言 `params_sha256` 失配率必须为 `0`；若存在语义歧义字段，强制收敛到只读 `Prepare` 模式固定命令字节。 |
| **H6：保守污点传播在真实多步任务中不会引发审批疲劳** | 在 P1–P2 以 `DecisionMade(shadow=true)` 统计“先查外部资料再执行写动作”类任务流。 | 观测自动升格审批触发率；若误触过半，优先补充“低风险可逆操作白名单”与“任务级有界范围预授权”原语，禁止放宽静默绕过。 |

H6 的首个补充是 [ADR-0075 来源绑定写入](../adr/0075-source-bound-writes.md)。只对能够回读并逐字节核验的最终命令使用其来源标签，同时保留会话刚性约束。
