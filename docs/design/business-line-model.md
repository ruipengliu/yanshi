# 业务线模型：内核承接业务线的规范

> 状态：**草稿**（2026-11-28），Claude 起草，经 Gemini（gemini-4-neon-xhigh）独立方案与对照评审两轮整合，方向已由负责人批准、未定稿、未实现 · [ADR-0067](../adr/0067-business-line-model.md)（保护域、清单、命名空间与契约）、[ADR-0068](../adr/0068-business-line-draining-and-offboarding.md)（停用与卸载，2026-11-28 定稿）、[ADR-0069](../adr/0069-cross-line-delegation.md)（跨业务线委托）、[ADR-0070](../adr/0070-eval-adapter-protocol.md)（评测适配协议）；除 ADR-0068 外均为"方向，待定稿" · 依赖：[Persona 架构](./persona-architecture.md)（ADR-0043）、[鉴权](./auth.md)（ADR-0014）、[M7 内核原语](./m7-kernel-primitives.md)、[M7 Agent 生态](./m7-agent-ecosystem.md)（ADR-0048）、[输入、触发与外部循环](./m5-inputs-triggers-loops.md)（ADR-0062）、[委托](./m5-multi-agent.md)（ADR-0031、ADR-0058）、[Session 生命周期](./m2-session-lifecycle.md)（ADR-0015）、[部署](./deployment.md)

## 0. 结论

内核要承接多条业务线，就要由内核给出"业务线是什么"的规范，而不是由第一条业务线（xinli）的实际做法倒推。本文的定义：

- **业务线是内核之上的一个不受信任的保护域**：内核独占执行语义、来源推导、内容安全、审批、配额与物理删除；业务线只能通过内核开放的接口与声明影响执行，权限只收紧、不放大（§2）。
- **一条业务线 = 一份清单 + 业务侧服务**：清单在一个目录里声明身份、策略、自有的定义与对外导出；业务侧服务（BFF、领域存储、MCP 能力、外部循环、出站消费）运行在内核进程之外（§4）。
- **三个流程的边界**：输入在内核外处理、经统一检查点进入内核；推理由内核运行声明式循环，或由业务线的外部循环决策、内核执行动作；输出在内核审核写日志后，由业务侧消费出站流处理（§5）。业务代码不进入内核的提交路径（§3）。
- **业务线之间只有两种交互**：调用对方导出的 Agent（跨业务线委托），经 Grant 读取对方的 Memory。不直接调用对方的工具（§7）。
- **生命周期是一等概念**：接入、升级、停用（可逆的排空）、卸载（不可逆、清除数据）（§8）。

## 1. 目标与要求

目标：把分布式 personal agent 系统中复杂的部分沉淀在内核——分布式任务（持久化、排队、重试、接管、幂等）、端到端交互（多端连接、审批与提问、增量、送达）、数据处理（来源与信任、内容安全、删除、配额）——让业务线只关注业务数据流与推理链路，轻量、灵活、快速迭代。

要求：

1. 内核主动提出明确的业务线规范，机制清晰、尽量灵活。
2. 抽象在业务线这一层成立，不以 xinli 为模板；xinli 是第一个使用者。
3. 不等第二条业务线出现再设计：规范是内核既有职责的完善（ADR-0043 的 2026-11-14 修订，见 §10）。
4. 覆盖三个基本流程：输入处理、推理计算、输出处理。
5. 业务线之间的交互（调用、数据共享）纳入规范。

## 2. 参考模型

评判标准：① 内核不变量不放松（AGENTS.md"不变量"）；② 同一单元内互不信任的业务线彼此隔离；③ 三个流程上的灵活性（业务线可用任意语言与框架）；④ 跨业务线组合时权限单调收紧；⑤ 私有化部署时单进程仍能运行，`internal/sim` 仍能验证。

| 模式 | 能对上的 | 对不上的 | 在本模型中管哪一层 |
|---|---|---|---|
| 微内核 + 能力安全 | 内核执行不可绕过的闸门，业务在"用户态"；能力白名单取交集、委托不扩大权限（ADR-0031、ADR-0060） | 本身不涉及打包与发布 | **主干**：保护域、闸门、跨业务线的权限 |
| 持久化执行（Temporal 一类） | Run 对应工作流执行，工具调用对应带幂等的 activity，输入对应 signal，外部循环的步令牌对应 task token | 要求业务方写确定性的工作流代码；LLM 推理本身不确定；没有来源与信任模型 | Session / Run 的执行语义（内核内部，已有） |
| 应用清单与导出组件（Android） | 清单声明组件与权限，组件显式导出才可被其他应用调用，卸载时清除数据 | Slack、Shopify 一类 SaaS 平台预设平台统一身份与 webhook 推送，与业务线自签令牌（ADR-0014）、出站流拉取（ADR-0046）不符，只借清单与导出语义 | 打包、导出、生命周期 |
| 端口与适配器 | 业务线的输入、输出处理就是边界上的适配器 | 只描述边界形状 | 三个流程的边界 |
| Actor / 虚拟 actor | Session 有身份、信箱、单写者 | 业务线是上百万 Session 的治理域，不是一个 actor；actor 的私有内存状态与任意消息，与"状态只来自事件日志"、来源推导冲突；Akka 默认最多一次投递 | 只作理解 Session 的辅助视角，不进规范 |
| 事件驱动与流处理 | 出站消费、渠道投递 | 没有长期 Session、审批、挂起 | 业务侧适配器的实现方式，不进规范 |

## 3. 硬边界：业务代码不进入内核的提交路径

内核内部只接受业务线的**声明**（策略、白名单、定义）。业务线的**代码**只在边界上运行：提交输入之前、工具回调（MCP）、外部循环的一步、上下文策略（ADR-0056，可选）、消费出站流时。原因：

- `Worker.Step` 是确定性的单步，`internal/sim` 依赖它在任意两步之间注入故障；
- 来源由平台从事件推导（ADR-0052）：业务代码一旦能改写输入或输出，就能把外部内容洗成"用户原话"；
- 故障域：业务代码的崩溃、泄漏、慢调用不能变成内核的故障。

被否决的入核形式：

| 形式 | 结论 | 理由 |
|---|---|---|
| 进程内钩子（Go 插件、回调） | 否决 | 打破隔离与故障域，锁定 Go |
| 沙箱化函数（复用云端沙箱） | 否决 | 沙箱无网络（ADR-0008、ADR-0053），访问不了业务库与 API；冷启动慢；沙箱只运行不可信的模型代码 |
| 嵌入式 WASM 纯函数 | 暂不做，留作远期选项 | 能隔离、计步、确定，但无 I/O，覆盖不了多数业务；只有实测某个高频、零 I/O 的纯变换因网络往返突破延迟目标时再立项，其输出仍须经内核审核与来源推导 |

进程外调用的往返（内网毫秒级）相对模型推理（百毫秒到秒级）可以忽略。

## 4. 一条业务线的组成

### 4.1 清单

一条业务线一个目录，收拢目前分散在 `businesslines/*.yaml`（`auth.BusinessLine`）、`mcp/*.yaml`（`internal/mcpcap`）、`-agents` / `-oneshots` 多目录与各自的 `releases.yaml`、`-loops` 目录（`cmd/yanshi/serve.go` 的参数定义）中的配置。示意布局（名称待定）：

```
lines/<业务线>/
  manifest.yaml      身份、策略、MCP 与外部循环登记、导出
  agents/            本业务线的 AgentDef 与 releases.yaml
  oneshots/          本业务线的 Oneshot 与 releases.yaml
  evals/             用例与基线
```

`manifest.yaml` 的内容：

| 部分 | 字段（示意） | 现状对应 |
|---|---|---|
| 身份 | 名称、公钥、`identity_domain`、生命周期状态 | `auth.BusinessLine` 的 `keys`、`identity_domain`（ADR-0064） |
| 策略 | 保留期、健康类同意开关、档位与配额、Oneshot 并发上限 | `auth.BusinessLine` 的 `memory`、`oneshots`；保留策略；`internal/usage` 的档位 |
| 能力登记 | MCP Server、外部循环服务、可选的上下文策略服务 | `internal/mcpcap` 的登记、`-loops` |
| 导出 | 对其他业务线开放的 Agent 及其暴露方式（§7.5） | A2A 入站的 `a2a_inbound`（[M7 Agent 生态](./m7-agent-ecosystem.md) §3.2） |
| 引用 | 本业务线使用的其他业务线导出（§7） | 无 |
| 执行资源 | 可选的专属 Worker 池 | `-worker-business-lines` |

单元级的配置不进清单，仍由运维独占：价格表、分片表、步令牌密钥、单元的 MCP 出网白名单。

清单配 JSON Schema 与离线校验命令（与现有的启动校验共用代码），在 CI 中运行。

### 4.2 定义的归属与命名

现在 AgentDef 与 Oneshot 的名字是全局命名空间，归属只靠业务线配置的 `allow`（ADR-0060），两条业务线不能各有一个 `assistant`，也不能各自独立发布与撤回同名定义。改为：

- **目录即归属**：定义只能出现在所属业务线的目录里；业务线只能使用自己的定义、显式共享的定义（`shared/`，由单元运维维护）与它引用的其他业务线导出。
- **规范名 `<业务线>/<名>`**：新写入日志的 `SessionCreated.agent` 等字段用规范名；旧的无前缀名作为别名继续解析，历史日志照常重放（ADR-0004）。
- `allow` 列表在过渡期保留，之后由"目录即归属 + 引用"取代。

### 4.3 内核侧的运行态

内核按清单装配每条业务线的一组状态，全部在 `app.NewCore` 中构造：令牌校验、按业务线隔离的定义、MCP 与外部循环登记、配额与同意闸门、出站流过滤、可选的专属 Worker 池。这些都是参数化的通用机制，不含业务代码。

### 4.4 业务侧的运行态

运行在业务线自己的进程中、语言不限：BFF 与短令牌签发（ADR-0014）、领域存储（Persona 是一种可选范式，不是必需）、MCP 能力服务、可选的外部循环与上下文策略服务、出站流的消费与投递、跨 Session 的编排。

## 5. 三个流程

| 流程 | 业务线做什么（内核外） | 内核做什么 | 边界 |
|---|---|---|---|
| **输入处理** | 渠道与采集适配、识别（语音、图片、webhook）、按删除粒度划分 Session（[生命周期](./m2-session-lifecycle.md) §3.1）、以幂等键与 `input_id` 提交 | 统一检查点（`internal/service/checkpoint.go`）：验签、拒绝只能由平台写入的字段、去重、输入审核（ADR-0021）、准入与配额、来源推导、日志与队列同事务提交并唤醒；定时与触发（ADR-0045）；输入状态查询（ADR-0066） | 提交 Input 的那一刻 |
| **推理计算** | 选择推理方式并提供：声明式的 AgentDef、外部循环服务、MCP 工具、可选的上下文策略 | 三级推理：**单次调用**（Oneshot，无 Session，ADR-0047）、**内置循环**（AgentDef 的 `model`，前缀缓存最好）、**外部循环**（AgentDef 的 `loop`，外部只决策、内核执行动作并写日志，ADR-0062；外部服务的模型调用经步令牌回到内核模型端点，ADR-0063）。工具、设备、沙箱、委托、`ask_user` 一律经内核路由，审批、重投递、审核统一处理 | 外部循环的一步、MCP 调用、上下文策略调用 |
| **输出处理** | 消费出站流或事件流，投递到渠道、推送；跨 Session 编排；在 MCP 调用中完成领域事务 | 写日志前的输出审核（ADR-0021）、卡片校验（ADR-0032）、Memory 写入闸门与条件审批（ADR-0023、ADR-0061）、增量推送、与日志同事务写出站信封（ADR-0046） | 出站流的游标 |

上下文策略（ADR-0056 A 期，已定稿、未实现）是内置循环与外部循环之间的中间档：保留内置循环的低延迟与前缀缓存，同时让业务线按 Run 选择上下文材料。它列为推理端口的可选扩展点，按 ADR-0056 的重审条件实施。

## 6. 契约

按调用方向分两类，治理方式不同：

**业务线调用内核（入向）**：建 Session、提交输入、定时、回答与审批、输入状态、出站流、Memory 与 Grant、EndUser 删除、单次调用、用量与配额等，目前是 `internal/httpapi` 中约 46 个服务令牌路由，请求与响应多为手写 JSON，没有机器可读的 schema；xinli 用手写客户端 `apps/xinli/kernel`。

- 请求与响应补上 `proto/` 中的消息定义（2026-11-28 负责人决定，§12 第 1 项），沿用 ADR-0006 的工具链与 `buf breaking`；JSON 线上格式用 `protojson` 的 `UseProtoNames` 保持现有的 snake_case，二进制体与 SSE 路由在契约文档中单独说明。由 proto 生成官方服务端 SDK（先 Go、后 Python；封装令牌刷新、幂等键、错误码与重试、出站流游标的恢复），xinli 迁移到同一 SDK。
- 不另建入向的一致性套件：入向行为由内核自己的 `authz_test.go`、e2e 与 `internal/sim` 保证，再建一套属于重复。

**内核调用业务线（出向）**：外部循环、MCP、上下文策略、评测夹具。这些由业务线实现、内核消费，**每一种都配黑盒一致性套件**：

| 出向接口 | 契约 | 一致性套件 |
|---|---|---|
| 外部循环 | `proto/yanshi/v1/loop.proto`（ADR-0062） | 已有 `internal/extloop/looptest` |
| MCP 与 yanshi 扩展（`_meta` 的身份、`yanshi/captures`、`yanshi/page_options`、`yanshi/page`） | 现在只有文字（[旁听](./captures.md) §12），Persona 自行复刻（`persona/mcpserver`）。先用语言无关的 JSON Schema 冻结线上格式，再由各语言 SDK 封装类型 | 新增，校验身份元数据、分页选项与结构化页 |
| 上下文策略 | ADR-0056 | 随 ADR-0056 实施时新增 |
| 评测夹具 | 现有夹具契约（[Persona 架构](./persona-architecture.md) §3.4、Q33） | 随评测适配协议（§10）新增 |

**参考业务线**：在仓库中建一条最小的参考业务线（不用 Persona，只用外部循环与 MCP，业务很简单），覆盖全部接口，接入 `make check` 与 `internal/sim`。它同时是规范的可执行示例、出向套件的被测对象、新业务线的脚手架，也是"规范没有被 xinli 绑住"的反向验证。

## 7. 业务线之间的交互

只有两种，都经内核中转：

### 7.1 调用：跨业务线委托

A 的 Run 调用 B 导出的 Agent：内核在 B 名下建子 Session，由 B 的 AgentDef 处理，结果写回 A。复用委托的全部机制：路由调用、能力交集、相邻委托并行与 `max_fanout`、工件复制交接（ADR-0055）、后台转交（ADR-0058）、追踪的 `link_trace_id`（ADR-0065）。异步联动（A 的结果触发 B 做事）用后台委托实现，不在内核中另建业务事件订阅。

这取代 ADR-0031 中"委托不跨业务线"的限制（现在 `internal/delegation/delegator.go` 中子 Session 沿用父 Session 的业务线），兑现 [M7 Agent 生态](./m7-agent-ecosystem.md) §4 与 Q25 的预留。

### 7.2 数据：经 Grant 读取 Memory

沿用 ADR-0003 与 ADR-0064：只读、撤销即时生效、记录访问；只在同一身份域内。业务领域数据（例如 Persona）经业务线自己的对外 MCP 与 OAuth 共享，内核不代管业务库。工件不共享引用，一律复制交接。

### 7.3 不开放的交互

- **不直接调用对方的工具**：A 的模型直接驱动 B 的 MCP 写入，会绕过 B 自己的 AgentDef、写入闸门与审批策略。A 要 B 做事，只能请 B 的 Agent 去做。
- **不用服务令牌代表对方**：A 的服务令牌不能以 B 的身份提交输入。业务侧之间若要联动，A 调用 B 自己的业务 API，或经 A2A 入口。

### 7.4 跨业务线调用的规则

| 方面 | 规则 |
|---|---|
| 身份 | 只在两条业务线声明了相同的非空 `identity_domain` 时走平台内委托；子 Session ID 按 EndUser 的槽位派生（ADR-0051），只有同一身份域才能保证父子是同一个人。不同身份域或不同单元一律视为三方，走 A2A 与 OAuth（ADR-0048） |
| 授权 | 三道条件都满足：B 在清单中导出了该 Agent；A 在清单中引用了它、并在 AgentDef 白名单中列出（`agent:<业务线>/<名>`）；EndUser 给过调用授权（Grant 从 Memory 类别扩展出 `kind: delegate`） |
| 权限 | 子 Run 的能力 = B 的 AgentDef 白名单 ∩ B 导出时声明的能力上限 ∩ A 方各祖先的白名单 ∩ 用户授权；不把 A 的 MCP 与 Memory 透传给 B |
| 来源与信任 | 双向都是外部内容：B 收到的任务由 A 的模型写成，不是用户原话；A 拿到的结果来自 B。听过他人旁听的 Session 不能跨业务线委托（[M7 Agent 生态](./m7-agent-ecosystem.md) §5） |
| 审批与提问 | 子 Run 发起的审批与提问在调用方的端上显示时必须标明来源业务线，防止冒充 |
| 计量与配额 | 默认记在执行方 B，同时记录调用方业务线（只记 ID，供对账）；B 可在导出时为每个调用方设置预算或速率上限。调用方付费以后有明确需求再加 |
| 删除 | 子 Session 的删除期限不晚于父 Session；父 Session 删除时，Janitor 的 `deleteChildren`（`internal/janitor/janitor.go`）跨业务线删除子 Session 及其工件副本；EndUser 注销按业务线清理并撤销双向 Grant。纳入 `internal/sim` 的删除不变量并运行 `make verify` |
| 故障隔离 | 对 A 而言，B 不可用就是一次失败或超时的调用结果，走既有调用语义；B 的负载经专属 Worker 池与并发上限隔离 |

### 7.5 导出与 A2A 入站共用一种声明

清单中的导出同时描述"给其他业务线委托"和"给三方经 A2A 调用"两种暴露方式，共用一份 Agent 描述（Agent Card 由它生成），但按暴露方式分别做加载校验：A2A 入站的 AgentDef 必须 `memory.recall: 0`、`context.scope: run`、白名单中没有 `captures`、`memory_save` 与 `a2a:*`（[M7 Agent 生态](./m7-agent-ecosystem.md) §3.2）；同一身份域内的委托专员可以召回本业务线的 Memory。

## 8. 生命周期

```
validated ──接入──▶ active ⇄ draining ──确认──▶ offboarding ──清理完成──▶ purged
```

| 阶段 | 语义 |
|---|---|
| 接入与升级 | 校验清单、出向一致性套件及评测基线，通过 GitOps 发布；定义与公钥轮换沿用发布配置和 ADR-0014。启用前在控制库登记业务线及配置版本，存量业务线先补登记。 |
| 停用 | 操作按 §8.1 准入，仍可读取、导出、拉出站流、删除及查询用量。恢复 active 后重新开放准入。 |
| 卸载 | 先登记 draining，再明确确认该停用版本。合规紧急时两次操作可以连续执行。控制库原子登记不可逆卸载请求并撤销该线公钥。各分片安装本地屏障后阻断该线，全部安装完成后才开始清理。 |
| 清理完成 | 全部分片及关联存储完成 §8.3 后才登记 purged；之后可删除配置，权威记录和各片永久屏障继续保留。启动时对照已接入登记；未清理完成的业务线缺配置则拒绝启动，热加载遇到同样情况保留已验证配置。 |

当前按业务线运行的保留策略只枚举启动配置中的业务线，绝对删除期限另行处理。验签公钥也在启动时加载。 `cmd/yanshi/serve.go:758-762`、`cmd/yanshi/serve.go:875-897`、`internal/janitor/janitor.go:462-489`、`internal/auth/auth.go:248-274`

### 8.1 停用检查点与状态传播

业务线身份取自已验签主体或已核实的资源归属。以下在共用操作路径检查，覆盖 HTTP、Connection 和进程内调用。第 4 项的错过点处理及第 7–10 项的准入范围以 §8.4 的确认结果为准。

| # | 被拒绝的操作 | 建议检查点及允许的收尾 |
|---|---|---|
| 1 | 新建 Session | 共用创建路径识别同归属幂等重放后、首次写索引前检查。停用可返回原创建结果。 `internal/service/service.go:238-294`、`internal/httpapi/httpapi_sessions.go:66`、`internal/channel/channel.go:398-430` |
| 2 | 新 Oneshot | 单次调用识别归属后、审核、配额和并发占用之前检查。已经开始的调用沿原时限完成。 `internal/oneshot/service.go:79-135` |
| 3 | 新入站跨业务线委托 | ADR-0069 在第一次建子 Session、交接工件或提交任务之前查接收方。已接纳的同一调用可重投。当前路径沿用父业务线。 `internal/delegation/delegator.go:72-79`、`internal/delegation/delegator.go:104-164` |
| 4 | 新定时触发 | Worker 调用的到期决策在产生 Run 前检查。错过点按 §8.4 处理，继续允许查询和取消。Janitor 只提升到期队列及校准索引，触发决策在 Worker。 `internal/runtime/worker.go:367-392`、`internal/service/schedule.go:148-231`、`internal/janitor/janitor.go:431-454`、`internal/janitor/janitor.go:583-604` |
| 5 | 外部循环新步和步令牌签发 | Worker 外发前检查，覆盖有无步令牌的循环。已签发的步仍受单步时限、配额和模型白名单限制，需新步的 Run 以停用原因终止。共享 HMAC 下这些限制约束每次调用，识别平台真正签发的步留到 ADR-0063 重审。卸载时模型端点在调用前和输出前查 Session 所在片的屏障，通知到达时取消既有流。已经发送的增量由接收方保有。 `internal/runtime/worker_model.go:79-150`、`internal/extloop/extloop.go:205-234`、`internal/extloop/steptoken.go:69-95`、`internal/extloop/endpoint.go:98-159`、`internal/extloop/endpoint.go:191-213`、`docs/adr/0063-loop-model-gateway-and-step-token.md:58` |
| 6 | 创建或使用跨业务线 Grant | 在 EndUser 所在片读双方已安装的状态。创建与实际检索在本片核对两端，覆盖 Recall、`memory_search` 和历史检索。停用版本一经本片提交，新授权访问即失效，扇出期间可能有片间差异。恢复 active 后，尚有效、未撤销且仍符合身份域的授权恢复资格。 `internal/memory/service.go:439-491`、`internal/memory/service.go:494-522`、`internal/memory/service.go:585-634`、`internal/memory/capabilities.go:116-154`、`internal/runtime/recall.go:23-42` |
| 7 | 在存量 Session 开新的交互 Run | Submit 和重答在共用决策内区分新 Run 与幂等重放、插话、回答或审批。放行设备结果与已派发后台调用的收尾 Run。 `internal/service/service.go:475-565`、`internal/service/redo.go:16-55`、`internal/service/background.go:21-36`、`internal/service/background.go:85-115` |
| 8 | 新建 Call | 在 Call 管理器打开实时模型、发送历史之前检查，并在 `service.StartCall` 写入决策再次检查。已开始 Call 可收尾，派生新交互 Run 仍受第 7 项约束。 `internal/call/call.go:77-100`、`internal/service/call.go:59-96`、`internal/call/call.go:608-612` |
| 9 | 新的语音识别提交 | 在 ASR 入口调用提供商前检查，识别文字经 Submit 时仍适用第 7 项。识别只返回文字及计量，播报已有回复沿用读路径。 `internal/httpapi/httpapi_speech.go:12-43`、`internal/speech/speech.go:66-118` |
| 10 | 新建定时 | 在 `service.CreateSchedule` 的共用决策内检查，覆盖 HTTP 及工具创建。 `internal/service/schedule.go:35-116`、`internal/httpapi/schedule.go:67`、`internal/service/schedule_capability.go:155-168` |

**定时如何推进。** §8.4 的建议可复用现有 `ScheduleSkipped(reason=missed)`，用事件记录到期范围与下一到期点。一次性定时或已耗尽的规则将下一到期点置空。决策取注入时钟，恢复 active 后沿用现有 catch-up 与 missed 语义，已写入的跳过和触发继续生效。直接改派生索引会被日志重建覆盖。现有 Apply 已允许独立推进此事件，复用现有原因无需修改 Apply 或递增 `session.ProjectionVersion`。实施时在 M7 定时一节补充停用也可产生 missed。 `internal/service/schedule.go:150-231`、`internal/session/schedule.go:121-147`、`internal/session/snapshot.go:16-18`、`docs/design/m7-kernel-primitives.md:156-162`

存量审批、提问和设备调用沿原截止时间收尾。运维仍可显式中断。卸载分片屏障生效后，普通结果写入停止，剩余 Run 由 Janitor 中断。 `internal/runtime/worker_calls.go:97-104`、`internal/runtime/worker_dispatch.go:22-79`、`internal/runtime/worker_background.go:47-69`、`internal/service/service.go:597-637`、`internal/janitor/janitor.go:317-328`

| 角色 | 拟议的读取路径 | 装配依据 |
|---|---|---|
| Gateway（HTTP、Connection、外部循环模型端点） | 每次操作取经校验的软配置快照。卸载直接核对实际资源所在片的屏障，收回旧连接、Call、事件流及长轮询的后续访问资格。 | `cmd/yanshi/serve.go:770-792`、`internal/httpapi/httpapi.go:179-183`、`internal/httpapi/outbox.go:130-151`、`internal/channel/channel.go:398-430` |
| Worker | 在定时、委托与外部步边界读取快照。租约、提交和派发查目标片本地屏障。模拟从装配提供的确定性状态读取。 | `cmd/yanshi/serve.go:722-730`、`internal/app/core.go:294-312`、`internal/runtime/worker.go:338-382` |
| 沙箱控制器 | 同源快照供应急字段。执行、工作区操作和结果受所在片屏障及对象写入协议约束，保留销毁路径。 | `cmd/yanshi/serve.go:733-752`、`internal/app/core.go:314-324`、`internal/sandbox/controller.go:170-201`、`internal/sandbox/controller.go:307-328` |
| Janitor | 同源快照用于常规保留处理。到期提升与索引校准照常进行。库 0 只用于领取、安装与记录卸载进度，全部分片安装屏障后启动清理。 | `cmd/yanshi/serve.go:758-765`、`internal/janitor/janitor.go:431-489`、`internal/janitor/janitor.go:583-604` |

运维发布流程校验并发布同一版本。各角色内原子切换软字段、保留上次成功快照。新增业务线状态通知主题，复用 `pg.Notifier` 的重连与唤醒能力，收到通知才重读数据，不用通知内容推断状态。每 10 秒另行轮询校验。监控版本偏差、最后成功刷新时间和各片安装进度。通知可能丢失，读取或校验失败时快照可继续滞后，软停用的窗口没有硬上界。授权判定读分片本地状态，卸载阻断由本片持久屏障提供。配额、公钥追加、收紧 allow 共用快照。定义、MCP 和外部循环登记、令牌密钥、价格表继续滚动发布。 `internal/pg/notify.go:24-49`、`internal/pg/notify.go:267-275`、`internal/pg/notify.go:466-469`、`cmd/yanshi/serve.go:692-698`、`internal/release/release.go:158-198`

### 8.2 卸载写入入口

普通持久化写入在目标片的实际写事务中核对业务线屏障，使用 §8.3 的事务级咨询锁。涉及不同分片的操作逐步核对，全部分片安装后才清理半成品。Session 归属来自可信索引或日志，Node 和 Inbox 使用真实 Scope。控制库不参与普通写入或授权检查。日志、队列、普通出站信封共用 Session 的提交路径；独立写入的索引、队列、对象元数据及账本各自受同片屏障约束。业务线屏障不取代现有 Session 和 EndUser 复查。表中「已复查」专指现有 EndUser 屏障。

| # | 入口及拟议的业务线边界 | 当前 EndUser 复查及依据 |
|---|---|---|
| 1 | 建 Session，含幂等创建、派生子 Session 及索引 | 有。后置检查统管重放、索引与日志；Session 另复查。 `internal/service/service.go:193-232`、`internal/service/service.go:269-294`、`internal/delegation/delegator.go:117-151`。 |
| 2 | 提交 Input，含 HTTP、Connection、插话、卡片动作、重答和委托初始输入 | 无；在共用决策及提交处覆盖，去重分支不得绕过卸载。 `internal/service/service.go:449-569`、`internal/service/redo.go:16-55`。 |
| 3 | 回答、审批、中断、关闭，以及索引的 Touch 和关闭标记（包括 StartCall、FireSchedule） | 无；日志提交与索引分别核对。 `internal/service/service.go:597-637`、`internal/service/service.go:658-679`、`internal/service/service.go:770-886`、`internal/service/background.go:182-188`、`internal/service/call.go:92`、`internal/service/schedule.go:198`。 |
| 4 | 设备、沙箱及委托结果，后台投递、过期及取消 | 无；走父或目标 Session 决策，普通回写受屏障约束；清理触发的跨线终结结果只允许写可用的父 Session。 `internal/node/hub.go:240-316`、`internal/service/background.go:46-170`、`internal/delegation/delegator.go:448-470`。 |
| 5 | Call 的开始、转写、结束和任务派生 | 无；已开流同样检查，派生任务共用 Input 检查。 `internal/service/call.go:59-98`、`internal/service/call.go:120-154`、`internal/call/call.go:608-612`。 |
| 6 | 新建、取消、触发或跳过定时及重建到期索引 | 无；分别覆盖日志、到期指针、队列唤醒，调度器无业务线令牌。 `internal/service/schedule.go:35-116`、`internal/service/schedule.go:127-196`、`internal/service/schedule.go:226-232`、`internal/janitor/janitor.go:585-610`。 |
| 7 | Worker 的日志提交、工作认领、续租、停放、到期提升和重新入队，含普通出站信封 | 无；日志、唤醒及普通信封归同一提交；信封另复查 Session。卸载后禁止继续处理和补写普通任务。 `internal/session/store.go:141-200`、`internal/runtime/worker.go:307-335`、`internal/runtime/worker_lease.go:35-65`、`internal/janitor/janitor.go:431-450`。 |
| 8 | 快照，含读路径触发的快照写入 | 无；仅复查 Session，卸载后不可由读请求生成。 `internal/session/store.go:37-55`、`internal/session/store.go:85-96`。 |
| 9 | 外部循环步签发、外部回复提交与步令牌模型调用 | 签发和回复提交无；模型端点前后检查 Session 及 EndUser，无写后撤回；计量见第 20 项。 `internal/extloop/extloop.go:205-234`、`internal/runtime/worker_model.go:79-99`、`internal/runtime/worker_model.go:119-150`、`internal/extloop/endpoint.go:105-113`、`internal/extloop/endpoint.go:191-213`。 |
| 10 | Oneshot | 前后查 EndUser，无 Session 或回复持久化；计量另复查。 `internal/oneshot/service.go:105-118`、`internal/oneshot/service.go:153-158`、`internal/oneshot/service.go:191-215`。 |
| 11 | Memory 保存、向量、合并和取代；原 Session 的迟到保存 | 有；保存按业务线和 EndUser 撤回，并另复查来源 Session。 `internal/memory/service.go:235-252`、`internal/memory/service.go:305-343`。 |
| 12 | Grant 创建、基于 Grant 的检索与 Memory 访问记录 | Grant 创建复查两端；访问记录无。检索和授权记录按双方真实业务线在 EndUser 所在片检查，实际召回结果入日志另核对。`memory_search` 经检索读授权，当前没有调用 `memory.Service.RecordAccess`。 `internal/memory/service.go:585-634`、`internal/memory/service.go:683-687`、`internal/memory/capabilities.go:116-154`、`internal/runtime/recall.go:23-42`。 |
| 13 | Node 注册及已有 Connection 的在线状态、代次与唤醒 | 注册有；队列唤醒另复查 Session；已有连接每次操作重查业务线、卸载时使连接代次失效。 `internal/node/hub.go:103-151`、`internal/node/hub.go:153-198`。 |
| 14 | Node / 沙箱 Inbox 派发、取消、交付及版本更新 | 普通派发仅复查 Session；设备级清除通知没有 Session 归属，须按可信 Node 归属隔离清理路径。 `internal/node/hub.go:214-259`、`internal/sandbox/controller.go:331-356`、`internal/janitor/janitor.go:331-355`、`internal/janitor/janitor.go:387-391`。 |
| 15 | 推送设备登记、心跳和通知发送 | Node Hello 登记后有复查；通知发送前查本片状态，旧连接和 `notify.RecentDevices` 标签缓存按 §9.2 收尾。 `internal/node/hub.go:45-65`、`internal/channel/channel.go:144-158`、`internal/notify/notify.go:129-192`。 |
| 16 | 档位与同意登记；撤回仍可走清理路径 | 两个入口均有。按键撤回并在提交后失效缓存。 `internal/service/tier.go:41-63`、`internal/service/consent.go:45-71`、`internal/janitor/end_user.go:30-40`。 |
| 17 | 工件上传和复制，含 HTTP 上传、沙箱导出、MCP 媒体自动上传与父子交接 | 无；只复查目标 Session。跨线复制还须查来源，按 §8.3 登记目标对象。输入的媒体规范化只读取工件元数据。 `internal/httpapi/httpapi_artifacts.go:59-78`、`internal/sandbox/capabilities.go:220-242`、`internal/mcpcap/mcpcap.go:416-426`、`internal/service/service.go:1053-1084`、`internal/artifact/artifact.go:149-213`、`internal/delegation/delegator.go:233-265`。 |
| 18 | 在场登记、心跳和连接状态 | 无；登记只复查 Session。覆盖心跳和断线写入，含在场版本，重复清理见 §9.3。 `internal/presence/presence.go:68-85`、`internal/channel/channel.go:162-192`、`internal/channel/channel.go:563-600`、`internal/presence/pgpresence/pgpresence.go:79-92`。 |
| 19 | 沙箱执行、账本、活跃时间和工作区创建、归档、恢复 | 无；控制器部分路径有 Session 复查，Reap 的 Stop 可独立写归档。执行及归档用本片事务和对象协议，销毁保留。 `internal/sandbox/controller.go:170-201`、`internal/sandbox/controller.go:224-249`、`internal/sandbox/controller.go:307-328`、`internal/sandbox/k8s/k8s.go:390-446`。 |
| 20 | 用量明细及聚合，含 Worker 模型、外部循环步、步令牌模型、压缩、内容判断、Oneshot、沙箱、语音和 Call | 有，且复查 Session；本地屏障生效后迟到费用直接以匿名值入账。语音和 Call 现用墙钟，本次设计不改变既有计时。 `internal/usage/meter.go:95-114`、`internal/usage/pgusage/pgusage.go:31-50`、`internal/runtime/worker_model.go:151-163`、`internal/runtime/compact.go:318-329`、`internal/runtime/worker_decisions.go:56-66`、`internal/speech/speech.go:111-118`、`internal/call/call.go:519-527`。 |
| 21 | Session 删除、EndUser 注销及出站清理 | 专用清理路径：记录删除请求、标记、入清理队列、删除信封（写入并等待保留淘汰）及跨线委托失败回写；自身使用既有删除记录和归属校验。允许卸载中的 Janitor 重试，禁止借此写普通业务数据。 `internal/service/service.go:892-981`、`internal/lifecycle/pglifecycle/pglifecycle.go:211-239`、`internal/outbox/pgoutbox/stream.go:145-260`。 |

### 8.3 分片安装、事务栅栏与清理顺序

1. **登记与安装。** 库 0 保存权威生命周期和逐片进度。一次不可逆确认绑定配置版本和分片拓扑，经 `app` 有界扇出，在各片以相同版本幂等更新本地业务线状态。每条已启用业务线在接流前就有本地状态行。active、draining 和卸载按版本单调安装，旧版本不得覆写永久屏障。重复安装读取原记录并核对版本。健康片安装后立即本地阻断。安装中的片间差异由进度暴露。缺片可以重试，全部分片确认安装前不清扫本次卸载数据。 `internal/app/fanout.go:32-82`、`internal/app/fanout.go:109-126`、`internal/pg/shards.go:35-42`
2. **恢复门禁。** 失联后恢复、池重新接流、主备提升或重建的片先限制普通路由、会话入口和队列认领。核对分片身份、写主及权威版本，补齐并回读本地状态后开放该片。安装和修复经有身份核验的专用控制路径触达未放行的分片，避免被普通路由门禁拦住。恢复条件接到实际路由和认领，聚合就绪仍可由其他健康片满足。现有 `pg.CheckPool` 仅防同事务跨池，实际可用判断由 `app.ShardOptions.Available` 回调及探针提供。实现须绑定本次写主身份或连接恢复的世代，不能只依赖缓存探针发现瞬时切换。库 0 失联时暂停控制操作和尚未证实同步的恢复片，已接流健康片继续用本地状态。重入时读取权威版本并补齐至所确认的版本。确认期间发生的新变更仍由扇出安装并纳入全片完成条件。 `internal/pg/transaction.go:36-42`、`internal/app/sharded.go:105-126`、`internal/app/routed_queue.go:132-168`、`cmd/yanshi/shards.go:138-148`、`cmd/yanshi/shards.go:225-258`、`cmd/yanshi/ready.go:76-106`、`docs/design/deployment.md:137-150`
3. **本地写事务与屏障安装串行化。** 所有此类写事务显式使用 READ COMMITTED。普通写在目标分片先以 `pg_advisory_xact_lock_shared` 取得真实业务线的共享事务锁，安装方以 `pg_advisory_xact_lock` 取得同一键的排他事务锁并更新屏障。锁键由专用命名空间与业务线派生，查询状态仍用业务线全名。涉及两条线时按实际锁键排序、去重后取锁，再取存储自身的锁。热点可按数据键稳定分桶，安装按同一顺序锁全桶，各角色须使用同一映射。取得所有锁后，另用一条独立语句查本片状态，缺登记或已卸载即拒绝普通写。取锁与查询可同批发送以减少往返，确认获准后再写。两者必须是独立 SQL，因为等待咨询锁不会刷新当前语句的快照。锁持至外层事务提交或回滚。跨分片操作的每一步在实际提交片检查。队列已有把咨询锁与读分成两条语句的先例。 `internal/workqueue/pgqueue/dues.go:26-58`。 [PostgreSQL 16 咨询锁](https://www.postgresql.org/docs/16/functions-admin.html#FUNCTIONS-ADVISORY-LOCKS) · [READ COMMITTED](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED)
4. **按顺序删除。** 在各分片按业务线及稳定键查 Session 索引、日志归属、队列与未完成删除记录，包括只有索引的半成品。以已核实的归属标记 Session，区分不存在和读取故障。先复用 Session 删除与两遍清扫，覆盖已有标记和规定的级联，保留可据以定位的索引或对象元数据到清扫完成。再从 §9 的各持有处收集真实 EndUser 并集，先清 Inbox 及版本后清 Node，撤销双向 Grant、清本线其余数据、匿名化用量。对象按本片待写元数据清单逐键清理。 `internal/service/service.go:269-294`、`internal/service/service.go:901-925`、`internal/janitor/janitor.go:245-310`、`internal/lifecycle/pglifecycle/pglifecycle.go:99-141`
5. **完成与恢复。** 按阶段及分片持久保存游标，成功后才推进。现有扇出的内存游标可辅助扫描。部分结果不能做最终确认。对全片屏障版本、归属数据、对象清理结果和待清任务复核，全部确认后按版本更新为 purged。遇分片失联、迁槽或主备切换，恢复后重新核对有关分片及清理结果。再收回临时键与进度细目，只保留 §9 允许的留存项和永久屏障。 `internal/app/fanout.go:32-82`、`internal/app/fanout.go:109-126`

**安装提交即是普通 PG 写的清理边界。** 读到旧状态的写事务持共享锁，必须先提交或回滚，安装方才能获得排他锁并提交。后来拿到共享锁的事务用新语句快照看到屏障。全片安装完成后即可用新快照扫描，无需等待 `pg_snapshot_xmin`。这个额外等待还会让同库其他业务线的长事务阻塞卸载。出站流仍有自己的水位规则。 `internal/outbox/pgoutbox/stream.go:17-37`、`internal/outbox/pgoutbox/stream.go:145-189`

**迁移到共用写事务入口。** 现有普通写用 `Begin`、`pgx.BeginFunc` 或 `Exec`，沿用数据库默认隔离级别，仓库中显式的 Repeatable Read 用于只读查询。新增 `internal/pg` 封装显式固定写事务为 READ COMMITTED，并在同片实际写之前检查业务线。现有 `pg.WithTx`、`pg.Exec` 仅复用已传入的同池事务。档位、同意的写入使用它，日志、队列、Session 索引、Memory 及其他存储仍有各自的入口。分步迁移 §8.2 的存储，包括原来单条 Exec 以及队列中先搬移到期项的写入。测试在实际数据写入处拦截未持预期咨询锁的写入，覆盖绕过封装的直写，并验证清理与匿名计量的专用路径。全部迁移并验收后才开启卸载。 `internal/pg/transaction.go:19-42`、`internal/lifecycle/pglifecycle/end_user.go:117-137`、`internal/usage/pgusage/tier.go:30-37`、`internal/consent/pgconsent/pgconsent.go:32-43`、`internal/eventlog/pglog/pglog.go:47`、`internal/workqueue/pgqueue/pgqueue.go:73`、`internal/lifecycle/pglifecycle/pglifecycle.go:35`、`internal/memory/pgmemory/pgmemory.go:41`、`internal/outbox/pgoutbox/stream.go:49`、`internal/outbox/pgoutbox/stream.go:118`、`internal/node/pgnode/pgnode.go:226`、`internal/presence/pgpresence/pgpresence.go:106`

由存储封装显式取锁和判定，可在实际写路径携带可信归属，并统一错误、匿名计量和清理例外。触发器可覆盖已安装的表上的直写，但也要遵循取锁与新快照的顺序。事件及 Inbox 的行缺业务线列，触发器难以取得可信归属。新表仍需配置，清理例外和额外的逐行检查也更难看见。触发器可用于验证或给归属明确的表增加约束。咨询锁不更新业务线热行，仍需压测锁表容量和热点。 `internal/pg/migrations/0001_init.sql:2-7`、`internal/pg/shards.go:68-74`。 [PostgreSQL 16 触发器](https://www.postgresql.org/docs/16/sql-createtrigger.html)

**对象与外部资源。** 工件上传、复制、沙箱归档及 MCP 媒体在发出写请求前，先在 Session 所在片的持锁事务中登记待写元数据，记录业务线、Session、实际对象键、操作状态和到期时间。以登记起算的请求硬超时 T 作为此次尝试的最晚期限，排队和重试不能延长期限，过期记录不得发送新请求。对象发布完成后才对读者可见。S3 适配器须支持按上传 ID 中止及按已登记的物理键精确筛查分片上传。Janitor 中止未完成的分片上传，在有界窗口（例如登记后 2×T）过后复核并中止残余分片上传，再幂等删除对象。删除成功后清元数据。中止或删除失败时，Janitor 保留元数据并重试清理。既有 `artifact.BlobStore` 只提供读写、复制和删除，当前 S3 实现使用分片流式上传与服务端复制。标准 S3 的单次 PUT 和 CopyObject 没有可在断线后按请求查询最终结果的接口。等待窗口是部署契约，客户端超时本身无法证明后端停止，需在生产对象存储上验收后端请求时限及迟到提交边界。若合规要求零窗口的服务端阻断，可采用业务线前缀并按线隔离凭证或桶策略，同时核验后端如何约束已经获准的请求。K8s 等运行资源仍按 Session 定位和确认销毁。 `internal/artifact/artifact.go:72-91`、`internal/artifact/artifact.go:149-240`、`internal/artifact/s3blob/s3blob.go:51-82`、`internal/mcpcap/mcpcap.go:416-426`、`internal/sandbox/k8s/k8s.go:87-91`、`internal/sandbox/k8s/k8s.go:370-446`。 [S3 PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html) · [CopyObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html) · [ListMultipartUploads](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html) · [AbortMultipartUpload](https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html)

**内存实现。** 在同一分片的临界区内序列化业务线状态检查、普通提交和安装。安装返回后此前准入的普通写已结束。模拟用确定性的提交顺序，并在模型时钟中加入对象登记、超时、到期删除以及分片恢复。 `internal/app/stores.go:74-84`、`internal/app/fanout.go:32-88`、`internal/app/sharded.go:129-138`

**委托的接口。** ADR-0069 的父调用按原 call_id 得到一次终结的失败结果。当前子已删除的错误由父侧派发路径发现，Janitor 删除子 Session 时没有主动通知父调用。实施 ADR-0069 时新增由子删除触发的幂等通知，可复用父侧的结果入口。 `internal/delegation/delegator.go:72-79`、`internal/janitor/janitor.go:245-315`、`internal/service/background.go:53-93`

### 8.4 负责人确认的决定

2026-11-28 负责人确认以下七项按建议执行。

| 事项 | 决定 |
|---|---|
| 停用期间的交互与收尾 | 拒绝新交互 Run（含普通提交和重答）、StartCall、语音识别提交与新建定时，放行插话、审批、回答、设备结果及已派发后台调用的收尾 Run。 |
| 错过的定时 | 停用期间复用 `ScheduleSkipped(reason=missed)` 跳过已到期点并推进下一点，恢复 active 后沿用正常的 missed 处理。 |
| 撤钥后的出站流 | 在停用期间排空，撤钥后停止消费，删除信封仍按既有保留规则淘汰。 |
| EndUser 屏障的宽限期 | 全片永久屏障就位且该用户的数据清理确认后，删除对应 EndUser 屏障。 |
| 读取方为卸载线的 Memory 访问审计 | 保留其他业务线拥有的审计记录，随所有方 Memory 删除。 |
| 历史孤项与离线设备 | 历史无归属数据不做回填，启用前验证干净基线或完成隔离，离线设备不阻塞 `purged`。 |
| 用量幂等键去关联 | 推迟历史键去关联，沿 ADR-0051 保留原键至用量保留期满。 |

## 9. 同一单元内多业务线的隔离

- **节点唯一键**：`nodes` 的唯一键是 `(end_user, node_id)`，不含业务线（`internal/pg/migrations/0035_nodes_end_user_key.sql`）。ADR-0064 第 5 条把它列为残留风险（不同身份域的同名 EndUser 使用相同 `node_id` 时后注册方被拒绝，不会泄露数据）。卸载所需的连接与 Inbox 归属检查见 §9.2；主键迁移沿 ADR-0064 的重审条件处理。
- **出站流水位**：同一个库里任何一条业务线的长事务都会拖住全部业务线的出站流水位（[M7 内核原语](./m7-kernel-primitives.md) §6）；在线角色须设置语句与空闲事务超时。
- **吵闹的邻居**：数据库 IOPS 与模型速率还没有跨副本的公平隔离；高敏感或高负载的业务线应独立成单元（代价：不能跨单元共享 Memory，ADR-0003）。

### 9.1 卸载清理清单

以下逐项对应 `pg.Tables` 的 30 项。表中「索引」指有助于定位业务线的索引；没有业务线前缀的表按可信归属发现键，必要时登记离线扫描、为大表新增并发索引。候选读取可以跨键扫描；改写或删除每次只处理一个 Session 或一个 EndUser 键。EndUser 候选取所有相关持有处的并集，包括没有 Session 的用户。Session 主扫采用各分片上按业务线和不可变键分页；现有列表按可变的 `last_input_at` 翻页，已有稳定列表需要 EndUser（`internal/lifecycle/pglifecycle/pglifecycle.go:99-141`）。

| 表 | 现有主键或索引与业务线定位 | 卸载动作 |
|---|---|---|
| `shard_identity` | 库内单例主键，无业务线。 `internal/pg/migrations/0041_shard_identity.sql:2-6` | 不涉及，保留分片身份。 |
| `outbox_stream` | 库内单例主键，无业务线。 `internal/pg/migrations/0028_outbox_stream.sql:2-9` | 不涉及，保留共享水位及代次。 |
| `outbox_checkpoints` | 主键 `safe_xmin`，无业务线。 `internal/pg/migrations/0028_outbox_stream.sql:12-16` | 不涉及，继续现有保留维护。 |
| `outbox` | 主键 `id`；有业务线前缀的顺序索引。 `internal/pg/migrations/0027_outbox.sql:2-26`、`internal/pg/migrations/0029_outbox_stream_order.sql:2` | 普通信封随 Session 删除；删除信封按水位、时间及 72 小时保留规则淘汰，记录可晚于 purged 淘汰。消费边界见 §8.4。 `internal/outbox/pgoutbox/pgoutbox.go:83-85`、`internal/outbox/pgoutbox/stream.go:145-260`、`internal/outbox/stream.go:19`。 |
| `events` | 主键 `(session_id, seq)`，无线列或索引；首事件携带业务线，可核对失去索引的日志。 `internal/pg/migrations/0001_init.sql:2-7`、`internal/service/service.go:292-294` | 随 Session 删除。 |
| `session_snapshots` | 主键 `session_id`，无线列或索引。 `internal/pg/migrations/0006_snapshots.sql:2-6` | 随 Session 删除，复核读触发的迟到快照。 |
| `work_items` | 主键 `session_id`；有业务线列，无其索引。 `internal/pg/migrations/0001_init.sql:12-22`、`internal/pg/migrations/0013_work_classes.sql:3-8` | 随 Session 清工作队列；旧空业务线项按 Session 归属或删除记录核对。 |
| `work_dues` | 主键 `session_id`；有业务线列，索引按到期时间。 `internal/pg/migrations/0023_work_dues.sql:2-8`、`internal/pg/migrations/0024_work_dues_due.sql:2` | 与工作项同键事务删除。 `internal/workqueue/pgqueue/pgqueue.go:249-265` |
| `janitor_items` | 继承 Session 主键；有业务线列，无其索引。 `internal/pg/migrations/0004_lifecycle.sql:35-36`、`internal/pg/migrations/0013_work_classes.sql:3-8` | Session 清完并释放清理工作项后复核，含先记完成、尚未释放的旧项。 `internal/janitor/janitor.go:200-207`、`internal/janitor/janitor.go:304-310` |
| `sandbox_items` | 主键列为 `session_id`，值为沙箱 Node ID；有业务线列，无其索引。 `internal/pg/migrations/0002_sandbox.sql:1-2`、`internal/pg/migrations/0013_work_classes.sql:3-8`、`internal/pg/shards.go:53-54` | 随 Session 撤回沙箱队列。 `internal/sandbox/controller.go:394-405` |
| `sandbox_activity` | 主键 `sandbox_id`，无线列或索引。 `internal/pg/migrations/0002_sandbox.sql:12-15` | 随 Session 清活跃记录和工作区。 `internal/sandbox/controller.go:394-405` |
| `sandbox_ledger` | 主键 `(session_id, call_id)`，无业务线。 `internal/pg/migrations/0032_sandbox_ledger_session_call.sql:2`、`internal/pg/migrations/0033_sandbox_ledger_session_key.sql:4` | 随 Session 删除账本。 `internal/app/sessiondata.go:31-32` |
| `artifacts` | 主键 `id`，有 Session 索引，无业务线。 `internal/pg/migrations/0003_artifacts.sql:2-11` | 随 Session 按待写元数据和有界窗口逐键清理，先删对象再删元数据。 `internal/artifact/artifact.go:222-254` |
| `presence` | 主键 `(session_id, conn_id)`，无业务线。 `internal/pg/migrations/0011_presence.sql:3-16` | 随 Session 同键删除在场及其版本。 `internal/presence/pgpresence/pgpresence.go:140-150` |
| `presence_versions` | 主键 `session_id`，无业务线。 `internal/pg/migrations/0011_presence.sql:19-22` | 随 Session 清除；避免断线或撤回重新插入该版本。见 §9.3。 |
| `session_tombstones` | 主键 `session_id`；有业务线列，其他索引按请求和未完成状态。 `internal/pg/migrations/0004_lifecycle.sql:24-33` | 逐片发现该线未完成项，点查及标记按带版本的 Session ID 定位。保留无 EndUser 的完成记录。已有 retention 或 erasure 记录保留原原因及请求 ID，可能让子清理保留 Memory；由本线 EndUser 阶段清理该线 Memory。 `internal/lifecycle/pglifecycle/pglifecycle.go:211-239`、`internal/lifecycle/pglifecycle/pglifecycle.go:323-326`、`internal/app/routed_online.go:376-407`、`internal/janitor/janitor.go:375-398` |
| `sessions` | 主键 `session_id`，有业务线前缀索引。 `internal/pg/migrations/0004_lifecycle.sql:4-16`、`internal/pg/migrations/0031_sessions_stable_order.sql:2` | 用于发现 Session，清扫末尾按真实 EndUser 删除索引。 `internal/janitor/janitor.go:304-310` |
| `nodes` | 主键 `(end_user, node_id)`；业务线前缀唯一键用于 Scope 内的 label。 `internal/pg/migrations/0001_init.sql:25-36`、`internal/pg/migrations/0035_nodes_end_user_key.sql:2`、`internal/pg/migrations/0038_node_inbox_primary_keys.sql:3` | 栅栏化连接，保留归属直到 Inbox 及版本清完，按 EndUser 删除该线目录。 |
| `inbox` | 主键 `(end_user, node_id, call_id)`；无线列，依 Session 索引和可信 Node 归属定位。 `internal/pg/migrations/0004_lifecycle.sql:38-40`、`internal/pg/migrations/0036_inbox_end_user_key.sql:2`、`internal/pg/migrations/0038_node_inbox_primary_keys.sql:5` | 随 Session 逐真实 EndUser 撤回；无 Session 的通知等按已验证的 Node 归属清除，含沙箱 Inbox。 `internal/node/pgnode/pgnode.go:261-306`、`internal/janitor/janitor.go:387-391` |
| `inbox_versions` | 主键 `(end_user, node_id)`，无线列或索引。 `internal/pg/migrations/0037_inbox_versions_end_user_key.sql:2`、`internal/pg/migrations/0038_node_inbox_primary_keys.sql:7` | 按可信 Node 归属逐键删除，先撤回消息并隔离旧连接；沙箱键由 Session 推导。现无整 Node 清理接口，普通撤回消息会在确有删除时更新版本。见 §9.3。 `internal/node/pgnode/pgnode.go:155-161`、`internal/node/pgnode/pgnode.go:279-293` |
| `memories` | 主键 `id`；`(end_user, business_line, …)` 和来源 Session 索引。按线发现 EndUser 需离线扫描或补索引。 `internal/pg/migrations/0005_memory.sql:5-20` | 按 Session 及逐 EndUser 清该线 Memory 和向量，含此前因 retention 或 erasure 保留的数据。 `internal/app/sessiondata.go:35-36` |
| `memory_grants` | 主键 `id`；两端各有以 EndUser 开头的索引。 `internal/pg/migrations/0005_memory.sql:22-33` | 按两端业务线发现、按 EndUser 逐键删除，含已过期、撤销的记录。 |
| `memory_access` | 无主键，含所有方与读取方业务线；所有方索引以 EndUser 开头，读取方无相应索引。 `internal/pg/migrations/0005_memory.sql:35-46` | 所有方随 Memory 级联。读方为卸载线的记录见 §8.4。访问记录写入目前无屏障复查，实施时核对所有方、读取方和现存 Memory。 `internal/memory/pgmemory/pgmemory.go:193-207` |
| `usage_entries` | 主键 `id`、独立唯一幂等键，有业务线前缀索引。 `internal/pg/migrations/0007_usage.sql:3-17`、`internal/pg/migrations/0040_usage_idempotency_key.sql:2` | 在原库按真实 EndUser 将标识改为匿名值 `~`，保留金额并按用量保留期淘汰。 `internal/usage/pgusage/pgusage.go:106-158` |
| `usage_hourly` | 主键 `(business_line, end_user, hour, shard)`，可按业务线发现。 `internal/pg/migrations/0007_usage.sql:20-30`、`internal/pg/migrations/0009_usage_shards.sql:6` | 将实名聚合合并到 `~` 并删除旧个人键，包括零值行；保留 `end_user = ''` 的各分片业务线总计。 `internal/usage/pgusage/pgusage.go:31-50`、`internal/usage/pgusage/pgusage.go:106-151` |
| `push_devices` | 主键 `(business_line, end_user, device_id)`，可按线发现。 `internal/pg/migrations/0012_push_devices.sql:3-12` | 在通知入口核对屏障后，逐 EndUser 删除该线设备登记，失效标签缓存（§9.2）。 |
| `end_user_tiers` | 主键 `(business_line, end_user)`，可按线发现。 `internal/pg/migrations/0025_end_user_tiers.sql:1-6` | 按 EndUser 删除该线档位并失效缓存。 `internal/app/core.go:221-231` |
| `end_user_consents` | 主键 `(business_line, end_user, kind)`，可按线发现。 `internal/pg/migrations/0042_end_user_consents.sql:1-6` | 按 EndUser 删除该线同意并失效缓存。 `internal/app/core.go:232-247` |
| `end_user_tombstones` | 主键 `(end_user, business_line)`；仅待办有业务线前缀索引。 `internal/pg/migrations/0019_end_user_tombstones.sql:1-17` | 核对已完成、未完成及未 Seal 的注销；含个人标识的旧屏障逐 EndUser 处理，接管时点见 §8.4。 `internal/lifecycle/end_user.go:26-41` |
| `deletion_requests` | 主键 `request_id`；有业务线列、无其索引且无 EndUser。 `internal/pg/migrations/0004_lifecycle.sql:19-23` | 库 0 保留既有非个人删除进度；沿用现有查询方式，不计入待清数据。 `internal/app/routed_offline.go:196-214` |

新增库 0 权威生命周期表、各分片独立的本地状态表，以及含实际物理键的对象待写元数据，分别在 `pg.Tables` 登记。权威生命周期和本地状态表不含 EndUser。为清理临时发现的个人键和对象操作信息随清理回收。

| 其他存储 | 定位与清理方式 |
|---|---|
| 内存实现及缓存 | 对照 `app.Memory` 与 `app.SessionData`。Session 日志、索引、快照、队列、在场、工件元数据及沙箱账本逐 Session 清；普通出站信封随 Session 清，删除信封依保留淘汰。按真实 EndUser 清 Node、Inbox 及版本、推送、Memory、Grant、以本线为所有方的访问记录、档位、同意和含个人标识的删除屏障；用量移到匿名值。条件、重试和终验与 PostgreSQL 一致，使用现有模拟差分装配；在跨角色缓存及长连接中使旧归属失效。 `internal/app/stores.go:74-84`、`internal/app/sessiondata.go:16-38`、`internal/usage/mem.go:115-146`、`internal/outbox/memoutbox/memoutbox.go:93-107` |
| 工件内容（内存、文件或 S3） | 对象键使用工件 ID，只含 Session 槽而无业务线。BlobStore 无 List；普通和复制路径可先写 Blob 后写元数据。实施将 HTTP、沙箱及 MCP 媒体的 Put/Copy 都纳入同分片待写登记，按键清理。历史孤项见 §8.4。 `internal/artifact/artifact.go:83-89`、`internal/artifact/artifact.go:149-240`、`internal/mcpcap/mcpcap.go:416-426`、`cmd/yanshi/serve.go:559-573` |
| 沙箱工作区及归档（K8s、Docker 等 Provider） | 从 Session 正向派生沙箱 ID。K8s 归档键为 sbxws_ 加沙箱 ID 的 SHA-256 前 20 字节的十六进制，无法从对象键反查业务线。Reap 的 Stop 与其他归档路径先登记物理键，归档按有界窗口清理。Destroy 负责删除，运行资源还须确认 Pod 和工作区已销毁。移除本地队列和活动记录；活动表不能当归档目录。Docker 按沙箱 ID 清工作区卷。 `internal/sandbox/controller.go:394-405`、`internal/sandbox/k8s/k8s.go:87-91`、`internal/sandbox/controller.go:307-328`、`internal/sandbox/pgsandbox/pgsandbox.go:135-144`、`internal/sandbox/k8s/k8s.go:370-446`、`internal/sandbox/docker/docker.go:206-212` |

### 9.2 清理边界

- **同名 Node 与历史孤项。** 现有 WebSocket 在 Hello 验签，后续投递与结果主要按 EndUser 和 Node ID 寻址，新登记可重新分配旧代次。连接、Inbox 和版本写入都须绑定可信业务线归属或不可复用的登记实例。主键迁移沿 ADR-0064 的重审处理。历史无归属 Inbox 和对象的处置见 §8.4。ADR-0051 的先例针对上线前无需保留的旧格式数据。上线前须验证部署是干净基线，或在维护时按已认可的范围隔离、清理遗留数据。无法证明归属时不得猜删，也不得以无法枚举推定已清理。 `internal/node/wsgateway/wsgateway.go:147-227`、`internal/node/wsgateway/wsgateway.go:253-273`、`internal/node/pgnode/pgnode.go:41-104`、`docs/adr/0051-shard-slots-and-id-location.md:85`
- **用量标识。** 现有去重契约保留原分片及完整原键。Call 和沙箱原键可关联其调用记录，路由 ID 编入 EndUser 槽。历史键是否去关联见 §8.4。 `docs/adr/0051-shard-slots-and-id-location.md:133`、`internal/usage/meter.go:95-109`、`internal/call/call.go:396-399`、`internal/sandbox/controller.go:366-375`、`internal/ids/slot.go:58-64`
- **Memory 的所有方审计。** 读取方为卸载线的审计留存见 §8.4。记录用于所有方知道其哪些 Memory 在何时被哪条业务线使用，含业务线、EndUser、Memory、Session、Run 等 ID 及时间，无正文。卸载停止双方的新授权访问，历史记录随所有方 Memory 删除。已合法召回到另一线 Event 日志的副本及已交付的委托工件继续受接收方 Session 的生命周期约束。 `internal/pg/migrations/0005_memory.sql:35-46`、`internal/memory/mem.go:55-60`、`internal/runtime/recall.go:23-42`、`internal/delegation/delegator.go:398-454`
- **离线设备、出站流与备份。** 离线设备与撤钥后的消费边界见 §8.4。对旧轮询，网关可中止或在返回前重验资格。恢复备份时先恢复权威记录、补齐分片屏障并重清数据，再开放入口。 `internal/janitor/janitor.go:331-355`、`internal/httpapi/outbox.go:130-151`、`internal/outbox/pgoutbox/stream.go:145-189`、`docs/design/m2-session-lifecycle.md:42`、`docs/design/m2-session-lifecycle.md:82-89`
- **缓存和连接。** 按业务线主动失效能力目录的 Node Scope 缓存（10 秒）、推送 RecentDevices 标签（30 秒）、按分片汇总的配额缓存（15 秒）和外层配额缓存（5 秒），防止进行中的旧读取回填。TTL 约束复用时间，不能证明键已释放。关闭该线 MCP 的 ClientSession，5 分钟是工具列表缓存有效期。终止该线 Call。屏障拒绝转写、结束事件等迟到写入，已发生的用量通过匿名路径计费。Call 脱离请求取消收尾，5 秒等待转写和之后 10 秒写结束是阶段预算，之后仍有等待。 `internal/capability/catalog.go:105-149`、`cmd/yanshi/serve.go:629`、`internal/notify/notify.go:183-228`、`cmd/yanshi/serve.go:674`、`internal/app/spent_cache.go:9-36`、`internal/usage/cache.go:38-73`、`cmd/yanshi/serve.go:961-963`、`internal/mcpcap/mcpcap.go:221-271`、`internal/mcpcap/mcpcap.go:442-448`、`internal/call/call.go:108-113`、`internal/call/call.go:287-325`、`internal/call/call.go:477-505`
- **周期中的 EndUser 注销。** 卸载期要核对已有注销及其清理进度，宽限期是否由永久屏障接管见 §8.4。 `internal/lifecycle/end_user.go:26-41`、`internal/janitor/end_user.go:59-98`

### 9.3 现有缺陷

以下缺陷按严重程度排序，应在实施本 ADR 前单独修复并补上回归。单个 Session 的删除和 EndUser 注销仍需各自正确。

| 缺陷 | 影响及建议修复 |
|---|---|
| P0 沙箱晚归档与销毁竞态 | Reap 直接走 Stop → save，没有删除复查。Destroy 先删归档后旧 PUT 仍可落盘，留下含工作区内容的孤对象。执行后的 Activity.Touch 路径复查只清 Ledger，留下活跃记录的竞态。建议先为 Session 删除实现归档与销毁的发布顺序、归档超时后的有界清理及幂等重删，兼顾 Activity 撤回。回归覆盖销毁先于归档落盘、归档响应丢失和迟到活跃写。 `internal/sandbox/controller.go:235-249`、`internal/sandbox/controller.go:307-328`、`internal/sandbox/k8s/k8s.go:370-415`、`internal/sandbox/k8s/k8s.go:435-445` |
| P1 EndUser 清理登记分散 | Core.EndUserData 仅登记档位和同意。HTTP 另传 Node、Memory（含 Grant）、Usage、Push，Janitor 的宽限期复扫只遍历 j.EndUserData，因此漏掉这四项的迟到写入。统一到 Core 的清理登记，在 PG 沿用同一 EndUser 事务。现有删除包含 Exec、Query 及自行开事务的路径，均要复用所传事务，保留用量匿名化和提交后缓存失效。回归比较 HTTP、进程内注销和宽限期复扫。 `internal/app/core.go:221-244`、`internal/app/core.go:334-343`、`internal/httpapi/httpapi_deletion.go:46-72`、`internal/service/service.go:951-974`、`internal/janitor/end_user.go:30-52`、`internal/lifecycle/pglifecycle/end_user.go:117-137`、`internal/node/pgnode/pgnode.go:298-307`、`internal/usage/pgusage/pgusage.go:106-124` |
| P1 Inbox 与在场的版本残留 | DeleteScope 只删 nodes，已有的 inbox_versions 会在无竞态时留下真实 EndUser。两个 PG Remove 在确有删除时会 bump。在场正常落盘后的撤回已用 DeleteSession 清两表，但晚 Put 复查前失败、再断线移除可能留下只有 Session ID 的在场版本。Inbox 晚 Put 被撤回也是版本残留的入口。为已删除 Session 的在场，以及终止的整个 Node 或独占沙箱 Inbox，增加按真实归属清版本和只通知不重建版本的路径。普通 Session 从仍活跃的真实 Node 撤销调用时继续保留该 Node 的共享版本。模拟不变量检查实际分片、两类版本及相应竞态。 `internal/presence/presence.go:73-81`、`internal/presence/pgpresence/pgpresence.go:24-32`、`internal/presence/pgpresence/pgpresence.go:84-92`、`internal/presence/pgpresence/pgpresence.go:140-151`、`internal/node/hub.go:214-220`、`internal/node/pgnode/pgnode.go:204-211`、`internal/node/pgnode/pgnode.go:279-306`、`internal/sim/lifecycle.go:232-270`、`internal/sim/shards.go:62-113` |
| P1–P2 迟到用量留下实名零值聚合 | 迟到 Record 可重建实名小时行，随后 AnonymizeEntry 只减计数。实名键在聚合为零后仍是个人数据。建议在原 EndUser 的事务内直接匿名入账，或在逐笔匿名化事务安全清除已清零的实名聚合。测试计量和注销交错、金额守恒及去重。 `internal/usage/meter.go:95-114`、`internal/usage/pgusage/pgusage.go:106-153` |
| P3 内存 Inbox 与 Node 残留键 | MemInbox 保留 boxes 项，Remove、Pending、Wait 还可能为缺失 Node 建空盒。MemDirectory 删除 Scope 时保留 gens，两处键里的真实 EndUser 与 Node 仍留在内存。先隔离旧连接，再清盒及代次。用不可复用的登记实例保护重连。模拟检查正文以外的盒和代次。 `internal/node/mem.go:22-31`、`internal/node/mem.go:102-121`、`internal/node/mem.go:148-219`、`internal/sim/end_user.go:331-345` |

## 10. 与现有原则的关系

- **ADR-0043**：2026-11-14 修订明确，"第二条业务线也需要"的判据只约束业务能力进入内核，不约束内核既有职责的完善。本文的清单、命名空间、生命周期、契约与 SDK 都是内核承接业务线的职责，不引入业务实体；定时、出站流、单次调用、`attests_speakers` 在清单中是可选项，不强加给其他业务线。
- **ADR-0031**：跨业务线委托取代其中"不跨业务线"的限制，需新 ADR。
- **ADR-0060**：`allow` 列表由"目录即归属 + 引用"逐步取代，入口检查的位置不变。
- **ADR-0064**：沿用身份域边界；按其重审条件修改节点唯一键。
- **评测**：xinli 的评分代码有意留在 `internal/eval`（被测方不给自己打分）。通用的评测适配协议要把"评分进程与被测业务进程分离"写成原则，修订 [Persona 架构](./persona-architecture.md) §3.4 与 Q33 的"夹具不提供 Check"：断言可以由业务线提供，模型、时钟、评判调用与基线比较仍由内核掌控。需新 ADR（参考 `docs/review/2026-11-27-eval-xinli-decoupling-study.md`）。
- **内核不变量**：事件日志是唯一事实源、`Worker.Step` 确定性、来源由平台推导、物理删除与复查、一个事务只涉及一个分片键、请求前缀稳定、全部角色合在一个进程中仍能运行——全部不放松。

## 11. 落地顺序

1. **本设计定稿与 ADR**：业务线清单与定义命名空间；业务线的停用与卸载；跨业务线委托（取代 ADR-0031 的限制）；评测适配协议。
2. **清单、命名空间与生命周期**（第二条业务线写入生产数据之前必须完成）：清单与校验命令（兼容旧目录）；规范名与别名；停用与卸载（删除屏障、Janitor 按业务线清理，接入 `internal/sim` 的删除不变量与 `make verify`）；节点唯一键；应急字段热加载；参考业务线骨架。
3. **契约**：入向路由的 schema 与 Go、Python 服务端 SDK；MCP 扩展的 JSON Schema 与一致性套件。
4. **迁移**：参考业务线补齐全部接口；xinli 迁移到同一 SDK。
5. **按需**：上下文策略（ADR-0056）、同身份域的跨业务线委托、评测适配协议的实现。

### 11.1 ADR-0068 的独立合入步骤

| 步骤 | 改动范围 | 验收 |
|---|---|---|
| 1. 修复既有删除 | 先按 §9.3 独立修复现有 Session 和 EndUser 删除，补齐 Core 清理登记及 Node、Inbox 的归属和版本清理。 | 单独复现并验证每条缺陷。检查实际分片、内存或 PG 版本与键，以及对象晚写、用量金额与幂等。 |
| 2. 生命周期存储、扇出和重入门禁 | 新增库 0 权威记录与逐片本地状态，单库和内存也通过 `app.Stores`、`app.NewCore` 装配。接入登记、两步确认及逐片恢复门禁。生产卸载确认先关闭。 | 扩展 `internal/lifecycle/lifecycletest`，内存、PG 和分片装配覆盖重复确认、乱序版本、库 0 故障下健康片继续、安装部分失败、恢复或换主前补齐、缺配置及不可提前移除。现有装配测试入口见 `internal/lifecycle/lifecycletest/lifecycletest.go:274`、`internal/app/sharded_consistency_test.go:102`。 |
| 3. 停用操作、通知及 Grant | 接入 §8.1 的软快照通知、10 秒轮询、滞后告警，和 EndUser 所在片的 Grant 判断。ADR-0069 仅保留接口约定。 | 测通知丢失、失败沿用旧快照、冷热加载版本一致性、两端授权读取、各类收尾和恢复定时。跨角色测试 HTTP、Connection、Worker、沙箱及无令牌触发。 |
| 4. 本地事务及对象协议 | 在 `internal/pg` 新增写事务封装，分步迁移 §8.2 各存储。工件、沙箱及 MCP 媒体接入待写登记、硬超时及有界清理。配置控制、用量和清扫保留专用语义。 | PG 并发测试覆盖锁后独立查询、事务回滚、双线锁序及未持锁的直写拦截。生产对象后端验收超时窗口、分片中止、丢响应与重删。差分模拟独立的对象时间及同名连接。接入 §11.2，运行 `make verify`。 |
| 5. Janitor 清理并启用 | 接上全片安装、逐键清理和进度恢复。所有写入入口迁移、§9.3 的独立修复和对象后端验收通过后才启用卸载确认。 | `internal/sim` 删除不变量逐片覆盖归属数据和版本、待写对象、保留项与匿名金额守恒。验证同库其他线的长事务不因全库水位而延后该线卸载、缺片不提前清扫或 purged、迁槽或恢复重新核验。运行完整 `make sim`、`make verify`、`make check`。 |

### 11.2 生命周期复查的规约增量

现有 Quint 模型覆盖单个 Session 的普通数据及 Memory 写、复查与清除交错。完成后无残留的断言以写入者已收敛为前提。扩展时保留 Session 的 retention / erasure 与 EndUser 复查语义，引入两条业务线、共享 EndUser 和至少两个分片。现有模型见 `docs/formal-verification/poc1-lifecycle-recheck/lifecycle_recheck.qnt:15-45`、`docs/formal-verification/poc1-lifecycle-recheck/lifecycle_recheck.qnt:316-367`。

| 增加的动作 | 必须检查的不变量与理由 |
|---|---|
| 停用、恢复、按版本确认、分片安装与重入、通知丢失 | 屏障不可逆，版本不回退，恢复未同步的片不接流。库 0 失联不影响已接流健康片的独立写入。快照仅影响软停用，Grant 使用本地两端状态。 |
| 本片共享咨询锁、锁后独立语句取快照、写提交或回滚、安装排他咨询锁 | 看到旧状态的普通写必先于安装提交。安装提交后普通实名写受阻。两线按同一锁顺序，实际写必须持锁。缺少互斥或用同一语句取锁并读旧快照均生成反例。 |
| 持久登记对象键、发送、崩溃或请求超时、分片中止、超窗删除和重试 | 物理键先于发送持久可见，过期不再发起上传。超窗前保留待写证据，按部署的有界请求契约等待，中止未完成的分片上传，确认幂等删除成功才清元数据。模拟窗口内到达的迟到提交及单次 PUT 或复制丢响应。 |
| Session 两遍清扫、EndUser 删除与匿名化、进度落盘、分片失败与恢复、登记 purged | 全片安装后才扫描。缺片、过时版本及未完成的对象清理不能推进终局。按真实键隔离其他线并核对金额守恒。允许出站删除信封、正常删除元数据及 §8.4 确认的留存项。 |

反例至少覆盖漏取锁、在锁语句中读到旧快照、恢复片未同步即接流、在等待窗口结束前删除对象及缺片却宣布完成。公平重试、分片恢复且对象存储满足有界契约后应收敛。沿用类型检查、测试、随机模拟、Apalache、反例验证和真实 Go 轨迹对照。依据 `docs/formal-verification/poc1-lifecycle-recheck/run.sh:46-68`、`internal/sim/lifecycle_trace_test.go:324-347`、`internal/sim/lifecycle.go:232-270`。

## 12. 已决定的问题

2026-11-28 由负责人决定：

| # | 问题 | 决定 | 备注 |
|---|---|---|---|
| 1 | 入向路由 schema 的载体 | `proto/` | Gemini 曾建议 HTTP 用 OpenAPI 3.1（理由是现有 HTTP 是 snake_case JSON，还有二进制体与 SSE）。采用 `proto/` 的理由：与现有契约同一套工具和 `buf breaking`，网页 SDK 已从 proto 生成；事件接口已用 `protojson` 的 `UseProtoNames` 输出 snake_case（`internal/httpapi/httpapi_events.go`），兼容现有线上格式；二进制体与 SSE 只是少数路由，单独说明 |
| 2 | 跨业务线调用的配额记在谁名下 | 执行方 B，附调用方 ID | ADR-0069 |
| 3 | 平台内跨业务线调用是否只限同一身份域 | 是，不同身份域走 A2A | ADR-0069 |
| 4 | 定义名隔离方式 | 目录即归属 + 规范名 `<业务线>/<名>` + 显式共享 + 旧名别名 | ADR-0067 |
| 5 | 下线时数据的处置 | 强制两阶段：先可逆的停用（排空、对账、导出），确认后再不可逆的卸载；合规紧急时停用期可为 0，仍须两步确认 | ADR-0068 |
| 6 | 业务线删除屏障存放在哪里 | 库 0 保存权威生命周期记录，各分片独立保存本地屏障。业务线屏障与 EndUser 屏障分表。 | ADR-0068 与 §8.3 |
| 7 | 跨业务线审批与提问在调用方端上的呈现 | 标明来源业务线，具体样式归端侧 SDK 设计 | ADR-0069 |
| 8 | 停用与卸载的七项细节 | 按 §8.4 的建议执行 | ADR-0068 定稿 |

各 ADR 中"待回答的问题"在定稿前回答。

## 13. 评审记录

- 第一轮：只给 Gemini 目标、要求与现状，独立提出方案。它以"微内核 + 能力安全"为主干，提出分级推理、停用与卸载状态机、删除屏障、分级热加载，以及节点唯一键与出站流水位两个隔离风险。
- 第二轮：对照 Claude 的方案（以 SaaS 应用平台为主干）评审。采纳 Gemini 的：主干改为微内核 + 能力安全，只借应用清单的打包与导出语义；停用按操作检查而不是拒绝令牌；用量匿名化保留、不物理删除；导出与 A2A 入站共用描述、分层校验；入向不另建一致性套件；`_meta` 先用 JSON Schema 冻结；补上上下文策略扩展点与否决入核形式的论证。保留 Claude 的：最小参考业务线；跨业务线不直接调用对方工具；落地顺序先生命周期后契约（双方最终一致）。唯一的分歧（§12 第 1 项）由负责人决定采用 `proto/`。
- 事实核对：Gemini 引用的 `-worker-business-lines`、`deleteChildren`、ADR-0043 修订、ADR-0064 第 5 条、出站流水位、用量匿名化均已核对原文；它关于"protojson 默认 lowerCamelCase 所以不宜用 proto"的论据不成立，现有事件接口已使用 `UseProtoNames`。
