# yanshi

分布式 Agent 运行时基础设施，Go 实现。改动代码时提交前须完整通过 `make check`；仅改文档的提交只需跑 `go run ./scripts/docrefs`。依赖见 [开发说明](README.md#开发)，集成测试的默认开关见 [Makefile](Makefile)。

## 先读

- **内核与业务架构总纲**：改动分层边界、扩展接口、内核与业务交互契约、或评估能力归属（L0 / L1 / L2 / 能力适配器）→ **先读** `docs/design/kernel-business-architecture.md` 与 ADR-0073（取代 ADR-0071；新设计与后续改动一律以新架构方向为准，不把业务领域逻辑、固定 UI/记忆 Schema 或编排拓扑继续塞入 L0 内核）。
- **本机环境**：若本工作树或主工作树存在 `.local/macmini/README.md`，开发、构建或测试前必须先读并遵循；优先用 `dev` 同步并在 Mac mini（OrbStack）执行，该目录不提交 Git，缺失时不假定远程就绪。
- **术语**：新增或变更内核概念先更新 `CONTEXT.md`。
- **目标与 ADR**：目标原则见 `docs/charter.md`；ADR 状态、实施情况与重审条件先看索引 `docs/adr/README.md`（被取代/迁出的 ADR 仅作历史记录，以索引指向的现行 ADR 为准）。
- **执行与上下文**：改动执行语义（Session / Run / Event / Attempt / Worker）→ `docs/design/m0-core-primitives.md`；改动上下文组装、压缩或 `context`（含 `scope: run`）→ `docs/design/m2-long-runs.md`。
- **Node、沙箱与工件**：改动 Node、路由、审批或挂起 → `docs/design/m1-device-nodes.md`；改动云端沙箱 → `docs/design/m2-sandbox.md`（ADR-0008、ADR-0053：沙箱内无受信组件，生产为 K8s + RuntimeClass，新 Provider 须过 `sandboxtest.RunProvider`，集成测试由 `YANSHI_TEST_K8S` 启用）；改动工件 → `docs/design/m2-artifacts.md`（日志只放 `artifact://` 引用，工件按 Session 隔离）。
- **连接、SDK、控制台与卡片**：改动 `node.proto`、会话客户端或 `feed` → `docs/design/m3-duplex-channel.md`（ADR-0024、ADR-0025、ADR-0059：请求走 `service`、建会话按幂等键派生 ID、`ask_user` 直达用户）；改动端侧 SDK → `docs/design/m3-client-sdks.md`（改 `sdk/nodesdk`/`sdk/mobile`/`node.proto` 后跑 `make mobile`）；改动 Python 外部循环适配 → `sdk/python/README.md`；改动控制台（`internal/webui/static/console`）或脚本模型（`internal/model/script`）→ `docs/design/console.md`（新增多端语义补 `scenarios.js`）；改动故障注入（`internal/faults`、`/v1/debug/*`）→ `docs/design/console.md` §7（只在 `serve -faults` 装配，ADR-0033）；改动卡片（`internal/card`、`show_card`）→ `docs/design/cards.md`（ADR-0032，目标架构下卡片 Schema 迁往 L2，见 ADR-0073）。
- **语音与通话**：改动识别或播报（`internal/speech`）→ `docs/design/speech.md`；改动 Call（`internal/call`、`internal/realtime`）→ `docs/design/m3-call.md`。真实语音用例需 `VOLC_SPEECH_API_KEY`，Volc Go 集成测试另设 `YANSHI_TEST_VOLC=1`。
- **可信片段与扩展接口**：改动可信页、旁听来源或 Retention 覆盖 → `docs/design/captures.md` 与 ADR-0052；设计内核与业务边界及扩展接口 → `docs/design/kernel-business-architecture.md` 与 ADR-0073（取代 ADR-0071）。
- **定时、出站、单次调用、外部循环与三方**：改动定时/出站/单次调用/档位/重答/EndUser 屏障/`speaker_ref` → `docs/design/m7-kernel-primitives.md`（ADR-0045）；改动三方 Agent / A2A → `docs/design/m7-agent-ecosystem.md`（ADR-0048）；改动来源推导（`session.Provenance`）、统一检查点（`internal/service/checkpoint.go`）或外部循环（`internal/extloop`、`extloop.Endpoint`）→ `docs/design/m5-inputs-triggers-loops.md`（ADR-0041、ADR-0052、ADR-0062、ADR-0063；契约改后同步 `internal/extloop/looptest` 并跑 `make looptest-adapters`）。
- **模型流网关**：改动 `internal/modelgw`、`/v1/model/*` 或模型准入句柄 → `docs/design/model-gateway.md`。改动具名操作句柄或 `internal/l1/oneshot` → ADR-0078。
- **模型、部署、委托、判断与 MCP**：改动模型接入/超时/重试/准入 → `docs/design/model-calls.md`（已输出增量不在提供商层重试）；改动进程角色与部署 → `docs/design/deployment.md`（全角色合跑单进程须可行）；改动委托（`internal/delegation`、`SessionCreated.parent`、`service.DelegationResult`）→ `docs/design/m5-multi-agent.md`（ADR-0031、ADR-0055、ADR-0058、ADR-0060：权限取祖先交集）；改动判断（`internal/decision`、`DecisionMade`、`-injection-check`）→ `docs/design/m6-decisions.md`（ADR-0030：只收紧不放宽，失败走默认）；改动 MCP → `docs/design/m5-mcp.md`（云端禁 stdio，未标只读默认需审批，ADR-0017）。
- **生命周期、Memory、灰度、审核与计量**：新增 Session 数据存放点 → `docs/design/m2-session-lifecycle.md`（登记 `app.SessionData`、写入口用 `lifecycle.Recheck`、进 `internal/sim` 删除不变量，ADR-0015）；改动 Memory/Grant/Consent（`internal/consent`）→ `docs/design/m4-memory-grant.md`（ADR-0022、ADR-0023、ADR-0038、ADR-0064）；改动 AgentDef 加载、固定版本或灰度（`internal/l1/agentdef`、`internal/l1/release`、`internal/agentview`）→ `docs/design/m4-agent-rollout.md`（读投影 `State.Agent`，发布前跑 `make eval EVAL_FLAGS="-sandbox docker -agent-version <版本>"`，ADR-0020）；改动内容安全 → `docs/design/m4-moderation.md`（ADR-0021）；改动计量/配额/价格表 → `docs/design/m4-quota-usage.md`（ADR-0019）。
- **架构决策**：不可逆架构变更新增 `docs/adr/` 下的 ADR，并更新 `docs/adr/README.md`。

## 不变量

- **分层边界与载荷不透明（ADR-0073）。** L0 内核只守不可绕过的安全、持久化、并发提交、副作用对账与四项一等标准设施；新增业务规则、上下文策略、卡片/记忆 Schema 与协作拓扑一律留在 L1/L2，不进入 L0。L1 决策运行时不得持有绕过 L0 审批的高危凭据；未知强制约束/效果/授权语义须 Fail-closed。包分层单向依赖由 `make lint` 中的 `scripts/archlint` 静态门禁强制检查。
- **Event 日志是唯一事实源与三态解耦。** 状态只由 `session.Reduce` 投影；写入经 `session.Store.Update`（乐观并发冲突后重算）；改动 `Apply` 或 `State` 字段时递增 `session.ProjectionVersion`。`SessionClosed` 后仅允许追加 `ScheduleSkipped` 与符合条件的迟到效果证据 `EffectEvidenceRecorded`（ADR-0074），物理删除墓碑仍绝对优先（ADR-0015）。按 ADR-0073 演进时，须区分不可变事件历史、小体量精确恢复快照与有损摘要检查点（摘要不得污染精确恢复态，且须随原文删除/更正失效），跨任务业务主数据严禁在 L0 双写。
- **契约在 `proto/`。** 改 `.proto` 后运行 `make gen`，`gen/` 与 `sdk/web/src/gen/` 一并提交；只做向后兼容修改（`buf breaking`），协议/业务状态/能力语义分别版本化。
- **Worker.Step 是确定性单步。** 时间取 `clock.Clock`，ID 取 `ids.Generator`，影响结果的逻辑留在同步路径内，供 `internal/sim` 步间注错。
- **请求前缀保持稳定（当前内置循环基线，目标归 L1/L2）。** 现行内置循环中，系统指令只放 AgentDef 指令，召回放 Run 位置（`runtime.Transcript`），工具按名称排序，Run 内只在尾部追加；改动后用评测"缓存命中"列确认无退化。按 ADR-0073，上下文组装与前缀策略随演进迁至 L1/L2，L0 模型流网关负责前缀缓存治理与预算控制。
- **评测是效果的裁判（当前基线；业务评测目标归 L2）。** 改动现行模型、提示词、AgentDef 或给模型看的文本后运行 `make eval`（需 `ARK_API_KEY`，与 `evals/baselines/` 比较）。有意变化用 `-update-baseline` 提交；疑为模型漂移用 `make eval-ab` 鉴别；新增能力补用例（`docs/design/m4-eval.md`）。按 ADR-0073，L0 收敛为因果追踪、版本染色与确定性重放底座，业务评测集与打分器归 L2。
- **模拟测试是执行语义的裁判。** 改动 runtime / session / service / workqueue 后跑 `make sim`（中途可用 `make sim-quick`，合入前须跑完整 `make sim`）；按种子复现 `go test ./internal/sim -run <Test> -sim.seed=<N>`；新增故障或路径须注入并加入覆盖统计。
- **形式化验证。** 改动 `lifecycle.Recheck`、Janitor 清理顺序、迁槽顺序（ADR-0046）或外部循环/统一提交协议的提交、重试、接管与副作用对账（ADR-0062 第 2–5 条、ADR-0073）后运行 `make verify`（需 Node.js、pnpm 与 JDK）。
- **存储一致性与统一装配。** 新存储实现须通过对应一致性套件（`eventlogtest`、`workqueuetest`、`nodetest`、`ledgertest`、`sandboxtest`、`artifacttest`、`lifecycletest`、`memorytest`、`snapshottest`、`usagetest`、`tiertest`、`consenttest`、`presencetest`、`notifytest`、`outboxtest`），在 `internal/app`（`app.Stores`）构造并接入 `internal/sim` 差分；跨切面策略统一经 `app.Options` 与 `app.NewCore` 装配（测试替身包装 seam 或替换 `Core` 字段）。写后须唤醒 Session 的操作置 `session.Decision.Wake`（`eventlogtest.RunWaking`）。
- **数据库迁移、分片与 ID。** 只新增 `internal/pg/migrations/NNNN_*.sql`，不改已有迁移；大表建索引用 `CREATE INDEX CONCURRENTLY` 且首行 `-- yanshi:no-transaction`（单语句可重复执行）。新表须在 `pg.Tables` 登记分片键（Session 或 EndUser），在线路径单键访问（ADR-0028）。持久 ID 由 `ids.Generator` 的 `Session`、`ForSession` 或 `ForEndUser` 生成以携带槽位；裸 ID 先查目标库真实键再访问并校验归属（ADR-0051）。
- **路由调用与副作用三态对账。** 现行端侧 SDK 以 `call_id` 去重（`sdk/nodesdk.Executor`），修改 Executor 或 Ledger 保持"started 先落盘、再执行"。按 ADR-0073，新能力适配器须显式声明幂等/可查询对账/取消能力，不可逆动作在回执丢失且无法对账时须显式暴露 `Outcome Unknown` 交由业务决断，禁止伪幂等盲目重投。

## 风格

注释与文档使用中文，标识符使用英文。日志、指标与追踪的字段边界及其他规范见 `CODING_STANDARDS.md`（评审逐条核对）。
