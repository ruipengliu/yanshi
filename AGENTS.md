# yanshi

分布式 Agent 运行时基础设施，Go 实现。提交和合入前按[分级验证](#分级验证)选择检查。依赖见 [开发说明](README.md#开发)，集成测试的默认开关见 [Makefile](Makefile)。

## 先读

- **本机环境**：若本工作树或主工作树存在 `.local/macmini/README.md`，开发、构建或测试前必须先读并遵循；优先用 `dev` 同步并在 Mac mini（OrbStack）执行，该目录不提交 Git，缺失时不假定远程就绪。
- 项目目标见[章程](docs/charter.md)。改动分层、扩展接口、内核与业务交互或评估能力归属前，先读[架构总纲](docs/architecture.md)和 [ADR-0073](docs/adr/0073-kernel-business-layering-and-interaction.md)。用 [ADR 索引](docs/adr/README.md) 核对决策状态、取代关系与重审条件。新增或变更内核概念先更新[术语](GLOSSARY.md)。
- 当前实现以代码为准。改动前读相关实现、调用方、相邻测试与适用的 ADR。对外及持久化协议查 `proto/`，HTTP 入口查 `internal/httpapi`，表结构按顺序查 `internal/pg/migrations`。行为保证用测试、一致性套件及形式化模型验证。发现实现违反有效决策或不变量时，先核实偏差，勿据此放宽约束。

## 分级验证

按本次提交的实际影响选择检查。合入 `main` 前看整个分支相对主线的改动，直接提交到 `main` 按合入处理。纯文档或普通注释在任何分支都只需跑 `make check-docs`。构建指令、生成输入、可执行示例、配置和提示词等有行为影响的内容按代码处理。

| 代码改动 | 开发分支提交前 | 合入或直接提交到 `main` 前 |
|---|---|---|
| 常规 Go 改动 | `make check-local`，用 `PKGS` 指定受影响的包及调用方 | `make check-affected` |
| 执行语义改动 | 同常规 Go 改动，另跑 `make sim-quick` | `make check-no-sim` 和 `make sim` |
| 网页 SDK | `make lint web` | `make check-affected` |
| 其他代码、配置或构建脚本 | 对应静态检查和受影响的测试 | `make check-affected` |

- 混合改动合并适用项。同一版本上完整检查已覆盖的快速检查无需重复。`make check-affected` 基于 `git diff` 与 `go list` 反向依赖自动选择受影响包、网页检查、容器启停及 `test-sim`（自动启动的容器结束后自动 `deps-down`，设 `KEEP_DEPS=1` 可保留）；改动 `go.mod`、`docker-compose.yml` 或影响范围难以界定时跑完整 `make check`。协议、移动端、外部循环、形式化验证及评测等专项要求仍按下表和不变量触发。
- 单条命令受时限约束的环境（如远端开发机）可分步运行 `make check-no-sim` 与 `make test-sim`。
- `check-local` 包含文档引用、Go 格式、全仓 `go vet`、分层检查和指定包的竞争检测。显式列出受影响的包及调用方，例如 `make check-local PKGS="./scripts/docrefs ./scripts/archlint"`。需要 PostgreSQL、对象存储或 Docker 沙箱时先跑 `make deps-up`，涉及网页互通时先跑 `make web`。

## 文档生命周期

- [GitHub Issues](docs/agents/issue-tracker.md) 跟踪待办和验收。需要讨论的未决设计可在 `docs/proposals/` 写临时提案，标明范围、未决事项与验收条件。落地时删除对应内容，全部落地后删文件并清理引用。
- 不可逆架构决定和理由写入 `docs/adr/`，同步索引及受影响的开发约束。把不易从代码推断的原因写在约束附近，把可执行的保证固化在测试或规约中。
- 接入与使用说明放在 `docs/guides/`，部署、演练与实测结论放在 `docs/operations/`。不另写复述代码的长期设计文档，不重复维护实现进度表。历史方案、评审与讨论通过 Git 查阅。

## 按改动定位实现与测试

下表列起点，测试优先看同包的 `*_test.go`，跨模块用例见 `internal/e2e` 与 `internal/sim`。

| 改动 | 代码入口 | 约束与额外验证 |
|---|---|---|
| Session、Run、Event、Attempt、Worker | `internal/session`、`internal/runtime`、`internal/service`、`internal/workqueue` | ADR-0004、0073、0074、0077。效果与交互查 `internal/effect`、`internal/interaction`、`internal/inputindex` |
| 上下文、压缩、重答 | `internal/runtime/transcript.go`、`internal/runtime/compact.go`、`internal/summary`、`internal/agent/stdloop` | ADR-0012、0073、0075。覆盖 `scope: run` 与前缀回归 |
| 设备、路由、审批、挂起 | `internal/node`、`sdk/nodesdk` | ADR-0002、0035、0073。副作用须可对账 |
| 沙箱、工件 | `internal/sandbox`、`internal/artifact` | ADR-0008、0053、0011。沙箱内无受信组件，生产用 K8s + RuntimeClass。新 Provider 须过 `sandboxtest.RunProvider`，集成测试开关 `YANSHI_TEST_K8S`。工件按 Session 隔离，日志只放 `artifact://` 引用 |
| 连接、端侧 SDK | `proto/yanshi/v1/node.proto`、`internal/channel`、`internal/feed`、[接入指南](docs/guides/sdk.md) | ADR-0024、0025、0059。请求走 `service`，建会话按幂等键派生 ID，`ask_user` 直达用户。改 `sdk/nodesdk`、`sdk/mobile` 或 `node.proto` 后跑 `make mobile` |
| 控制台、故障注入 | `internal/webui/static/console`、`internal/model/script`、`internal/faults`、[操作指南](docs/guides/console.md) | 新增多端语义补 `scenarios.js`。故障注入与 `/v1/debug/*` 只在 `serve -faults` 装配（ADR-0033） |
| 卡片、问答、语音、通话 | `internal/agent/card`、`internal/agent/askuser`、`internal/speech`、`internal/call`、`internal/realtime` | ADR-0032、0073、0076、0077。真实语音需 `VOLC_SPEECH_API_KEY`，Volc Go 集成测试另设 `YANSHI_TEST_VOLC=1` |
| 可信片段、来源、检查点 | `internal/capture`、`internal/agent/capture`、`session.Provenance`、`internal/service/checkpoint.go` | ADR-0052、0075。覆盖 Retention、`speaker_ref` 和撤回 |
| 定时、出站、单次调用、档位、三方 | `internal/schedule`、`internal/outbox`、`internal/agent/oneshot`、`internal/usage`、`internal/adapter/a2a` | ADR-0045、0046、0047、0048、0078。核对 EndUser 注销屏障 |
| 外部循环、模型 | `internal/extloop`、`internal/model`、`internal/modelgw`、[Python 适配](sdk/python/README.md) | ADR-0041、0062、0063、0078。已输出增量不在提供商层重试。外部循环契约改后同步 `internal/extloop/looptest` 并跑 `make looptest-adapters` |
| 委托、判断、MCP | `internal/delegation`、`internal/decision`、`internal/mcpcap` | 委托权限取祖先交集（ADR-0031、0055、0058、0060）。判断只收紧，失败走默认（ADR-0030）。云端禁 stdio，未标只读默认需审批（ADR-0017、0061） |
| 生命周期、Memory、授权 | `internal/lifecycle`、`internal/janitor`、`internal/agent/memory`、`internal/memory`、`internal/consent` | 新增 Session 数据存放点登记 `app.SessionData`，写入口用 `lifecycle.Recheck`，进模拟删除不变量（ADR-0015）。Memory 见 ADR-0022、0023、0038、0064 |
| 灰度、审核、计量 | `internal/agent/agentdef`、`internal/agent/release`、`internal/agentview`、`internal/moderation`、`internal/usage` | ADR-0020、0021、0054、0019。读投影 `State.Agent`，发布前跑 `make eval EVAL_FLAGS="-sandbox docker -agent-version <版本>"` |
| 进程、部署、独立内核 | `cmd/yanshi-kernel`、`internal/kernel`、`internal/target`、`internal/grant`、`cmd/yanshi`、`internal/app`、[部署手册](docs/operations/deployment.md) | ADR-0079。`cmd/yanshi-kernel` 保持纯 L0 零业务/L1/适配器/控制台/向量记忆依赖；`cmd/yanshi` 保持全角色单进程可运行；公开子模块与依赖边界跑 `make check-modules` |

## 不变量

- **分层边界与载荷不透明（ADR-0073）。** L0 内核只守不可绕过的安全、持久化、并发提交、副作用对账与四项一等标准设施；新增业务规则、上下文策略、卡片/记忆 Schema 与协作拓扑一律留在 L1/L2，不进入 L0。L1 决策运行时不得持有绕过 L0 审批的高危凭据；未知强制约束/效果/授权语义须 Fail-closed。包分层单向依赖由 `make lint` 中的 `scripts/archlint` 静态门禁强制检查。
- **Event 日志是唯一事实源与三态解耦。** 状态只由 `session.Reduce` 投影；写入经 `session.Store.Update`（乐观并发冲突后重算）；改动 `Apply` 或 `State` 字段时递增 `session.ProjectionVersion`。`SessionClosed` 后仅允许追加 `ScheduleSkipped` 与符合条件的迟到效果证据 `EffectEvidenceRecorded`（ADR-0074），物理删除墓碑仍绝对优先（ADR-0015）。区分不可变事件历史、小体量精确恢复快照与有损摘要检查点（摘要不得污染精确恢复态，且须随原文删除/更正失效），跨任务业务主数据严禁在 L0 双写。
- **契约在 `proto/`。** 改 `.proto` 后运行 `make gen`，`api/` 与 `sdk/web/src/gen/` 一并提交；只做向后兼容修改（`buf breaking`），协议/业务状态/能力语义分别版本化。
- **Worker.Step 是确定性单步。** 时间取 `clock.Clock`，ID 取 `ids.Generator`，影响结果的逻辑留在同步路径内，供 `internal/sim` 步间注错。
- **请求前缀保持稳定（内置循环）。** 现行内置循环中，系统指令只放 AgentDef 指令，召回放 Run 位置（`runtime.Transcript`），工具按名称排序，Run 内只在尾部追加；改动后用评测"缓存命中"列确认无退化。上下文组装与前缀策略归 L1/L2，L0 模型流网关负责前缀缓存治理与预算控制。
- **评测是效果的裁判。** 改动现行模型、提示词、AgentDef 或给模型看的文本后运行 `make eval`（需 `ARK_API_KEY`，与 `evals/baselines/` 比较）。有意变化用 `-update-baseline` 提交；疑为模型漂移用 `make eval-ab` 鉴别；新增能力补用例（`docs/guides/evaluation.md`）。L0 提供因果追踪、版本标识与确定性重放，业务评测集与打分器归 L2。
- **模拟测试是执行语义的裁判。** 涉及状态投影、提交、重试、接管、队列调度或副作用对账等行为时，按[分级验证](#分级验证)执行模拟，覆盖 runtime、session、service、workqueue 及影响这些语义的其他模块。按种子复现 `go test ./internal/sim -run <Test> -sim.seed=<N>`。新增故障或路径须注入并加入覆盖统计。
- **形式化验证。** 改动 `lifecycle.Recheck`、Janitor 清理顺序、迁槽顺序（ADR-0046）或外部循环/统一提交协议的提交、重试、接管与副作用对账（ADR-0062 第 2–5 条、ADR-0073）后运行 `make verify`（需 Node.js、pnpm 与 JDK）。
- **存储一致性与统一装配。** 新存储实现须通过对应一致性套件（`eventlogtest`、`workqueuetest`、`nodetest`、`ledgertest`、`sandboxtest`、`artifacttest`、`lifecycletest`、`memorytest`、`snapshottest`、`usagetest`、`tiertest`、`consenttest`、`presencetest`、`notifytest`、`outboxtest`），在 `internal/app`（`app.Stores`）构造并接入 `internal/sim` 差分；跨切面策略统一经 `app.Options` 与 `app.NewCore` 装配（测试替身包装 seam 或替换 `Core` 字段）。写后须唤醒 Session 的操作置 `session.Decision.Wake`（`eventlogtest.RunWaking`）。
- **数据库迁移、分片与 ID。** 只新增 `internal/pg/migrations/NNNN_*.sql`，不改已有迁移；大表建索引用 `CREATE INDEX CONCURRENTLY` 且首行 `-- yanshi:no-transaction`（单语句可重复执行）。新表须在 `pg.Tables` 登记分片键（Session 或 EndUser），在线路径单键访问（ADR-0028）。持久 ID 由 `ids.Generator` 的 `Session`、`ForSession` 或 `ForEndUser` 生成以携带槽位；裸 ID 先查目标库真实键再访问并校验归属（ADR-0051）。
- **路由调用与副作用三态对账。** 现行端侧 SDK 以 `call_id` 去重（`sdk/nodesdk.Executor`），修改 Executor 或 Ledger 保持"started 先落盘、再执行"。新能力适配器须显式声明幂等/可查询对账/取消能力，不可逆动作在回执丢失且无法对账时须显式暴露 `Outcome Unknown` 交由业务决断，禁止伪幂等盲目重投。

## 风格

注释与文档使用中文，标识符使用英文。日志、指标与追踪的字段边界及其他规范见 `CODING_STANDARDS.md`（评审逐条核对）。
