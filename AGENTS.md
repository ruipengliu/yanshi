# yanshi

纯 L0 开源分布式 Agent Harness，Go 实现，采用单轨 `yanshi.v2` 契约与五层单向目录架构（[ADR-0080](docs/adr/0080-pure-l0-v2-single-track-and-five-layer-architecture.md)）。提交和合入前按[分级验证](#分级验证)选择检查。依赖见 [README.zh-CN.md](README.zh-CN.md)，集成测试默认开关见 [Makefile](Makefile)。

## 先读

- **目标与分层**：项目目标见[章程](docs/charter.md)。改动分层、扩展接口或安全边界前，先读[架构总纲](docs/architecture.md)、[ADR-0073](docs/adr/0073-kernel-business-layering-and-interaction.md) 与 [ADR-0080](docs/adr/0080-pure-l0-v2-single-track-and-five-layer-architecture.md)。用 [ADR 索引](docs/adr/README.md) 核对决策状态、取代关系与重审条件。新增或变更内核概念先更新[术语](GLOSSARY.md)。
- **事实源**：当前实现以代码为准。对外及持久化协议查 `proto/yanshi/v2/`，HTTP/SSE/WS 入口查 `internal/gateway/httpapi` 与 `internal/gateway/wsgateway`，表结构按顺序查 `internal/platform/pg/migrations`。发现实现违反有效决策或不变量时，先核实偏差，勿据此放宽约束。
- **单向五层**：`internal/platform` ← `internal/kernel` ← `internal/gateway` ← `internal/extensions` ← `internal/testkit`（仅 `cmd/yanshi` 例外引用 `internal/testkit/conformance`），由 `scripts/archlint` 强制检查。

## 分级验证

按本次提交的实际影响选择检查。纯文档或普通注释只需跑 `make check-docs`。构建指令、生成输入、配置和可执行示例按代码处理。

| 代码改动 | 开发分支提交前 | 合入或直接提交到 `main` 前 |
|---|---|---|
| 常规 Go 改动 | `make check-local`，用 `PKGS` 指定受影响的包及调用方 | `make check-affected` |
| 执行语义改动 | 同常规 Go 改动，另跑 `make sim-quick` | `make check-no-sim` 与 `make sim` |
| 公开子模块或示例 | `make check-modules` | `make check-modules` |
| 网页 SDK | `cd sdk/web && pnpm lint && pnpm test` | `make web` |
| Python SDK | `sdk/python` 下运行 pytest（含在线 `yanshi conformance`） | 同左 |
| 其他代码、配置或构建脚本 | 对应静态检查和受影响测试 | `make check-affected` |

- `check-local` 包含文档引用、Go 格式、全仓与子模块 `go vet`、五层 `scripts/archlint` 和指定包的 `-race` 测试。需要 PostgreSQL、对象存储或 Docker 沙箱时先跑 `make deps-up`，结束后执行 `make deps-down`。
- 单条命令受时限约束时，可分步运行 `make check-no-sim` 与 `make test-sim`。

## 文档生命周期

- [GitHub Issues](docs/agents/issue-tracker.md) 跟踪待办和验收。临时提案放在 `docs/proposals/`，全部落地后删除并清理引用。
- 不可逆架构决定写入 `docs/adr/`，同步索引与本文件。
- 接入与使用说明放在 `docs/guides/`，部署、演练与实测结论放在 `docs/operations/`。

## 按改动定位实现与测试

测试优先看同包 `*_test.go`，跨模块用例见 `internal/testkit/e2e` 与 `internal/testkit/sim`。

| 改动 | 代码入口 | 约束与额外验证 |
|---|---|---|
| 平台基座（时钟、ID、分片、PG、指标、追踪、模型、实时媒体） | `internal/platform/clock`、`internal/platform/ids`、`internal/platform/shard`、`internal/platform/pg`、`internal/platform/metrics`、`internal/platform/tracing`、`internal/platform/model`、`internal/platform/realtime` | 零 PII 追踪（ADR-0065）；分片键（ADR-0028、0051） |
| Session、Execution、Event、Worker、Service | `internal/kernel/session`、`internal/kernel/runtime`、`internal/kernel/service`、`internal/kernel/workqueue`、`internal/kernel/eventlog` | ADR-0004、0073、0074、0077、0080、0083、0084 |
| 效果三态、交互、输入索引、重放、摘要 | `internal/kernel/effect`、`internal/kernel/interaction`、`internal/kernel/inputindex`、`internal/kernel/replay`、`internal/kernel/summary` | ADR-0012、0073、0074、0077、0082 |
| 目标、授权、外部 Decider、审批凭证 | `internal/kernel/target`、`internal/kernel/grant`、`internal/kernel/decider`、`internal/kernel/auth`、`internal/kernel/policy`、`internal/kernel/authority`、`sdk/go/adapter` | ADR-0014、0063、0073、0079、0080、0081、0082、0084 |
| 节点、沙箱、工件、委托、定时、出站 | `internal/kernel/node`、`internal/kernel/sandbox`、`internal/kernel/artifact`、`internal/kernel/delegation`、`internal/kernel/schedule`、`internal/kernel/outbox` | ADR-0002、0008、0011、0031、0045、0046、0053、0055、0058、0081、0082、0084 |
| 生命周期、同意、撤回、审核、计量、来源 | `internal/kernel/lifecycle`、`internal/kernel/janitor`、`internal/kernel/consent`、`internal/kernel/revocation`、`internal/kernel/moderation`、`internal/kernel/usage`、`internal/kernel/capture` | ADR-0015、0019、0021、0030、0052、0054、0064、0075、0083、0084 |
| 模型流网关、实时分发、在线状态、通知、故障注入 | `internal/kernel/modelgw`、`internal/kernel/live`、`internal/kernel/feed`、`internal/kernel/presence`、`internal/kernel/notify`、`internal/kernel/faults` | ADR-0013、0033、0076、0078 |
| 网关与通道 | `internal/gateway/httpapi`、`internal/gateway/channel`、`internal/gateway/wsgateway`、`internal/gateway/modelapi`、`internal/gateway/call`、`internal/gateway/speech` | ADR-0024、0025、0027、0059、0076、0082、0084；端侧协议 `proto/yanshi/v2/node.proto` |
| 控制台、MCP、A2A、CLI | `internal/extensions/console`、`internal/extensions/mcp`、`internal/extensions/a2a`、`internal/extensions/cli` | 控制台仅在 `-console` 装配，故障注入仅在 `-faults` 装配（ADR-0033、0080）。MCP 与 A2A 受控派发见 ADR-0082 |
| 装配、统一二进制、一致性、模拟、端到端 | `internal/kernel/wiring`、`cmd/yanshi`、`internal/testkit/conformance`、`internal/testkit/sim`、`internal/testkit/e2e`、`internal/testkit/deploytest` | `make check-modules`、`make sim-quick`、`make check-observability` |
| 公开契约与多语言 SDK / 示例 | `api/`、`sdk/go/`、`sdk/nodesdk/`、`sdk/mobile/`、`sdk/python/`、`sdk/web/`、`examples/` | 严禁导入 `internal/*` 或服务端重依赖；对外 API 文档使用英文 |

## 不变量

- **纯 L0 与五层单向依赖（ADR-0073、0080）。** L0 内核不引入业务规则、提示词、卡片 Schema 或内置 Agent 循环；未知强制约束/效果/授权语义 Fail-closed。包分层由 `scripts/archlint` 强制检查。
- **Event 日志是唯一事实源与三态解耦。** 状态只由 `session.Reduce` 投影；写入经 `session.Store.Update`（乐观并发冲突后重算）；改动 `Apply` 或 `State` 字段时递增 `session.ProjectionVersion`。`SessionClosed` 后仅允许追加 `ScheduleSkipped` 与符合条件的迟到证据 `EffectEvidenceRecorded`（ADR-0074），物理删除墓碑优先，投影快照写入与清扫互斥（ADR-0015、0083）。
- **契约唯一在 `proto/yanshi/v2/`。** 改 `.proto` 后运行 `make gen`，`api/` 与 `sdk/web/src/gen/` 一并提交；仅做向后兼容修改（`buf breaking`）。
- **授权与披露（[ADR-0081](docs/adr/0081-authoritative-capability-scope-and-target-binding.md)、[ADR-0084](docs/adr/0084-authorized-decision-view-and-mandatory-semantics.md)）。** 按 Session 绑定的目标版本解析，受限能力交集为空即全部禁止。Worker 与 HTTP 共用授权决策视图，外部回执不得自证来源。
- **受控派发（[ADR-0082](docs/adr/0082-controlled-dispatch-and-receiver-authorization.md)）。** 禁止降级到裸调用。审批与执行分钥签发，接收端只持公钥。启动前按受信目录验签、核对命令并在线复核，由 L0 原子消费投递序号。
- **Worker.Step 是确定性单步。** 时间取 `clock.Clock`，ID 取 `ids.Generator`，供 `internal/testkit/sim` 步间注错与按种子复现。
- **模拟测试与一致性验收。** 执行语义改动须跑 `make sim-quick` 或 `make sim`；外部 Decider 契约改动须跑 `yanshi conformance`（`internal/testkit/conformance`）与 `sdk/python` 测试；业务评测集与打分器归外部 L2 仓库（详见 [一致性与回放指南](docs/guides/evaluation.md)）。
- **形式化验证。** 改动 `lifecycle.Recheck`、Janitor 清理顺序、迁槽顺序（ADR-0046）或统一提交与效果账本协议（ADR-0073、0074、0076）后运行 `make verify`。
- **存储一致性与统一装配。** 新存储实现须通过对应一致性套件，在 `internal/kernel/wiring` 构造并接入 `internal/testkit/sim` 差分。写后须唤醒 Session 的操作置 `session.Decision.Wake`。
- **数据库迁移、分片与 ID。** 只新增 `internal/platform/pg/migrations/NNNN_*.sql`，不改已有迁移；新表在 `pg.Tables` 登记分片键（Session 或 EndUser）；裸 ID 先查目标库真实键并校验归属（ADR-0028、0051）。
- **副作用三态对账与零 PII 观测。** 保持“started 先落盘、再执行”；不可逆动作在回执丢失且无法对账时显式暴露 `Outcome Unknown`。日志、指标与 W3C `traceparent` 追踪只允许 ID、枚举、计数与耗时（`internal/platform/tracing`，ADR-0015、0065）。
- **文件规模。** 手写非测试 `.go` 文件控制在 600 行以内。

## 风格

内部注释与文档使用中文，标识符使用英文；公开 SDK API 文档使用英文；根 README 为英文 `README.md` 与中文 `README.zh-CN.md`。规范细节见 [CODING_STANDARDS.md](CODING_STANDARDS.md)。
