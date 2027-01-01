# Yanshi（言实）

**开源分布式 Agent Harness（可信执行底座）** — 将 Agent 在真实世界中运行所需的底层可靠性、安全边界与协同能力沉淀为精简、中立、安全失败（Fail-Closed）的 L0 执行内核，与快速演进的上层智能编排彻底解耦。

[English](./README.md) · [项目愿景](docs/vision.md) · [贡献指南](CONTRIBUTING.md) · [安全策略](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## 10 分钟黄金路径

**银行已经扣款，Worker 却在收到回执前崩溃。Agent 该再发一次转账指令吗？**

在仓库根目录用 Go 1.27.1+ 运行[受控审批示例](examples/02-controlled-approval-go/README.md)。示例使用真实内核、内存存储、可控时钟和模拟银行，无需数据库、模型密钥或外部账户。

```bash
go test -count=1 -v ./examples/02-controlled-approval-go -run '^TestControlledApprovalWorkflow$/^crash$'
```

1. **提交**。用同一个 `input_id` 提交两次相同请求，核实第二次返回原执行。
2. **审批**。测试先确认高风险动作在审批前无法派发，再模拟人工批准。
3. **丢失回执**。首次扣款后立即中断 Worker 上下文。内核此时仍记录为 `PENDING`。
4. **恢复对账**。用原存储重新装配内核。接收方只支持查询，对账器通过 `POLL_BY_EFFECT_ID` 取回原回执。测试核实**扣款一次、查询一次、重发零次**。
5. **检视证据**。Decider 核实回执后才提交最终输出提案。测试核对日志直至当前末尾，然后打印 CLI 证据树。下图省略部分字段。

```text
Execution [done]
├─ Input accepted
├─ Proposal WAIT_EFFECTS
│  └─ Effect
│     ├─ Approval requested
│     ├─ Approval approved
│     ├─ Dispatch #1
│     ├─ Receipt sha256:…  SUCCEEDED
│     └─ Outcome SUCCEEDED
└─ Proposal DONE
   └─ Effect
      └─ Output delivered
```

示例在进程内模拟 Worker 故障。`log_contiguous` 仅表明内存日志的事件序号连续。测试另行观测崩溃和查询次数。单凭派发记录无法证明外部动作成功。

检视运行中的网关时，将服务令牌放入 `YANSHI_TOKEN`，运行 `go run ./cmd/yanshi inspect -session "$SESSION_ID"`。在线模式按固定水位核对脱敏的 `audit.v1` 视图。离线 `-file` 的覆盖范围始终标为 `unverified`。使用 `-json` 可取得完整指纹。两种视图均不输出用户正文、工具参数或审批原文。

只想接入业务逻辑时，运行 `make test-public-example`。它在独立 Go 模块里用本地公开 SDK 测试[转账提案与回执判断](examples/02-controlled-approval-go/transfer.go)。把上面命令里的 `crash` 换成 `expired`，可以看到恢复过晚时系统记录 `UNKNOWN`。

按内核分配的 `effect_id` 读取本次决策里最新证据对应的完整内联结果，Go 用 `kernel.SuccessfulInlineResult(req, id)` / `kernel.MatchEffectOutcome`，Python 用 `ctx.successful_inline_result(id)` / `match_effect_outcome`，TypeScript 用 `ctx.successfulInlineResult(id)` / `matchEffectOutcome`。三者都核对引用和摘要字段。拿到结果后仍需检查业务含义。缺少结果时请核实原交易，避免重复提交。强类型能力定义（`kernel.DefineCapability` / `define_capability` / `defineCapability`）会自动绑定规范化 JCS 参数与 `SafetyProjection`。

## 如何读懂这棵树

**Session → Execution → Proposal → Effect → Evidence**

| 概念 | 它回答的问题 |
| --- | --- |
| Session（会话） | 这次输入归入哪一份持久历史？ |
| Execution（执行） | 哪次执行接收了输入，当前尝试属于哪个 Worker 代次？ |
| Proposal（提案） | Decider 基于已消费的事实提出了什么下一步？ |
| Effect（效果） | 内核以哪个稳定的 `effect_id` 授权并派发动作？ |
| Evidence（证据） | 记录的结果有哪些事实支持？到期仍无法确认时，结果为 `UNKNOWN`。 |

三层机制将这些概念串联起来。**Projection（投影）** 从历史还原当前状态。**Transition（状态转换）** 检查提议的变更是否合法。**Transaction（事务）** 将接受的事实与关联账本变更一起提交。外部动作发生在事务之外，因此还需要回执确认结果。

## 选择 SDK

会话客户端提交输入并观察结果。Decider 接收协商和决策请求，返回提案。各 SDK 链接提供安装与使用示例，表中命令从仓库根目录运行。

| SDK | 会话客户端 | Decider | 本地准备与验证 |
| --- | --- | --- | --- |
| [Go](sdk/go/README.md) | `kernel.Client`、`AgentClient` | `SimpleDecider`、`orchestrator.Workflow`、`DeciderHandler` | `go test ./sdk/go/kernel` |
| [Python 3.12+](sdk/python/README.md) | `KernelClient` | `SimpleAgent`、`Workflow`、ASGI `DeciderApp` | `cd sdk/python && uv run pytest tests` |
| [TypeScript / Node 22+](sdk/web/README.md) | `Client` | `SimpleAgent`、`Workflow`、Fetch `DeciderApp` | `make web` |

模块标签和本地 API 替换的处理见 [Go 发布说明](sdk/go/README.md#publishing-the-two-modules)。

发送前生成并保存一个不含业务信息的输入键。超时后在同一会话中按原键查询。命中仅证明输入已接受，未命中只覆盖到 `asOfSeq`。重试时保持原键和内容不变。判错使用协议代码与可选原因，WebSocket 错误仅提供代码。

| SDK | 生成键 | 带键提交 | 状态查询 | 错误判定 |
| --- | --- | --- | --- | --- |
| Go | `kernel.NewInputID()` | `SubmitTextWithID` | `InputStatus` | `kernel.IsStatus` |
| Python | `new_input_id()` | `submit_text(..., input_id=key)` | `input_status` | `is_status` |
| TypeScript | `newInputId()` | `submitText(..., { inputId })` | `getInputStatus` | `isStatus` |

## 架构总览

```mermaid
flowchart LR
  Clients["应用 / 客户端 / 设备节点"] --> Gateway["Gateway（HTTP / WS / SSE / Outbox）"]
  Gateway --> Kernel["L0 内核与存储（持久日志 / 策略 / 凭证）"]
  Kernel --> Workers["Workers / Reconciler / Janitor（租约 / 围栏）"]
  Workers --> Deciders["外部 v1 Deciders（你的 Agent）"]
  Workers --> Adapters["受控效果适配器（HTTP）"]
```

- **默认安全失败（Fail-Closed）**：缺失密钥、未知强制约束、外部策略服务不可用或协议协商不兼容时，在产生任何副作用前直接阻断或挂起。
- **零敏感信息可观测性**：运行日志、指标与追踪仅记录受控错误码，不写入用户输入或原始错误文本。
- **单二进制、可拆角色部署**：本地可单进程启动全部角色，生产中可使用同一二进制与 YAML v1 配置拆分部署 `gateway`、`worker` 与 `janitor`。副作用对账随 `worker` 运行。

## 启动本地网关

构建单二进制并启动零配置本地运行时（默认使用内存存储、回环 `auth=none`、本地文件系统工件存储；当当前目录不存在 `targets/` 时自动启用内置 `assistant` v1 回显 Decider）：

```bash
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi --help

# 终端 1：启动本地运行时（零参数默认激活 local Profile）
./bin/yanshi serve

# 终端 2：先在 9090 端口启动自定义 Decider，再运行一致性测试
./bin/yanshi conformance -decider-url http://127.0.0.1:9090
```

CLI 子命令保持精简，仅覆盖核心运维与验证：`init`、`serve`、`doctor`、`migrate`、`outbox`、`healthcheck`、`version`、`keygen`、`token`、`conformance`、`inspect` 与 `explain`。在线检视与诊断需要服务令牌，按固定序号上界逐页核验脱敏审计视图。`yanshi explain` 汇总屏障水位差、受阻输出、`UNKNOWN`/对账副作用以及强制约束与摘要完备度，严格零 PII（`-proposal` 支持按原始或指纹 ID 筛选）。离线文件的覆盖范围标为未核实。

单机无 PostgreSQL 持久化部署可直接运行 `yanshi serve -storage file -data-dir ./yanshi-data`，由纯标准库 `spi/memstore`（Snapshot + CRC32C WAL）驱动。

自托管与自定义云部署统一采用分层 **YAML v1** 配置（`yanshi serve -config yanshi.yaml [-profile selfhost|<custom>] [-roles ...]`）。发布前先独立执行 `yanshi migrate -config yanshi.yaml`，在配置中声明 `sources`（本地文件或自定义 `spi/config` 动态源提供的 `targets`、`businesslines`、`adapter_catalog`）和 `strategies`（`storage`、`eventbus`、`livebus`、`blob`、`auth`、`kms`、`secrets`、`policy`、`ratelimit`、`admission`、`adapters`、`observability`）。业务线保留策略支持由 `janitor` 执行策略驱动的自动封存冷归档压缩（`archive_after_idle`、`archive_after_close`、`archive_hot_tail`），暴露 `yanshi_archive_compaction*` 指标并在启动、热重载与 `doctor` 中执行 Fail-Closed 校验。外部 `spi/storage` 后端绝不静默回退到内存实现：未提供的可选存储对应端点诚实返回 HTTP `501 Not Implemented`。通过 `spi/config` 动态源，`targets` 与 `businesslines`（含 `janitor` 保留策略）支持原子快照热更新（失败自动保留旧版本）。数据库执行 PITR 恢复后、重新开放流量前，请执行 `yanshi outbox rotate-epoch -config yanshi.yaml -yes` 轮转出站流世代。详见[运维与验证指南](docs/operations.md)。

私有云分发可保持本仓开源中立：在独立外部 Go Module 中引入 `spi/` 与 `server/`，向 `server.Registry` 注册自定义策略与 `Profile`，随后调用 `server.Main` 即可编译专属二进制。

### 高峰时限制排队

在所有接收输入的网关上配置相同的 `strategies.admission.config.max_ready`，按业务线限制可领取的交互会话数。达到 N 时，新执行和重答收到 HTTP 503、`overloaded` 和 `Retry-After`。按提示用原 `input_id` 重试。已接收输入的回执、插话和审批仍可处理。单次延时唤醒（`WakeAt`）和租约过期也能使任务就绪，因此 N 只约束新执行的接收。

如果单个用户常常占满队列，可以加上 `strategies.admission.config.max_active_per_user`。同一业务线和优先级内，每位用户通过这项检查接收的会话最多占 M 个位置；工作进程领走后仍占用，办结、移除或真正停放后释放。两项数量限制在 `local` Profile 下默认关闭，在 `production: true` 时自动启用安全默认值。PostgreSQL 基于 `0001_init.sql` 基线和默认的读已提交隔离级别。所有网关须保持相同的限额与会话密钥；首次启用或更换密钥前先排空已有工作。

### 外部动作丢失回执时

接收方同时支持按动作编号查询（`POLL_BY_EFFECT_ID`）和按原键去重重试（`KEYED_RETRY`）时，服务先查回执。只有查询成功且没有回执，才会在去重窗口内重新检查授权并尝试重投。已在处理、结果未明或查询失败时，服务会等待下一轮。接收方应如实区分空答、未决回执和查询错误，并在整个声明窗口内按 `effect_id` 去重。

只支持查询时不会重投。只支持按键重试时按原键和截止时间重试。对账到期仍无法确认结果，服务记录为未知。外部系统可能已经执行，补偿或人工重试前先核对原动作。

## 契约与多语言 SDK

代码、协议定义与测试本身是唯一事实源：

| 路径 | 用途 |
| --- | --- |
| `proto/` | 协议定义（`yanshi.v1` 执行、事件、控制面 HTTP API 与 `control_routes.proto` 路由表、封存冷归档与适配器契约的事实源） |
| `api/` | 生成的 Go 契约类型（`api/yanshi/v1`）、OpenAPI 3.1 规范（`api/openapi/yanshi.v1.yaml`）与 RFC 8785 JCS 规范化工具 |
| `spi/` | 中立的公开策略与动态配置源契约（仅依赖标准库与 `api/`，统一 `spi/storage` 零内置特权旁路，含标准库 `spi/memstore` 内存/WAL 引擎） |
| `server/` | 可嵌入的 `Registry`、内置 `local` 与 `selfhost` Profile（`postgres`、`pg-listen`、`pg-live`、`s3`、可选 `otlp-http`）、YAML v1 配置加载、Fail-Closed 预检与 CLI 入口 |
| `sdk/go/` | 面向 v1 Decider（`DeciderHandler`、`ProposalBuilder` 及可选 `orchestrator.Workflow`）、`Client`、`AgentClient`、`SimpleDecider`、受保护适配器（`adapter.NewProtectedHandler`）、设备节点（`sdk/go/node`）与出站流消费的 Go SDK |
| `sdk/python/` | 面向异步 v1 Decider（`DeciderApp`、`SimpleAgent`、`ProposalBuilder`）、控制面客户端、零外部依赖设备节点（`NodeClient`）、受保护适配器与出站流消费的 Python SDK |
| `sdk/web/` | 面向浏览器/Node.js v1 客户端、标准 Fetch v1 Decider（`DeciderApp`、`SimpleAgent`、`ProposalBuilder`）、设备节点（`NodeAgent`）、受保护适配器与出站流消费的 TypeScript SDK |
| `examples/` | 受 CI 守护的可运行示例：极简 Python Agent、Go 受控审批流、TypeScript 设备节点与 `selfhost` Docker Compose 示例的配置预检 |
| `deploy/` | 基于 Distroless 的多阶段 `Dockerfile` 与受测试守护的 Prometheus 告警规则/Grafana 看板（`deploy/observability/`） |

**恢复出站订阅。** 按订阅者、业务线和事件过滤条件隔离检查点。使用 [Go 事务存储接口](sdk/go/outbox/checkpoint.go)，或在 [Python](sdk/python/src/yanshi/outbox.py) 和 [TypeScript](sdk/web/src/outbox.ts) 中实现 `OutboxRecovery`。恢复目录应包含已注销账户和历史已知会话。仅凭列表里缺少某条记录无法确认删除。实时事件按信封 ID 去重。事件处理、恢复写入和检查点保存须在完成后再返回。Python 返回 `None`，TypeScript 返回 `undefined`，失败时抛出异常或拒绝 Promise。缺口、重试和删除的示例见[跨语言恢复用例](testdata/outbox/recovery.json)。

## 验证命令

通过 [Makefile](Makefile) 运行仓库检查与测试：

```bash
go run ./scripts/docrefs          # 校验文档链接、路径与 Go 标识符引用
go run ./scripts/archlint         # 校验分层边界与零 PII 日志约束
make lint                         # 完整静态检查（Go、proto、Web SDK）
make check-modules                # 校验独立 Go SDK/API 子模块（GOWORK=off）
make test-examples                # 校验全部可运行示例（Python、Go、TS、selfhost）
make fuzz-smoke                   # 对核心安全与契约边界执行有界模糊测试冒烟
make bench-gate                   # 运行分配与往返延迟回归门禁
make specs                        # 对全部 TLA+ 形式化规约运行 TLC 模型检验
make trace-validate               # 将真实 Go/PG 内核执行轨迹回放至全部 5 个 TLA+ 规约执行 TLC 核验
make test                         # 竞态测试与确定性模拟测试
```

## 文档与事实源

为避免文档束缚演进或随代码变更过时，仓库只保留最小必要文档：

- [项目愿景与长期方向](docs/vision.md) — 长期目标、边界哲学与决策准则。
- [领域术语表](docs/glossary.md) — 纯 L0 内核权威术语与职责边界。
- [形式化验证规约](docs/specs/README.md) — 由 CI 中 TLC 检验的 TLA+ 协议模型。
- [运维与验证指南](docs/operations.md) — PostgreSQL 基线、出站流 PITR 恢复与验证门禁。
- [变更日志](CHANGELOG.md)、[贡献指南](CONTRIBUTING.md) 与 [安全策略](SECURITY.md) — 发布记录、协作流程与漏洞响应说明。
- **代码、协议定义与测试**本身是当前接口与行为的唯一事实源。

## 许可证

采用 [Apache License 2.0](LICENSE) 开源许可。
