# Yanshi（言实）

**精简、中立、安全失败（Fail-Closed）的分布式 Agent L0 执行内核。**
Yanshi 将真实世界执行所需的底层可靠性——幂等提交、人工审批凭证、崩溃对账与零 PII 审计——沉淀为极小内核，与快速演进的上层智能编排彻底解耦。

[English](./README.md) · [项目愿景](docs/vision.md) · [架构映射](docs/architecture.md) · [运维指南](docs/operations.md) · [TLA+ 规约](docs/specs/README.md) · [贡献指南](CONTRIBUTING.md) · [安全策略](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## 60 秒黄金路径

**银行已经扣款，Worker 却在收到回执前崩溃。Agent 该再发一次转账指令吗？**

在仓库根目录用 Go 1.27.1+ 运行[受控审批示例](examples/02-controlled-approval-go/README.md)（零 Docker、零数据库、零模型密钥）：

```bash
go test -count=1 -v ./examples/02-controlled-approval-go -run '^TestControlledApprovalWorkflow$/^crash$'
```

1. **输入去重**：用同一个不含业务信息的 `input_id` 保证幂等接收。
2. **审批围栏**：高风险效果在获得绑定 JCS 参数与 `SafetyProjection` 的 Ed25519 审批凭证前严禁派发。
3. **模拟崩溃**：银行扣款后立即中断 Worker 上下文，内核诚实停留在 `PENDING`。
4. **恢复对账**：基于原存储通过 `POLL_BY_EFFECT_ID` 查询原回执，核实**扣款一次、查询一次、重发零次**。
5. **检视证据树**：Decider 核验终态证据后才交付输出：

```text
Execution [done]
├─ Input accepted
├─ Proposal WAIT_EFFECTS
│  └─ Effect
│     ├─ Approval requested → approved
│     ├─ Dispatch #1 → Receipt sha256:… SUCCEEDED
│     └─ Outcome SUCCEEDED
└─ Proposal DONE → Output delivered
```

将 `crash` 换为 `expired` 可看到超时未确认时内核诚实落盘 `UNKNOWN` 而不猜测结果。运行 `make test-public-example` 可在独立 Go 模块中验证公开 SDK。

## 五个核心概念

**Session → Execution → Proposal → Effect → Evidence**

| 概念 | 职责边界 |
| --- | --- |
| **Session（会话）** | 只追加持久历史与删除墓碑边界 |
| **Execution（执行）** | 活跃运行实例与受 `exec_epoch` 围栏保护的租约代次 |
| **Proposal（提案）** | 外部 Decider 基于已消费事实提出的原子状态推进 |
| **Effect（效果）** | 内核授权并以稳定 `effect_id` 追踪的外部副作用 |
| **Evidence（证据）** | 可核验的接收端回执（`PENDING` / `SUCCEEDED` / `FAILED_CONFIRMED` / `UNKNOWN` / `CONFLICTED_REVIEW`） |

全部确定性状态迁移规则收敛于零 I/O 纯核心 `internal/kernel/core`（由 `scripts/archlint` 强制守护），并由 5 份 TLA+ 规约及真实执行轨迹回放（`make specs` / `make trace-validate`）持续印证。

## 快速启动

```bash
# 构建单二进制并启动零配置本地运行时（默认 local Profile）
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi serve

# 无 PostgreSQL 单机持久化重启（Snapshot + CRC32C WAL）
./bin/yanshi serve -data-dir ./yanshi-data

# 校验外部 v1 Decider 一致性
./bin/yanshi conformance -decider-url http://127.0.0.1:9090
```

生产自托管（`postgres`、`pg-live`、`s3`、`otlp-http`）、高峰准入限流、封存冷归档与 PITR 出站流恢复，详见 [docs/operations.md](docs/operations.md)。

## 多语言 SDK

Go、Python 与 TypeScript 三端共享 `testdata/` 下的单一事实源黄金向量（JCS、控制面、Decider、适配器、Outbox、效果结果、错误码与 Workflow）：

| SDK | 会话客户端 | Decider / Workflow | 本地验证 |
| --- | --- | --- | --- |
| [Go](sdk/go/README.md) | `kernel.Client`、`AgentClient` | `SimpleDecider`、`orchestrator.Workflow`、`DeciderHandler` | `make check-modules` |
| [Python 3.12+](sdk/python/README.md) | `KernelClient` | `SimpleAgent`、`Workflow`、ASGI `DeciderApp` | `make test-python` |
| [TypeScript / Node 22+](sdk/web/README.md) | `Client` | `SimpleAgent`、`Workflow`、Fetch `DeciderApp` | `make web` |

## 验证与事实源

代码、`proto/yanshi/v1/`、`testdata/` 与自动化检查本身是唯一事实源：

```bash
make lint             # docrefs、gofmt、go vet、archlint + 接口面积棘轮、golangci-lint、buf
make check-modules    # 独立校验 Go api 与 sdk/go 子模块（GOWORK=off）
make test             # 竞态测试与确定性故障注入模拟
make specs            # 全部 5 份 TLA+ 形式化规约 TLC 模型检验
make trace-validate   # 将真实 Go/PostgreSQL 内核轨迹回放至 5 份 TLA+ 规约核验
```

- [项目愿景](docs/vision.md) — 安全失败、诚实边界与零 PII 可观测性长期准则。
- [架构映射](docs/architecture.md) — 纯核心、`spi/memstore` 与 `filestore` 边界、`CapabilityModule` 与 TLA+ 映射。
- [运维与验证指南](docs/operations.md) — PostgreSQL 基线、YAML v1、冷归档、准入限流与 PITR 恢复。
- [领域术语表](docs/glossary.md) · [变更日志](CHANGELOG.md) · [贡献指南](CONTRIBUTING.md) · [安全策略](SECURITY.md)

## 许可证

采用 [Apache License 2.0](LICENSE) 开源许可。
