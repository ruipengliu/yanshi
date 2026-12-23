# Yanshi（言实）

**纯 L0 开源分布式 Agent Harness** — 将确定性故障模拟、形式化协议验证（Quint/Apalache）、带三态副作用对账的持久执行、设备/沙箱节点网络与全双工实时音视频流，沉淀为可承载**任意 Go / Python / TypeScript Agent 循环**的可信底座。

[English](./README.md) · [架构总纲](docs/architecture.md) · [ADR-0080](docs/adr/0080-pure-l0-v2-single-track-and-five-layer-architecture.md) · [形式化验证](docs/formal-verification/README.md) · [贡献指南](CONTRIBUTING.md) · [安全策略](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## 为什么是 Yanshi？

多数 Agent 框架把**编排提示词**和**持久基础设施**混为一谈。一旦 Worker 在付款途中崩溃、网络回执丢失，或者间接提示词注入抵达工具调用，框架级重试要么导致副作用重复执行，要么静默丢失进度。

Yanshi 划定清晰的 **L0 / L1 边界**：

- **你的代码掌管循环、提示词、工具、记忆 Schema 与界面** — 可使用 Python、TypeScript 或 Go 编写。
- **Yanshi 守住不可绕过的系统不变量**：事件溯源原子提交、执行代次、三态副作用对账（`Pending` / `Succeeded` / `FailedConfirmed` / `Outcome Unknown`）、Ed25519 参数绑定审批凭证、污点门控能力策略、沙箱隔离、物理删除以及零 PII W3C 分布式追踪。

## 五层严格单向架构

```mermaid
flowchart TD
    subgraph External["外部 Agent 与端侧生态（零 internal/* 依赖）"]
        PY["Python SDK (sdk/python)<br/>异步 @tool、NDJSON 流式草稿、ModelGateway"]
        TS["TypeScript SDK (sdk/web)<br/>@yanshi/client 流式、审批、语音"]
        GO["Go SDK (sdk/go)<br/>kernel、orchestrator、ProofGuard、outbox"]
        NODE["端侧节点 (sdk/nodesdk, sdk/mobile)<br/>幂等调用账本与设备网格"]
    end

    subgraph Core["统一纯 L0 二进制 (cmd/yanshi)"]
        EXT["L3: internal/extensions<br/>console (-console L0 检查台) | mcp | a2a | cli"]
        GW["L2: internal/gateway<br/>httpapi (/v2/*) | wsgateway (/v2/connect) | modelapi | call | speech"]
        KRN["L1: internal/kernel<br/>session | effect | runtime | service | decider | target | grant<br/>auth | policy | consent | lifecycle | janitor | outbox | sandbox"]
        PLAT["L0: internal/platform<br/>clock | ids | shard | pg | metrics | tracing (OTel) | model | realtime"]
    end

    PY & TS & GO & NODE <-->|"proto/yanshi/v2 + /v2/* HTTP/SSE/WS/NDJSON"| GW
    EXT --> GW --> KRN --> PLAT
```

`internal/` 内部严格遵循单向依赖，由 `scripts/archlint` 在每次静态检查时强制门禁。

## 核心 L0 保证

| 保证 | 实现机制 |
|---|---|
| **唯一事实源** | 追加式 `Event` 日志（`internal/kernel/eventlog`），乐观并发提交与纯函数 `session.Reduce` 归约 |
| **副作用三态账本** | 发送前落盘 `dispatch_started`；按幂等键或查询对账收敛；回执丢失且不可对账时显式暴露 `Outcome Unknown` |
| **Fail-closed 授权** | L0 签发 Ed25519 `step_token` 与参数绑定 `approval_proof` JWT 及 RFC 8785（JCS）摘要，并提供独立的 RFC 8037 JWKS 验签库（`sdk/go/adapter.ProofGuard`）供外部能力适配器集成 |
| **抗间接提示词注入** | 来源与权威分离、保守 `data_labels` 污点传播，外发载荷强制绑定 `SafetyProjection` |
| **物理擦除与零 PII** | 删除墓碑绝对优先（`internal/kernel/lifecycle`）；日志、指标与 W3C `traceparent` 仅记录 ID、枚举、计数与耗时 |
| **确定性验证** | 可按种子复现的故障模拟器（`internal/testkit/sim`，覆盖内存/单库 PG/分片 PG）与 5 套 Quint/Apalache 规约（`docs/formal-verification/`） |

## 60 秒快速开始

### 环境准备

- Go 1.27+（或直接运行 `go install github.com/ruipengliu/yanshi/cmd/yanshi@latest`）
- 可选：Docker Compose（PostgreSQL 16 + S3 兼容对象存储）、Node.js 22 + pnpm、Python 3.12 + uv

### 1. 启动纯 L0 服务与混沌检查台

```bash
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi serve -console -faults -auth none
```

服务监听 `127.0.0.1:8080`，提供统一的 `/v2/*` HTTP/SSE 接口、`/v2/connect` WebSocket 通道，以及领域无关的 L0 执行/效果/混沌检查台（`-console`）。

### 2. 运行 ProofGuard 与零双执行旗舰示例

```bash
go test -v ./examples/showcase-chaos/...
```

也可以启动独立的流式 v2 Decider，并用 `yanshi conformance` 做协议一致性验收：

```bash
go run ./examples/showcase-chaos -addr 127.0.0.1:9090
./bin/yanshi conformance -decider-url http://127.0.0.1:9090
```

### 3. 体验 Python / TypeScript / Go 示例

- **Python 流式 Decider**：在 `examples/python-streaming-agent/` 下运行 `PYTHONPATH=../../sdk/python/src uvicorn agent:app --host 127.0.0.1 --port 9090`
- **TypeScript 客户端**：`examples/ts-web-assistant/`（基于 `@yanshi/client` / `sdk/web`）
- **20 步持久 Go 编排流程**：`examples/go-claims-workflow/`
- **独立向量记忆适配器 + Outbox 级联擦除**：`examples/adapters/memory-pgvector/`（进程内参考实现）

## 目录结构

```text
yanshi/
├── proto/yanshi/v2/       # 唯一正式 Buf 契约（event、execution、call、adapter、node、outbox、snapshot）
├── api/                   # 独立 Go 模块：生成后的 v2 Proto + RFC 8785 JCS（仅依赖 protobuf）
├── sdk/
│   ├── go/                # 独立 Go 模块：kernel、orchestrator、adapter（独立 ProofGuard 验签库）、outbox
│   ├── nodesdk/           # 独立 Go 模块：端侧节点运行时与幂等调用账本
│   ├── mobile/            # 独立 Go 模块：gomobile iOS/Android 绑定
│   ├── python/            # 异步 Python SDK（yanshi）及参考循环适配（yanshi_loop）
│   └── web/               # TypeScript 客户端 SDK（@yanshi/client）
├── cmd/yanshi/            # 统一 CLI：serve、migrate、keygen、token、node、chat、conformance、bench
├── internal/
│   ├── platform/          # L0：clock、ids、shard、pg、metrics、tracing（W3C OTel）、model、realtime
│   ├── kernel/            # L1：session、effect、runtime、service、decider、target、grant、sandbox、outbox 等
│   ├── gateway/           # L2：httpapi（/v2/*）、channel、wsgateway（/v2/connect）、modelapi、call、speech
│   ├── extensions/        # L3：console（-console）、mcp、a2a、cli
│   └── testkit/           # L4：sim、conformance、e2e、deploytest
├── examples/              # 5 个可运行示例（零 internal/* 导入）
├── deploy/                # Distroless Dockerfile、K8s 清单、Prometheus 告警规则与看板
├── scripts/               # archlint、docrefs、checkaffected、可观测性与压测脚本
└── docs/                  # 章程、架构总纲、ADR（至 ADR-0080）、指南、运维与形式化规约
```

## 模型提供商与可观测性

- **内置模型提供商**（`internal/platform/model`）：`openai`（`OPENAI_API_KEY`）、`anthropic`（`ANTHROPIC_API_KEY`）、`gemini`（`GEMINI_API_KEY`）、`ollama`（`OLLAMA_HOST`，本地免密钥）、`ark`（`ARK_API_KEY`，OpenAI 兼容 / 火山方舟），以及 `local` 与 `echo`。
- **零 PII OpenTelemetry**（`internal/platform/tracing`）：在网关 → Worker → 远端 Decider → 模型提供商 / MCP / A2A 传播 W3C `traceparent`，可通过 `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT` / `YANSHI_OTEL_EXPORTER_OTLP_ENDPOINT`、`OTEL_EXPORTER_OTLP_HEADERS` 与 `OTEL_SERVICE_NAME` 启用 OTLP/HTTP 导出。

## 验证与质量门禁

```bash
make lint                  # docrefs、gofmt、全仓与子模块 go vet、archlint、buf lint & breaking、web lint
make check-modules         # api、sdk/*、examples 在 GOWORK=off 下 -race 测试与重依赖隔离检查
make check-observability   # Prometheus 配置、告警规则与看板查询校验
make web                   # TypeScript SDK 单元测试与打包校验
make test-race             # 针对 PostgreSQL 16、S3 与 Docker 沙箱的全量 -race 测试
make sim-quick             # 确定性故障模拟（内存 / 单库 PG / 多分片 PG 差分）
make verify                # Quint + Apalache 形式化验证套件
```

## 文档导航

- [项目章程](docs/charter.md) 与 [架构总纲](docs/architecture.md)
- [ADR 索引](docs/adr/README.md)（重点阅读 [ADR-0080](docs/adr/0080-pure-l0-v2-single-track-and-five-layer-architecture.md)）
- 使用指南：[API](docs/guides/api.md) · [SDK](docs/guides/sdk.md) · [配置](docs/guides/configuration.md) · [控制台](docs/guides/console.md) · [一致性与回放](docs/guides/evaluation.md) · [A2A](docs/guides/a2a.md) · [语音](docs/guides/speech.md)
- 运维手册：[部署](docs/operations/deployment.md) · [基准压测](docs/operations/benchmarks.md)

## 许可证

采用 [Apache License 2.0](LICENSE) 开源许可。
