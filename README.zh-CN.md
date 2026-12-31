# Yanshi（言实）

**开源分布式 Agent Harness（可信执行底座）** — 将 Agent 在真实世界中运行所需的底层可靠性、安全边界与协同能力沉淀为精简、中立、安全失败（Fail-Closed）的 L0 执行内核，与快速演进的上层智能编排彻底解耦。

[English](./README.md) · [项目愿景](docs/vision.md) · [贡献指南](CONTRIBUTING.md) · [安全策略](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## 为什么是 Yanshi？

模型能力与 Agent 编排范式每周都在演进，但真实世界对执行底座的要求长期不变：进程会在执行中途崩溃、网络回执会丢失、任务可能跨越数小时甚至数天、外部不可信输入可能诱发越权副作用。

Yanshi 将**易变的智能**与**不变的保障**清晰分离：

- **上层自由掌控智能与业务**：提示词、模型与推理提供商、推理循环、工作流、记忆组织、工具语义与产品界面，不限语言、不限框架、不限模型。
- **底座守住底层可靠性与安全边界**：持久容错执行、诚实可收敛的副作用治理、不可绕过的审批/执行凭证与披露边界、多端设备节点执行，以及零敏感信息可观测性。

完整的长期方向、边界哲学与演进准则见 [docs/vision.md](docs/vision.md)。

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
- **单二进制、可拆角色部署**：本地可单进程启动全部角色，生产中可使用同一二进制与 YAML v1 配置拆分部署 `gateway`、`worker`、`reconciler` 与 `janitor`。

## 60 秒快速开始

构建单二进制并启动零配置本地运行时（默认使用内存存储、回环 `auth=none`、本地文件系统工件存储；当当前目录不存在 `targets/` 时自动启用内置 `assistant` v1 回显 Decider）：

```bash
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi --help

# 终端 1：启动本地运行时（零参数默认激活 local Profile）
./bin/yanshi serve

# 终端 2：使用内核一致性测试套件校验自定义 Decider
./bin/yanshi conformance -decider-url http://127.0.0.1:9090
```

CLI 子命令保持精简，仅覆盖核心运维与验证：`init`、`serve`、`migrate`、`outbox`、`keygen`、`token`、`conformance` 与 `inspect`。

自托管与自定义云部署统一采用分层 **YAML v1** 配置（`yanshi serve -config yanshi.yaml [-profile selfhost|<custom>] [-roles ...]`）。发布前先独立执行 `yanshi migrate -config yanshi.yaml`，在配置中声明 `sources`（本地文件或自定义 `spi/config` 动态源提供的 `targets`、`businesslines`）和 `strategies`（`storage`、`blob`、`auth`、`kms`、`secrets`、`policy`、`ratelimit`、`admission`、`livebus`、`observability`）。外部 `spi/storage` 后端绝不静默回退到内存实现：未提供的可选存储对应端点诚实返回 HTTP `501 Not Implemented`。通过 `spi/config` 动态源，`targets` 与 `businesslines` 支持原子快照热更新（失败自动保留旧版本）。数据库执行 PITR 恢复后、重新开放流量前，请执行 `yanshi outbox rotate-epoch -config yanshi.yaml -yes` 轮转出站流世代。详见[运维与验证指南](docs/operations.md)。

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
| `proto/` | 协议定义（`yanshi.v1` 执行、事件、控制面 HTTP API、封存冷归档与适配器契约的事实源） |
| `api/` | 生成的 Go 契约类型（`api/yanshi/v1`）、OpenAPI 3.1 规范（`api/openapi/yanshi.v1.yaml`）与 RFC 8785 JCS 规范化工具 |
| `spi/` | 中立的公开策略与动态配置源契约（仅依赖标准库与 `api/`，统一 `spi/storage` 零内置特权旁路） |
| `server/` | 可嵌入的 `Registry`、内置 `local` 与 `selfhost` Profile（`postgres`、`pg-live`、`s3`、`otlp-http`）、YAML v1 配置加载、Fail-Closed 预检与 CLI 入口 |
| `sdk/go/` | 面向 v1 Decider（`DeciderHandler`、`ProposalBuilder` 及可选 `orchestrator.Workflow`）、控制面客户端与 `SimpleAgent`、受保护适配器（`adapter.NewProtectedHandler`）、设备节点（`sdk/go/node`）与出站流消费的 Go SDK |
| `sdk/python/` | 面向异步 v1 Decider（`DeciderApp`、`SimpleAgent`、`ProposalBuilder`）、控制面客户端、零外部依赖设备节点（`NodeClient`）、受保护适配器与出站流消费的 Python SDK |
| `sdk/web/` | 面向浏览器/Node.js v1 客户端、标准 Fetch v1 Decider（`DeciderApp`、`SimpleAgent`、`ProposalBuilder`）、设备节点（`NodeAgent`）、受保护适配器与出站流消费的 TypeScript SDK |
| `examples/` | 受 CI 守护的可运行示例：极简 Python Agent、Go 受控审批流、TypeScript 设备节点与纯开源 `selfhost` Docker Compose 部署栈 |
| `deploy/` | 基于 Distroless 的多阶段 `Dockerfile`（构建 `yanshi` 二进制） |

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
make test                         # 竞态测试与确定性模拟测试
```

## 文档与事实源

为避免文档束缚演进或随代码变更过时，仓库只保留最小必要文档：

- [项目愿景与长期方向](docs/vision.md) — 长期目标、边界哲学与决策准则。
- [运维与验证指南](docs/operations.md) — PostgreSQL 基线、出站流 PITR 恢复与验证门禁。
- [贡献指南](CONTRIBUTING.md) 与 [安全策略](SECURITY.md) — 协作流程与漏洞响应说明。
- **代码、协议定义与测试**本身是当前接口与行为的唯一事实源。

## 许可证

采用 [Apache License 2.0](LICENSE) 开源许可。
