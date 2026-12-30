# Yanshi（言实）

**开源分布式 Agent Harness（可信执行底座）** — 将 Agent 在真实世界中运行所需的底层可靠性、安全边界与协同能力沉淀为独立、中立、安全失败（Fail-Closed）的基础设施，与快速演进的上层智能编排解耦。

[English](./README.md) · [项目愿景](docs/vision.md) · [贡献指南](CONTRIBUTING.md) · [安全策略](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## 为什么是 Yanshi？

模型能力与 Agent 编排范式每周都在演进，但真实世界对执行底座的要求长期不变：进程会在执行中途崩溃、网络回执会丢失、任务可能跨越数小时甚至数天、外部不可信输入可能诱发越权副作用。

Yanshi 将**易变的智能**与**不变的保障**清晰分离：

- **上层自由掌控智能与业务**：提示词、推理循环、工作流、记忆组织、工具语义与交互体验，不限语言、不限框架、不限模型。
- **底座守住底层可靠性与安全边界**：持久容错执行、诚实可收敛的副作用治理、不可绕过的审批/执行凭证与隐私边界、多端多模态协同，以及零敏感信息可观测性。

完整的长期方向、边界哲学与演进准则见 [docs/vision.md](docs/vision.md)。

## 架构总览

```mermaid
flowchart LR
  Clients["应用 / CLI / 设备 / 语音"] --> Gateway["Gateway（HTTP / WS / SSE / Outbox）"]
  Gateway --> Kernel["Kernel & Store（持久日志 / 策略 / 凭证）"]
  Kernel --> Workers["Workers（租约 / 重试 / 围栏）"]
  Kernel --> Sandbox["Sandbox Controller（隔离 Pod / Docker）"]
  Workers --> Deciders["外部 v2 Deciders（你的 Agent）"]
  Workers --> Adapters["效果适配器（MCP / A2A / HTTP）"]
  Workers --> Models["模型提供商"]
```

- **默认安全失败（Fail-Closed）**：缺失密钥、未知约束或协议协商不兼容时，在产生任何副作用前直接拒绝。
- **零敏感信息可观测性**：运行日志、指标与追踪仅记录受控错误码，不写入用户输入或原始错误文本。
- **单二进制、可拆角色部署**：本地可单进程启动全部角色，生产中可按角色拆分为水平扩展的 Kubernetes 部署（见 `deploy/k8s/`）。

## 60 秒快速开始

构建单二进制并启动零配置本地运行时（默认使用内存存储、回环免鉴权；当当前目录不存在 `targets/` 时自动启用内置 `assistant` v2 回显 Decider）：

```bash
go build -o bin/yanshi ./cmd/yanshi
./bin/yanshi --help

# 终端 1：启动本地运行时（零参数默认激活 local Profile）
./bin/yanshi serve

# 终端 2：通过 v2 流式协议对话
./bin/yanshi chat
```

**存量部署升级需要停写。** 请先排空任务，逐笔核对尚未确认的外部操作，停掉所有旧写者后再迁移。运行时、网关和 SDK 需要一起升级。详见[升级与验证指南](docs/operations.md)。

对话、嵌入、转写与语音合成请直接配置最终 HTTP 地址，客户端将拒绝重定向。流式回复在部分内容可见后仍可能因撤权中断。此时应将回复标记为未完成。

生产与公司云部署统一采用分层 **YAML v2** 配置（`yanshi serve -config yanshi.yaml [-profile selfhost|<custom>] [-roles ...]`）。发布前先独立执行 `yanshi migrate -config yanshi.yaml`，在配置中声明 `sources`（本地文件或云配置中心）、`strategies`（存储、对象存储、沙箱、鉴权、KMS、凭据、审核、披露、转发、限流、准入、模型网关、可选 `speech`/`realtime`、通知与可观测性）及 `runtime.features`（`schedules`、`realtime`），并配合 `deploy/k8s/` 加固清单运行。外部 `spi/storage` 后端绝不静默回退到内存实现：未提供的可选存储对应端点诚实返回 HTTP `501 Not Implemented`；自定义 `spi/model` 网关可直接接入中立 `UsageReporter`/`QuotaChecker`，无需本地 `PriceList` 或 Tier 表。通过统一 `spi/config` 动态源，`targets`、`shards` 路由、`businesslines`、`pricing` 与 `providers` 均支持原子快照热更新（失败自动保留旧版本）。数据库执行 PITR 恢复后、重新开放流量前，请执行 `yanshi outbox rotate-epoch -config yanshi.yaml -yes` 轮转出站流世代。

公司私有云分发可保持本仓开源中立：在独立内部 Go Module 中引入 `spi/` 与 `server/`，向 `server.Registry` 注册云策略与自定义 `Profile`（并按需排除 `dev-console` 或内置驱动等可选扩展），随后调用 `server.Main` 即可编译专属二进制。

### 高峰时限制排队

在所有接收输入的网关上配置相同的 `strategies.admission.config.max_ready`（或集群级 `cluster_max_ready`，按 `ceil(N / N_shards)` 自动缩放到各分片）。每个数据库分片为每条业务线分别检查可领取的交互会话数。达到 N 时，新执行和重答收到 HTTP 503、`overloaded` 和 `Retry-After`。按提示用原 `input_id` 重试。已接收输入的回执、插话和审批仍可处理。定时恢复和租约过期也能使任务就绪，因此 N 只约束新执行的接收。

如果一个人常常占满队列，可以加上 `strategies.admission.config.max_active_per_user`（或集群级 `cluster_max_active_per_user`）。同一分片、业务线和优先级内，每位用户通过这项检查接收的会话最多占 M 个位置。工作进程领走后仍占用，办结、移除或真正停放后释放。定时恢复和已有执行的内部工作不受这项检查限制。若希望给其他人留空间，选取小于 N 的 M。这能限制单人占用，无法保证所有用户轮流执行。

两项数量限制在 `local` Profile 下默认关闭，在 `production: true` 时自动启用安全默认值，也可叠加 `max_wait` 限制最久等待时间。先用实际负载测量再选值。PostgreSQL 基于合并后的 `0001_init.sql` 基线和默认的读已提交隔离级别。所有网关须保持相同的限额与会话密钥。队列用密钥派生的标记区分用户。首次启用或更换密钥前先排空已有工作，旧任务不会自动计入新额度。

### 外部动作丢失回执时

接收方同时支持按动作编号查询（`POLL_BY_EFFECT_ID`）和按原键去重重试（`KEYED_RETRY`）时，服务先查回执。只有查询成功且没有回执，才会在去重窗口内重新检查授权并尝试重投。已在处理、结果未明或查询失败时，服务会等待下一轮。接收方应如实区分空答、未决回执和查询错误，并在整个声明窗口内按 `effect_id` 去重。

只支持查询时不会重投。只支持按键重试时按原键和截止时间重试。对账到期仍无法确认结果，服务记录为未知。外部系统可能已经执行，补偿或人工重试前先核对原动作。

## 契约与多语言 SDK

代码、协议定义与测试本身是唯一事实源：

| 路径 | 用途 |
| --- | --- |
| `proto/` | 协议定义（v2 执行、事件与适配器契约的事实源） |
| `api/` | 生成的 Go 契约类型与 RFC 8785 JCS 规范化工具 |
| `spi/` | 中立的公开策略与动态配置源契约（仅依赖标准库与 `api/`） |
| `server/` | 可嵌入的 `Registry`、`Profile`、YAML v2 配置加载、双层 Fail-Closed 预检与 CLI 入口 |
| `sdk/go/` | 面向 v2 Decider、完整控制面客户端、受保护适配器（`adapter.NewProtectedHandler`）、支持 `>64 KiB` 快照溢出的模型网关与出站流消费的 Go SDK |
| `sdk/python/` | 面向异步 Decider、完整 v2 控制面客户端、语音/流式模型网关、受保护适配器与出站流消费的 Python SDK |
| `sdk/web/` | 面向浏览器/Node.js v2 客户端、语音/流式模型网关、受保护适配器与出站流消费的 TypeScript SDK |
| `sdk/nodesdk/` | 将桌面/设备 HostApp 接入为 Node 的 Go SDK |
| `sdk/mobile/` | 面向 iOS 与 Android 的移动端绑定 |
| `deploy/` | Dockerfile、Kubernetes 清单（YAML v2）、故障演练编排与可观测性规则 |

**恢复出站订阅。** 按订阅者、业务线和事件过滤条件隔离检查点。使用 [Go 事务存储接口](sdk/go/outbox/checkpoint.go)，或在 [Python](sdk/python/src/yanshi/outbox.py) 和 [TypeScript](sdk/web/src/outbox.ts) 中实现 `OutboxRecovery`。恢复目录应包含已注销账户和历史已知会话。仅凭列表里缺少某条记录无法确认删除。实时事件按信封 ID 去重。事件处理、恢复写入和检查点保存须在完成后再返回。Python 返回 `None`，TypeScript 返回 `undefined`，失败时抛出异常或拒绝 Promise。缺口、重试和删除的示例见[跨语言恢复用例](testdata/outbox/recovery.json)。

## 验证命令

通过 [Makefile](Makefile) 运行仓库检查与测试：

```bash
go run ./scripts/docrefs          # 校验文档链接、路径与 Go 标识符引用
go run ./scripts/archlint         # 校验分层边界与零 PII 日志约束
make lint                         # 完整静态检查（Go、proto、Web SDK）
make check-modules                # 校验独立 Go SDK/API 子模块（GOWORK=off）
make check-observability          # 校验指标、告警规则与看板查询
make fuzz-smoke                   # 对核心安全与契约边界执行有界模糊测试冒烟
make bench-gate                   # 运行分配与往返延迟回归门禁
make test                         # 竞态测试与确定性模拟测试
```

## 文档与事实源

为避免文档束缚演进或随代码变更过时，仓库只保留最小必要文档：

- [项目愿景与长期方向](docs/vision.md) — 长期目标、边界哲学与决策准则。
- [贡献指南](CONTRIBUTING.md) 与 [安全策略](SECURITY.md) — 协作流程与漏洞响应说明。
- **代码、协议定义与测试**本身是当前接口与行为的唯一事实源。

## 许可证

采用 [Apache License 2.0](LICENSE) 开源许可。
