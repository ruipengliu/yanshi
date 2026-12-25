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

# 终端 1：启动本地运行时（添加 -console 可打开 /console 检查界面）
./bin/yanshi serve

# 终端 2：通过 v2 流式协议对话
./bin/yanshi chat
```

生产部署请先独立执行 `yanshi migrate`，再以 `-production` 配合 PostgreSQL、对象存储、JWT 鉴权、按角色隔离的密钥与 `deploy/k8s/` 清单运行。数据库执行 PITR 恢复后、重新开放流量前，请执行 `yanshi outbox rotate-epoch -yes` 轮转出站流世代。

## 契约与多语言 SDK

代码、协议定义与测试本身是唯一事实源：

| 路径 | 用途 |
| --- | --- |
| `proto/` | 协议定义（v2 执行、事件与适配器契约的事实源） |
| `api/` | 生成的 Go 契约类型与 RFC 8785 JCS 规范化工具 |
| `sdk/go/` | 面向 v2 Decider、效果适配器与客户端的轻量 Go SDK |
| `sdk/python/` | 面向异步 Decider、模型网关、适配器与出站流消费的 Python SDK |
| `sdk/web/` | 面向浏览器/Node.js 客户端、适配器与出站流消费的 TypeScript SDK |
| `sdk/nodesdk/` | 将桌面/设备 HostApp 接入为 Node 的 Go SDK |
| `sdk/mobile/` | 面向 iOS 与 Android 的移动端绑定 |
| `deploy/` | Dockerfile、Kubernetes 清单、故障演练编排与可观测性规则 |

## 验证命令

通过 [Makefile](Makefile) 运行仓库检查与测试：

```bash
go run ./scripts/docrefs          # 校验文档链接、路径与 Go 标识符引用
go run ./scripts/archlint         # 校验分层边界与零 PII 日志约束
make lint                         # 完整静态检查（Go、proto、Web SDK）
make check-observability          # 校验指标、告警规则与看板查询
make test                         # 竞态测试与确定性模拟测试
```

## 文档与事实源

为避免文档束缚演进或随代码变更过时，仓库只保留最小必要文档：

- [项目愿景与长期方向](docs/vision.md) — 长期目标、边界哲学与决策准则。
- [贡献指南](CONTRIBUTING.md) 与 [安全策略](SECURITY.md) — 协作流程与漏洞响应说明。
- **代码、协议定义与测试**本身是当前接口与行为的唯一事实源。

## 许可证

采用 [Apache License 2.0](LICENSE) 开源许可。
