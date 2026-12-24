# Yanshi（言实）

**开源分布式 Agent Harness（可信执行底座）** — 将 Agent 在真实世界中运行所需的底层可靠性、安全边界与协同能力沉淀为独立、中立、可验证的基础设施，与快速演进的上层智能编排解耦。

[English](./README.md) · [项目愿景](docs/vision.md) · [贡献指南](CONTRIBUTING.md) · [安全策略](SECURITY.md)

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

---

## 为什么是 Yanshi？

模型能力与 Agent 编排范式变化极快，但真实世界对执行底座的要求长期不变：进程会崩溃、网络回执会丢失、任务可能跨越数小时甚至数天、外部不可信输入可能诱发越权操作。

Yanshi 将**易变的智能**与**不变的保障**清晰分离：

- **上层自由掌控智能与业务**：提示词、推理循环、工作流、工具语义、记忆组织与交互体验，不限语言、不限框架、不限模型。
- **底座守住底层可靠性与安全边界**：持久容错执行、诚实可收敛的副作用治理、不可绕过的授权与隐私边界、多端多模态协同，以及零敏感信息可观测性。

完整的长期方向、边界哲学与演进准则见 [docs/vision.md](docs/vision.md)。

## 快速开始

具体契约、多语言 SDK 与可运行示例直接体现在仓库代码中：

- **本地构建与运行**：
  ```bash
  go build -o bin/yanshi ./cmd/yanshi
  ./bin/yanshi --help
  ```
- **浏览契约、SDK 与示例**：直接查看 `proto/`、`sdk/` 与 `examples/`。
- **运行检查与测试**：可用目标见 [Makefile](Makefile)。

## 文档与事实源

为避免文档束缚演进或随代码变更过时，仓库只保留最小必要文档：

- [项目愿景与长期方向](docs/vision.md) — 长期目标、边界哲学与决策准则。
- [贡献指南](CONTRIBUTING.md) 与 [安全策略](SECURITY.md) — 协作流程与漏洞响应说明。
- **代码、协议定义与测试**本身是当前接口与行为的唯一事实源。

## 许可证

采用 [Apache License 2.0](LICENSE) 开源许可。
