# ADR-0080：纯 L0 单轨 `yanshi.v2` 收敛与五层单向目录架构

> **修订（2026-12-23，[ADR-0082](0082-controlled-dispatch-and-receiver-authorization.md)）。** 在单轨 v2 内协商受控派发信封版本。使用独立调用分支与收件箱载荷版本隔离旧读取端，禁止降级到裸调用。

- **状态**：已接受
- **日期**：2026-12-22
- **等级**：一级（仓库结构、协议主版本与开源交付边界）
- **相关决定**：承接并收敛 [ADR-0072](0072-kernel-only-repository.md)、[ADR-0073](0073-kernel-business-layering-and-interaction.md)、[ADR-0079](0079-kernel-v2-decoupling-and-multi-module-delivery.md)；沿用 [ADR-0004](0004-event-log-as-source-of-truth.md)、[ADR-0014](0014-business-line-signed-tokens.md)、[ADR-0015](0015-session-deletion-by-physical-removal.md)、[ADR-0065](0065-run-tracing-as-structured-span-logs.md)、[ADR-0074](0074-session-closed-late-effect-evidence.md)、[ADR-0076](0076-stream-generation-and-playback-evidence.md)、[ADR-0077](0077-durable-interactions-and-input-acceptance.md)。局部修订见 [ADR-0081](0081-authoritative-capability-scope-and-target-binding.md)、[ADR-0082](0082-controlled-dispatch-and-receiver-authorization.md)、[ADR-0083](0083-crash-safe-erasure-and-derived-data-barriers.md)、[ADR-0084](0084-authorized-decision-view-and-mandatory-semantics.md)。

## 背景

在 [ADR-0079](0079-kernel-v2-decoupling-and-multi-module-delivery.md) 中，仓库完成了独立纯 L0 内核二进制（yanshi-kernel）与多模块轻量 SDK 的初步拆分，但仍并存双轨负担：

1. **双协议与双状态机**：v1 协议（proto/yanshi/v1）与 `proto/yanshi/v2/`、`Run` 与 `Execution` 并存，端侧 SDK 与 HTTP/WS 路由同时维护两套语义与测试面。
2. **残留业务实现与评测**：仓库内仍保留内置 L1 循环、业务卡片/记忆适配、提示词与 LLM 评分评测集，以及独立内核二进制与 `cmd/yanshi` 双入口。
3. **扁平目录与大文件**：60 余个扁平 `internal/*` 包缺乏清晰的层级导航，部分核心文件超过 600 行、装配结构体字段过宽，不利于外部开源贡献者与 AI Agent 精准修改。
4. **开源生态缺口**：缺少 Apache-2.0 治理文件、`.golangci.yml`、GitHub Actions CI、跨网关/外部决策器/适配器的 W3C `traceparent` 零 PII 分布式追踪、开箱即用的全球模型提供商适配，以及面向纯 L0 排障的控制台。

## 决定

1. **单轨 `yanshi.v2` 与 100% 纯 L0 仓库**：
   - 退役 v1 协议（proto/yanshi/v1、api/yanshi/v1、sdk/web/src/gen/yanshi/v1）与历史外部循环模型，以 `proto/yanshi/v2/` 作为唯一正式协议（保留向后兼容演化与 Fail-closed 未知强制语义检查）。
   - 退役全部内置 L1 循环、业务卡片/记忆实现、YAML AgentDef 声明目录以及绑定提示词的 LLM 评测器，改由 `cmd/yanshi` 的 `conformance` 子命令（`internal/testkit/conformance`）验收外部 v2 Decider 的协议一致性，由外部业务仓库维护业务评测集与打分器。
   - 对外 HTTP、SSE、Outbox、模型网关与 WebSocket 统一收敛至 `/v2/...` 与 `exec_id` / `target_id`。
2. **统一根模块与单一二进制 `cmd/yanshi`**：
   - 根模块规范化为 `github.com/ruipengliu/yanshi`，原独立内核入口（yanshi-kernel）并入 `cmd/yanshi`（提供 `serve`、`migrate`、`keygen`、`token`、`node`、`chat`、`conformance`、`bench`）。
   - 保持 `api/`、`sdk/go/`、`sdk/nodesdk/`、`sdk/mobile/`、`examples/` 为独立 Go 子模块，由 `make check-modules` 验证 `GOWORK=off` 构建、零 `internal/*` 导入与零服务端重依赖泄漏。
3. **五层严格单向 `internal/` 架构（由 `scripts/archlint` 强制）**：
   - L0 `internal/platform`：时钟、ID、分片、PostgreSQL 基座、指标、零 PII W3C `traceparent` 追踪与 OTLP 导出、模型提供商注册（`openai`、`anthropic`、`gemini`、`ollama`、`openaicompat`）、实时媒体基础。
   - L1 `internal/kernel`：事件日志与状态归约、工作队列、效果三态账本、运行步进、服务层、目标与授权、审批凭证、沙箱、工件、节点、委托、出站、生命周期与垃圾回收、模型网关、流式分发与回放。
   - L2 `internal/gateway`：`/v2/*` HTTP/SSE API（`httpapi`）、`/v2/connect` 双工通道（`channel`/`wsgateway`）、`/v2/model` 模型网关入口（`modelapi`）、实时通话与语音（`call`/`speech`）。
   - L3 `internal/extensions`：纯 v2 L0 执行/效果/混沌检查台（`console`，由 `-console` 开启）、MCP、A2A、CLI 公共配置与模型选择。
   - L4 `internal/testkit`：纯 v2 确定性模拟器（`sim`）、协议一致性运行器（`conformance`）、端到端测试（`e2e`）与部署/观测测试（`deploytest`）。
4. **代码质量与开源工程标准**：
   - 手写非测试 `.go` 文件控制在 600 行以内，配置结构按职责内聚拆分。
   - 启用 `.golangci.yml` 与 `.github/workflows/ci.yml` 全套门禁（`lint`、`golangci-lint`、`modules`、`web`、`python`、`test-race`、`sim-quick`、`verify`）。
   - 内部注释、ADR 与 `docs/` 继续使用中文；公开 SDK（`sdk/go`、`sdk/python`、`sdk/web`）使用英文 API 文档；根文档提供英文 `README.md` 与中文 `README.zh-CN.md`。
   - 仓库采用 Apache-2.0 许可证，补齐 `CONTRIBUTING.md` 与 `SECURITY.md`。
5. **可观测性、模型生态与 L0 混沌控制台**：
   - `internal/platform/tracing` 保留 ADR-0065 / ADR-0015 的编译期零 PII 保证，并支持 W3C `traceparent` 跨网关、Decider、模型提供商与能力适配器传播及可选 OTLP/HTTP 导出。
   - `internal/platform/model` 内置 OpenAI、Anthropic、Gemini、Ollama 与 OpenAI 兼容/火山引擎实现。
   - `internal/extensions/console` 提供领域无关的 Session/Execution/Fact/Effect 三态账本、设备与沙箱视图及交互式故障注入场景。

## 替代方案与代价

- **继续保留 v1/v2 双轨兼容**：可减少一次性迁移工作，但会导致状态机、测试矩阵、SDK 与文档长期分裂，违背开源纯 L0 内核的清晰定位。
- **保留内置 L1 参考循环在 `internal/` 内**：演示上手看似方便，但会持续诱发 L0/L1 越界与重依赖污染。改用完全不依赖 `internal/*` 的 `examples/` 与 `sdk/{go,python,web}` 作为参考实现，虽需外部进程交互，但能真实证明分层边界成立。
- **代价与升级边界**：历史文档与旧 ADR 中的部分内部路径需要同步更新至五层目录（以 `scripts/docrefs` 为准）；依赖旧 v1 协议或内置 AgentDef 的下游须迁移至 `yanshi.v2` 与外部 Decider 契约。**不支持对存量 v1 事件日志做原地升级**：`internal/platform/pg/migrations/0061_event_schema_version.sql` 为 `events` 增加 `schema_version`（存量行默认 `1`，纯 v2 写入 `2`），`internal/kernel/eventlog/pglog` 读到非 `2` 行时显式 Fail-closed，避免将旧字节误解码为 `v2.Event`；`session_snapshots` 解码失败按缓存未命中退回日志重放；旧库若曾启用 L1 向量记忆表，`internal/platform/pg/migrations/0060_drop_legacy_memory.sql` 在迁移阶段删除遗留表以避免残留不再被 Janitor 擦除的终端用户 PII。

## 重审条件

- 若 `cmd/yanshi` 的 `conformance` 无法覆盖主流外部框架（Go/Python/TypeScript）的新强制协议语义，需补充协议协商字段与一致性用例。
- 若五层 `internal/` 中出现跨层环依赖或某层持续膨胀导致单一职责失效，须先在 `scripts/archlint` 与本 ADR 中复核边界，禁止临时放宽白名单。
- 若 W3C `traceparent` 与 OTLP 导出在生产压测中引起显著延迟或基数失控，重审采样率与批处理配置，但不得引入任何用户正文或 PII 属性。
- 若 `yanshi.v2` 再次出现无法向后兼容的强制安全语义需求，须另立新主版本 ADR（不得破坏 `buf breaking` 契约）。

## 修订注记（2026-12-24）

保留单轨 v2 与五层依赖方向。能力范围与目标绑定、受控派发、派生数据删除屏障和授权决策视图分别按 ADR-0081、0082、0083、0084 执行。效果策略归 `internal/kernel/authority`，该包不得反向依赖 `wiring`。

[archlint](../../scripts/archlint/main.go)对非测试 Go 文件做 AST 检查。仅 `authority` 与 `wiring` 可设置 `ResolveEffect`，仅 `wiring` 可设置 `RecoverCallTools`。适配器及工厂由 `wiring` 或 `cmd/yanshi` 登记，`internal/testkit` 可设置 `EffectAdapters`。禁止 `authority` 与 `wiring` 调用 `ApprovalSummary` 推断策略。
