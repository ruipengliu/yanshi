# 0079. 纯 L0 内核解耦、独立二进制与多模块轻量 SDK 交付

- 状态：已接受
- 日期：2026-12-22
- 相关决策：[0072](0072-kernel-only-repository.md)、[0073](0073-kernel-business-layering-and-interaction.md)、[0074](0074-session-closed-late-effect-evidence.md)、[0076](0076-stream-generation-and-playback-evidence.md)

## 背景

项目目标是建设面向异构外部业务的分布式 Agent 运行时内核（L0），仓库内的演示 Agent、记忆 Schema、审批示例与控制台仅用于开发与验证。此前虽然 [ADR-0073](0073-kernel-business-layering-and-interaction.md) 定义了 L0/L1/L2 分层，但在物理交付与边界上仍存在四类耦合：

1. **装配耦合**：`internal/kernel/wiring` 与 `cmd/yanshi` 静态装配全部 `internal/agent/*`、`internal/adapter/*`、原 pgmemory 包 与 `internal/extensions/console`，无法构建不含业务与控制台的纯 L0 生产二进制。
2. **领域模型泄漏**：L0 依赖 `AgentDef`（含 Prompt/压缩/记忆召回参数）、硬编码 `consent.Health`、反向回调 `stdloop.DeliveredText` / `readaloud.Policy` / `callorch`，并要求部署数据库预装 `pgvector` 扩展以支持 `memories` 表。
3. **跨进程实时能力缺口**：远端 v2 Decider 缺少流式草稿推流通道；实时语音通话（Call）仍通过进程内 `callorch.Orchestrator` 组装。
4. **单 `go.mod` 依赖爆炸**：外部业务若引入公开协议或 SDK，会被迫拉入根模块全部服务端依赖（`pgx`、`minio`、`prometheus`、`jwt`、`golang.org/x/mobile`）。

## 决策

1. **纯 L0 装配与双二进制**：
   - 新增纯 L0 装配包 `internal/kernel` 与独立生产内核二进制 原 yanshi-kernel 二进制（已按 ADR-0080 并入 `cmd/yanshi`），禁止导入 `internal/agent/*`、`internal/adapter/*`、`internal/kernel/wiring`、`internal/extensions/console`、原 pgmemory 包 与 `examples/*`，由 `scripts/archlint` 与 `make check-modules` 静态门禁强制校验。
   - 保留 `cmd/yanshi` 作为单进程开发/演示/评测二进制（`deploy/Dockerfile` 提供 `--target kernel` 与 `--target dev` 两个阶段）。
2. **领域中性的执行目标、授权与声明式同意**：
   - 新增 `internal/kernel/target` 执行目标注册表，L0 只持有路由端点（`decider`、`call.prepare_url`）与不可绕过的硬安全上界（模型白名单、实时模型白名单、能力集、修订上限、调用预算、委托深度/扇出），不承载 Prompt/上下文策略/记忆 Schema。
   - 新增 `internal/kernel/grant` 与 `internal/kernel/grant/pggrant`（`data_grants` 表，按 `end_user` 分片），以不透明 `Scope` 管理跨业务线授权与身份域校验（ADR-0064）。
   - `auth.BusinessLine.Consents` 声明业务线启用的同意种类，L0 内核移除 `Health` 硬编码；`internal/gateway/speech` 与 `internal/kernel/delegation` 提供领域中性的 `OutputDelivered` 默认文本提取与朗读选择，不再强制回调 `stdloop`/`readaloud`。
3. **纯 L0 数据库零 `pgvector` 依赖**：
   - `internal/platform/pg` 提供 `KernelMigrationsFS()` / `MigrateKernel()` / `PendingKernel()`，自动排除仅旧开发模式使用的向量记忆迁移，使 原 yanshi-kernel 二进制（已按 ADR-0080 并入 `cmd/yanshi`） 可在标准 PostgreSQL 上直接运行。
   - 向量记忆能力以独立业务侧适配器示例 `examples/adapters/memory` 交付，自带 `pgvector` SQL 迁移并响应 L0 Outbox 的 `consent_revoked` / `end_user_deleted` 信封级联清除。
4. **跨进程流式决策与实时通话**：
   - `internal/kernel/decider` 与 `internal/kernel/runtime/execution_v2.go` 支持 `POST /decide` 返回 `application/x-ndjson`（逐行 `DraftDelta` + 终行 `Proposal`），由 Worker 独占流代次、披露门禁与 `StreamCancelled`（ADR-0013、0076）。
   - `internal/gateway/call/remote.go` 实现 `RemoteOrchestrator` 跨进程调用 `POST /v2/call/prepare`（`api/yanshi/v2`），并提供 `ApplyStreamCommand` 支持标准流指令回传。
5. **Monorepo 多模块轻量交付（Go 1.24+）**：
   - 拆出独立子模块：`api/`（`github.com/ruipengliu/yanshi/api`，含 `jcs`、`yanshi/v1`、`yanshi/v2`，外部依赖仅 `google.golang.org/protobuf`）、`sdk/go/`（含 `kernel`、`orchestrator`、`outbox`，外部依赖仅 `api` 与 `protobuf`）、`sdk/nodesdk/`、`sdk/mobile/`（迁出 `gobind`/`gomobile` 工具指令）与 `examples/`（仅依赖公开 `api` 与 `sdk/go`）。
   - 所有子模块均须在 `GOWORK=off` 下独立编译测试，并通过 `make check-modules` 审计无服务端重依赖泄漏。

## 后果

- 异构外部业务只需部署 `yanshi-kernel`（搭配标准 PostgreSQL）并引入 `github.com/ruipengliu/yanshi/api` + `github.com/ruipengliu/yanshi/sdk/go` 即可跨进程接入，零内核源码耦合。
- 根仓库保持单进程开发与现有 `internal/testkit/sim`、评测及 e2e 回归能力，不破坏已有确定性与一致性不变量。

## 重审条件

- 当所有旧 v1 演示与评测彻底迁移至独立 L1 进程与 `yanshi.v2` 事件模型后，可进一步在后续主版本中移除 原 v1 协议目录（已按 ADR-0080 退役） 与旧 `internal/kernel/wiring` 装配路径。
