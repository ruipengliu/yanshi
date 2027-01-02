# 架构总览与验证映射

本文档给出 Yanshi L0 执行内核的分层边界、纯核心与形式化规约的对应关系，以及接口面积门禁的组织方式。具体类型与接口签名始终以代码、`proto/yanshi/v1/` 与自动化测试为唯一事实源。

## 五层单向依赖

仓库内的核心代码遵循由 [scripts/archlint/main.go](../scripts/archlint/main.go) 强制校验的单向依赖层级：

```mermaid
flowchart TB
  Core["internal/kernel/core (零 I/O 纯函数内核)"]
  Kernel["internal/kernel (session / effect / policy / service / runtime)"]
  SPI["spi/ (公开存储、总线与策略契约) + spi/memstore (纯内存参考引擎)"]
  Optional["可选能力模块 (node / outbox / janitor / spi/memstore/filestore)"]
  Server["server/ (Registry / CapabilityModule / Profile / CLI)"]
  Gateway["internal/gateway (HTTP / WS / SSE)"]
  SDK["sdk/go · sdk/python · sdk/web (跨语言薄 SDK)"]

  Gateway --> Kernel
  Server --> Gateway
  Server --> Optional
  Server --> SPI
  Kernel --> Core
  Kernel --> SPI
  Optional --> SPI
  SDK -.->|"api/yanshi/v1 & testdata/"| Gateway
```

核心隔离红线（均由 `scripts/archlint` 自动门禁守护）：

1. **纯核心零依赖**：`internal/kernel/core` 仅允许依赖 Go 标准库、`api/`、`google.golang.org/protobuf` 与纯内存数据结构 `github.com/tidwall/btree`，禁止导入 `context`、存储、网络、文件系统、日志或任何 `internal/platform` 包，且禁止硬编码上层产品命名（`mcp_`、`sbx_`、`@agent`、`sandbox`）。
2. **纯内存参考引擎与单一存储代数**：`spi/memstore` 禁止导入 `os`、`syscall`、`path/filepath`、`hash/crc32`；单目录持久化（Snapshot + CRC32C WAL + POSIX flock）独立位于 `spi/memstore/filestore`。内置与第三方存储驱动统一暴露 `spi/storage.CoreStores` 与声明式单会话事务契约（只读 `SessionView`、`SessionCommit`、`SessionTx`）。
3. **可选能力不反向侵入内核且网关与驱动彻底解耦**：核心内核包（`core`、`session`、`effect`、`policy`、`eventlog`、`workqueue`、`service`、`runtime`）不得反向导入 `node`、`outbox`、`janitor` 等可选能力模块；`internal/gateway` 禁止导入 `internal/platform/pg` 或 `github.com/jackc/pgx`；进程内扩展统一通过 `server.CapabilityModule`（经 `ModuleContext` 获取 `Stores`、`Blobs`、`Secrets`、`Lifecycle` 与 `MountHTTP`）注册挂载，全部内置策略经泛型 `server.Registry` 以标准 SPI 工厂装配。
4. **最小核可独立运行**：`internal/kernel/wiring/minimal_profile_test.go` 证明在零可选存储（无 Outbox、Node、Archive、JanitorQueue、Snapshots、ArtifactMeta）下，L0 内核仍能完整执行 `Session → Input → Proposal → Approval → Dispatch → Timeout → Reconcile → Close → Delete`。

## 纯核心与 TLA+ 形式化规约映射

| 核心不变量 / 规约 | 形式化模型 | 纯核心与实现落点 | 自动化验证 |
| --- | --- | --- | --- |
| 连续单调日志与墓碑防复活 | [EventLogTombstone.tla](specs/EventLogTombstone.tla) | `internal/kernel/eventlog`、`internal/kernel/lifecycle`、`spi/memstore` | `make specs`、`make trace-validate`、`spi/storagetest` |
| 受控副作用至多执行一次与诚实结果收敛 | [EffectLifecycle.tla](specs/EffectLifecycle.tla) | `internal/kernel/core/effect_lifecycle.go`、`internal/kernel/effect`、`sdk/go/adapter` | `make specs`、`make trace-validate`、`testdata/effects/outcomes.json` |
| 执行代次围栏、提交屏障与幂等提案重放 | [ExecutionBarrier.tla](specs/ExecutionBarrier.tla) | `internal/kernel/core/execution.go`、`internal/kernel/core/proposal.go`、`internal/kernel/service` | `make specs`、`make trace-validate`、`internal/testkit/sim` |
| 无间隙出站水位与世代轮换 | [OutboxWatermark.tla](specs/OutboxWatermark.tla) | `internal/kernel/outbox`、`internal/kernel/outbox/pgoutbox` | `make specs`、`make trace-validate`、`testdata/outbox/` |
| 封存冷归档与零无主冷对象账本 | [SealedArchive.tla](specs/SealedArchive.tla) | `internal/kernel/session/archive.go`、`internal/kernel/eventlog/pglog/archive.go`、`internal/kernel/janitor` | `make specs`、`make trace-validate`、`internal/testkit/sim` |

## 单一事实源与接口面积棘轮

- **跨语言契约向量（`testdata/`）**：`testdata/jcs/`、`testdata/control/`、`testdata/decider/`、`testdata/adapter/`、`testdata/outbox/`、`testdata/effects/outcomes.json`、`testdata/errors/codes.json` 与 `testdata/workflow/transitions.json` 同时在 Go、Python 与 TypeScript 测试套件中校验，防止跨语言语义漂移。
- **表面积棘轮门禁（`scripts/archlint/budget.json`）**：持续计量 HTTP 路由数、Event `oneof` 变体数、`spi/` 与 `sdk/go/` 导出符号数、YAML 配置键数以及内核与纯核心非测试代码行数，确保新功能默认通过替换或收敛实现，不发生静默膨胀。
