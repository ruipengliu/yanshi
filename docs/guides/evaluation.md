# 协议一致性、回放与业务评测边界

自 [ADR-0080](../adr/0080-pure-l0-v2-single-track-and-five-layer-architecture.md) 起，`yanshi` 仓库保持 100% 纯 L0：绑定提示词、YAML AgentDef 与跨系列 LLM 打分器的业务评测集已迁至业务仓库；内核仓库聚焦于**协议一致性验证、确定性模拟与事件日志回放**。

## 1. L0 内核提供什么

| 能力 | 入口 | 用途 |
|---|---|---|
| 外部 Decider 协议一致性套件 | `yanshi conformance`（`internal/testkit/conformance`） | 验证任意 Go/Python/TypeScript v2 Decider 的协商、流式草稿、幂等重试、多轮接续与 `step_token` 模型网关鉴权 |
| 确定性故障模拟 | `internal/testkit/sim`（`make sim-quick` / `make sim`） | 在内存、单库 PostgreSQL 与多分片 PostgreSQL 上按种子注入崩溃、分区、乱序与丢失回执，校验不变量与差分一致性 |
| 确定性事件日志回放 | `internal/kernel/replay` | 离线回放不可变 `Event` 日志，用于回归分析与因果审计 |
| 形式化验证 | `docs/formal-verification/`（`make verify`） | 用 Quint / Apalache 检查删除复查、迁槽、统一提交与三态效果账本、擦除预算和播放窗口 |
| 零 PII 因果追踪 | `internal/platform/tracing` | 提供 W3C `traceparent` 传播与 `biz_version` 染色，只含 ID、枚举、计数与耗时（ADR-0065） |

## 2. 运行外部 Decider 一致性套件

启动实现 `/negotiate` 与 `/decide` 的 v2 Decider 服务后运行：

```bash
go run ./cmd/yanshi conformance -decider-url http://127.0.0.1:9090
```

一致性套件会依次验证：
- `negotiate`：协议主版本 `2`、担保档位 `TIER_L0_MEDIATED` 与未知强制语义拒绝；
- `single_turn_execution`：流式增量（NDJSON）与终局 `Proposal` 提交；
- `idempotent_decide_replay`：相同 `(exec_id, exec_epoch, state_rev)` 重放得到一致的 `proposal_id`；
- `multi_turn_followup`：多轮事实增量读取与游标推进；
- `step_token_model_gate`：短期 `step_token` 转发至 `/v2/model` 网关并保留 `traceparent`。

Python SDK 测试（`sdk/python/tests`）已内建对真实 `yanshi conformance` 子进程的联调校验。

## 3. 业务线如何在 L2 开展效果评测

按照 [ADR-0018](../adr/0018-evaluation-with-fixed-suites-and-cross-family-judge.md) 与 [ADR-0073](../adr/0073-kernel-business-layering-and-interaction.md)，业务仓库可在 L2 自行维护：
- 领域评测集（对话、工具调用、审批边界、安全回归）；
- 与被测模型不同系列的 LLM Judge 打分器；
- 通过 `yanshi serve` + `/v2/sessions` 提交测试流量，并借助 `biz_version` 与 W3C `traceparent` 关联每轮执行证据与成本计量；
- 通过 `internal/extensions/console`（`-console -faults`）对关键链路开展交互式混沌演练。
