# 领域术语表（Glossary）

本表固定 Yanshi 纯 L0 内核的权威术语，确保代码标识符、协议定义（`proto/yanshi/v1/`）、SPI 与运维文档使用同一套概念模型。

| 术语 | 定义与边界 |
| --- | --- |
| **Session** | 单条只追加、序号（`seq`）单调递增的持久化事实历史，归属于单一 `(business_line, end_user)` 并锁定初始目标引用。 |
| **Execution** | Session 内由一次输入触发的完整运行实例（`exec_id`），通过单调递增的 `exec_epoch` 对在途 Worker 施加围栏隔离。 |
| **Target** | 领域中立的执行目标配置，声明外部 Decider 端点、能力白名单、修订上限、委托深度/扇出上界；不含 Prompt 或业务编排逻辑。 |
| **Decider** | 外部决策服务，实现 `POST /negotiate` 与 `POST /decide`（单次 JSON 或流式 NDJSON），消费内核提供的连续事实窗口并返回 `Proposal`。 |
| **Proposal** | Decider 基于 `facts_through` 与 `expected_state_rev` 提交的不可变下一步提案，受 `CommitBarrier` 与 `MandatoryConstraint` 约束。 |
| **Effect** | 经内核策略与审批门控授权的受控外部动作（含输出、能力调用、交互、定时、委托子执行、取消六类），以稳定的 `effect_id` 建账。 |
| **Evidence** | 由外部适配器或受控路径写回的外部执行结果回执与摘要；对账到期仍无法确认时诚实记录为 `OUTCOME_KNOWLEDGE_UNKNOWN`。 |
| **ApprovalProof / ExecutionProof** | 由内核 Ed25519 密钥签发、经 RFC 8785 JCS 绑定参数与安全投影摘要的短时 JWT；前者证明人工批准，后者绑定单次受控投递。 |
| **SafetyProjection** | 随意图提交并参与摘要绑定的安全视图（收件人、载荷摘要、可见文本、工件引用与外部 HTTPS URL），供审批人与披露策略核验。 |
| **DataLabels / Taint** | 随事实单调累积的数据标签与污点上限（如 `untrusted_external`、`third_party`），在披露与能力下发前由 L0 策略执行安全失败校验。 |
| **Outbox** | 基于事务水位单调推进的可靠出站事件流，支持分区发现、按游标续传、PITR 世代轮转（`rotate-epoch`）与完整恢复协议。 |
| **Sealed Archive** | 封存至冷对象存储的不可变前缀事件段（含 SHA-256 与锚点事件），在热日志裁剪后仍保证逻辑历史透明回溯与 Fail-Closed 校验。 |
| **Node** | 通过 `/v1/connect` WebSocket 接入的端侧设备节点，暴露本地能力并维护持久化调用账本（`NodeLedger`）与受控投递围栏。 |
| **BusinessLine** | 隔离与策略配置单元，定义 JWT/OIDC 验签、身份域、客户端路由访问策略与 Janitor 保留规则。 |
| **SPI** | 位于 `spi/` 的中立公开扩展接口层（仅依赖标准库与 `api/`），供内置与私有云策略平等接入 `server.Registry`。 |
