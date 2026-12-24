---
status: accepted
---

# Session 数据以物理删除方式清除

- **相关决定**：[ADR-0074](0074-session-closed-late-effect-evidence.md)、[ADR-0083](0083-crash-safe-erasure-and-derived-data-barriers.md)。

> **边界补充（2026-11-29，[ADR-0073](0073-kernel-business-layering-and-interaction.md)）**：继续坚持“先封锁受管访问、再后台物理清除”及如实写明备份窗口证据边界；按新架构，增补(1) 对外部提供方/存储清除结果的显式追踪证据；(2) 原文删除或更正时，按依赖关系级联失效受影响的有损摘要检查点，避免原文已删而摘要仍可召回。

删除对话、注销账号、保留期到期或原文擦除时，先写 Session 删除墓碑封锁访问，再由 Janitor 从各存储物理清理。墓碑保留 Session、业务线、原因、请求关联和清理时间，不含 EndUser 标识。保留期到期和原文擦除对既有 Memory 的处理见 [ADR-0052](0052-attested-results-and-provenance.md) 与 [lifecycle.KeepsMemory](../../internal/kernel/lifecycle/lifecycle.go)。

我们没有选择加密销毁（crypto-shredding：每个 Session 或 EndUser 一把数据密钥，删除时只销毁密钥）。它的优势是备份中的副本也会立即失效。但它要求每次读写都加解密，还需要一个与数据库备份隔离的密钥存储；私有化环境不一定有 KMS，而密钥如果和数据一起备份，就失去了意义。物理删除的代价是：备份中的副本要到备份过期才会消失，这一点必须写进部署文档。

## Consequences

- 关闭停止新执行，仍可按 [ADR-0074](0074-session-closed-late-effect-evidence.md) 接收限定事件。删除墓碑优先，不能因迟到证据重建账本。
- 通过可重建的 Session 索引按 EndUser 查找会话。
- 所有写入入口都要检查删除记录，防止删除过程中有数据"复活"；模拟测试需要覆盖这些竞争。

## 重审条件

- 合规要求备份中的副本即时失效；
- 出现须在一个 Session 内部分删除的法定要求（与 ADR-0004 一并重审）；
- 物理删除的速度跟不上删除请求的规模（Janitor 积压持续增长）。

## 修订注记（2026-12-24）

保留先封锁、后清扫及备份过期边界。投影快照写入与清扫按 Session 互斥，插入和更新均在数据库内检查持久墓碑。即使迟到写入方未及执行写后复查就崩溃，清扫完成后也不会留下它写入的快照。
