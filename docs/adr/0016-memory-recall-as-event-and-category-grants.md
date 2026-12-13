---
status: accepted
---

# Memory 召回记录为 Event，Grant 按业务线对和类别授权

入口 A 由 L1 选择记忆分类、检索与排序策略。L0 负责隔离、授权、同意、访问审计和擦除屏障（[ADR-0073](0073-kernel-business-layering-and-interaction.md)）。没有嵌入服务时，兼容组件可使用确定性的文本相似度检索。

## 决定

- 召回结果随 `MemoryRecalled` 写入日志，只进入所属 Run 的上下文。若每次组装上下文都重新检索，结果会随记忆变化，破坏回放一致性（ADR-0004）。受管读取另记不含正文的访问记录，供 EndUser 查询。
- Memory 默认只对所属业务线可见。EndUser 可授权另一业务线读取指定类别，可设置到期时间或撤销。逐条授权过于繁琐，整条业务线授权又无法区分偏好、人际关系等类别。授权双方须满足[身份域约束](0064-identity-domains-for-cross-line-grants.md)。
- 每次检索重新核对授权。撤销后停止授权读取，已记入接收方日志的召回仍属于原 Run 的历史。敏感类别还要核对声明方的[单独同意](0022-health-memories-behind-business-line-consent.md)，不能用 Grant 代替。

## 重审条件

多条业务线需要不同分类、EndUser 需要跨所有业务线统一授权，或召回事件成为主要开销时重审。
