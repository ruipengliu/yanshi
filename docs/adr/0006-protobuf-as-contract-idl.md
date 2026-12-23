---
status: accepted
---

# 以 Protobuf 作为跨端与存储契约

> **边界补充（2026-11-29，[ADR-0073](0073-kernel-business-layering-and-interaction.md)）**：契约遵循“信封透明、载荷不透明”，不在 L0 proto 中继续固化业务卡片组件或领域 Schema；通信协议、业务状态与能力语义分别版本化，未知可选字段允许忽略，**未知强制约束、效果类型或授权语义必须拒绝执行（Fail-closed）**。

Event 及其多模态内容块用 Protobuf 定义（`proto/yanshi/v2`（原 v1 已按 ADR-0080 退役）），同时作为日志存储格式和跨端传输格式（对外 HTTP 用 protojson）。选择它而非手写 JSON Schema，是因为端侧 SDK 将覆盖 iOS、Android、桌面多种语言，需要可生成代码、可机器检查向后兼容（`buf breaking`）的契约；这也让 Agent 开发者修改契约时有工具兜底。生成代码随仓库提交，构建不依赖 protoc。

## 重审条件

（2026-11-14 补充）任一出现即重新评估：

- 新增的端平台没有可用的 protobuf 代码生成；
- `buf breaking` 无法表达、只能靠破坏性变更完成的契约修改反复出现；
- 日志存储需要列式或分析查询，protobuf 的存储格式成为瓶颈。
