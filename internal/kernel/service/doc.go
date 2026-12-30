// Package service 是 L0 内核的 Session 对外协调层：HTTP API、WebSocket 通道与模拟测试
// 客户端统一经由 Service 写入事件日志、裁决受控副作用与执行合规删除。
//
// 为控制复杂度与明确所有权边界，包内代码按以下 3 个核心内聚域 + 1 组可选扩展钩子组织：
//
//  1. 会话与执行协调域（Session & Execution Coordinator）：
//     会话创建与幂等键、输入校验与提交、过载准入、执行状态机与预算/恢复、对话与检查点、可选定时任务。
//     （service.go, session_create*.go, session_control.go, input_*.go, admission.go,
//     execution*.go, budget_recovery.go, conversation.go, checkpoint.go, redo.go, output.go, schedule*.go）
//
//  2. 副作用治理与受控派发域（Effect Governance & Controlled Dispatch）：
//     副作用意图绑定、风险与披露裁决、审批证明、准备/提交/派发、远端执行回执与交互等待。
//     （effect_*.go, controlled_dispatch.go, committed_proposal.go, interaction_effect.go,
//     interactions.go, node_results.go）
//
//  3. 合规与生命周期域（Compliance & Deletion Lifecycle）：
//     会话删除、终端用户注销墓碑与异步清理入队、单独同意（Consent）、来源撤销（Revocation）、可选档位（Tier）。
//     （session_delete.go, deletion_request.go, consent.go, revocation.go, tier.go）
//
//  4. 实时流钩子（Realtime / Call Hooks，可选）：
//     实时双工通话证据、断流恢复与工具桥接（call*.go），仅在启用 realtime 能力时由 L2 网关调用。
//
// 各域通过只读视图（SessionExecDomain / EffectGovernanceDomain / ComplianceDomain）
// 显式界定必选核心依赖与可选扩展依赖，避免在未配置可选存储时静默降级。
package service
