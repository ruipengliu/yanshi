---
status: accepted
---

# 输出审核故障时可恢复地等待

2026-11-15 修订 [ADR-0021](0021-moderation-before-the-log-fail-closed.md) 的故障处理。审核服务短暂不可用时，不能放行未经审核的内容。持续重试会反复计费，并耗尽长 Run 的出错预算。

## 决定

1. Worker 丢弃未通过审核的回复及其调用，以 `moderation_unavailable` 挂起 Run。等待事件只记录恢复所需的信息，禁止保存待审正文、参数和提供商错误。内容违规、未接受的用户输入另按 ADR-0021 处理。
2. 审核等待与配额挂起分开判断。等待时间跨 Attempt 累计，指数退避，提前唤醒时在期限内重新停放。到期后以新 Attempt 重新生成和送检，仍核对配额。写入助手回复后重置等待计数。超过总上限仍不可用时明确失败。具体时限见[运行时配置](../../internal/runtime/worker.go)，恢复见[等待逻辑](../../internal/runtime/moderation_wait.go)。
3. 每次实际推理各计量一次。重新生成须隔离旧代次草稿，未获采纳的调用不得执行。定时与后台结果触发的 Run 同样处理，子 Run 挂起不延长父调用时限。可信片段读取遇审核故障时返回工具错误，不交付原文。

## 验证与重审

- 用[等待测试](../../internal/runtime/moderation_test.go)、故障注入和[模拟](../../internal/sim/)覆盖等待、恢复、超时及与取消、中断、删除的竞争。核对调用次数、计量、草稿撤回和事件中没有待审内容。
- 若要保存待审结果以减少重算，另立 ADR 明确隔离存储、期限、授权及 [Session 删除](0015-session-deletion-by-physical-removal.md)。
