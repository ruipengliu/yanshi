---
status: accepted
---

# 定时唤醒与输入来源

2026-12-13 按 [ADR-0073](0073-kernel-business-layering-and-interaction.md) 整理。由业务服务到点重提普通输入，可能让外部内容获得用户原话的权限。L0 负责持久唤醒、来源和授权校验，工具定义、提示文本及业务时间窗口归 L1/L2。

## 决定

1. 定时属于单个 Session，只能在该 Session 中开启 Run。创建时审核输入并确定一次性时间或周期规则。未指定时区时取 Session 时区。创建、取消和触发均记录事件。
2. 队列按最近期限唤醒。有活跃 Run 时等待，触发和对应的 `RunRequested` 同批提交。配额不足不丢弃到期任务，仍由 Worker 执行配额检查。有效定时阻止按空闲关闭。
3. 到期输入标为 `FromSchedule`，保留创建时的来源与数据标签，重新核对当前授权和能力范围。禁止将定时文字视为用户授权。披露被拒时记录跳过并推进定时，不能阻塞其他定时。关闭后仅按 [ADR-0074](0074-session-closed-late-effect-evidence.md) 记录关闭导致的跳过，删除墓碑优先。
4. 冲突后按日志重算。验证到期前后崩溃、错过多次周期、取消、撤回与关闭竞争，避免重复触发或遗漏。见[定时入口](../../internal/service/schedule.go)与[权限测试](../../internal/runtime/schedule_gate_test.go)。

## 重审条件

下一条业务线接入时复核一次性与周期、时区、并发 Run 和超额处理。需要跨 Session 调度或按内容触发时重审。
