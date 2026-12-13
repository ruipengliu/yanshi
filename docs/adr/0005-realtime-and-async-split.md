---
status: accepted
---

# 实时交互（Call）与异步执行（Run）分离

Call 走低延迟媒体通道。日志保留转写、播放证据和关键事件，音频帧留在实时通道。入口 A 把需要调用能力或持久等待的工作交给 Run 执行，结果再回注通话。审批、防重和恢复由执行路径统一处理。

媒体经网关中转（[ADR-0027](0027-call-relayed-through-the-gateway.md)）。流代次、播放证据与三段取消遵循 [ADR-0076](0076-stream-generation-and-playback-evidence.md)。打断音频和中断后台 Run 需要各自的执行证据。

## 重审条件

- 实时模型能在不绕过写日志、审批、调用去重、Memory 写入闸门与内容安全的前提下直接发起 Capability 调用；
- `run_task` 派生与回注的延迟成为评测上可测量的主要瓶颈（`evals/call-*.yaml`）；
- 弱网下的通话质量达不到上线要求（重审媒体通道，见 ADR-0024、ADR-0027）。
