---
status: 已接受
---

# 模型调用所有权与准入

## 持久调用控制

按 Session 分片的 `model_streams` 保存受管模型调用的租约、取消与终止证据。HTTP 取消按 Session、执行标识、执行代次、流标识及流代次查找同一条记录。取消请求先提交，再以 PG 通知提示 owner 重查。重复取消沿用首次取消标识、时间和原因，通知遗漏由续租重查兜底。

`owner_epoch` 独立于执行和输出代次。数据库时钟裁决 PG 租约；网关用续租请求发起时刻推导本地发送期限。过期后清扫方通过 CAS 递增 `owner_epoch`，登记取消并一次性结清为 `termination_unknown`。厂商连接与已生成输出随原调用边界结束。只有原所有者在租约有效时可提交终止证据和已知用量。Call 的 owner 正常关闭会话后记录 `ended/owner_closed`。这条本地关闭证据与逐轮的厂商取消回执各自独立。记录结清后保留至 Session 删除，以封住同一代次的重发。

已收到的模型或短语音用量与终态一同记录，按稳定幂等键结清至现有用量账本。清扫方为到期租约和待结清用量独立限批，先封代，再重试尚未确认的用量回执。厂商用量回执丢失时保留未知状态。Call 以 `CallStarted` 事件 ID 关联模型流租约，逐轮计量沿用原幂等键；通话租约及保守 FINAL 沿用 ADR-0076。音频帧和模型增量在发送时只查本地期限。[ADR-0063](0063-loop-model-gateway-and-step-token.md) · [ADR-0076](0076-stream-generation-and-playback-evidence.md)
