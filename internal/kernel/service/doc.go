// Package service 协调内核写入路径 Session → Execution → Proposal → Effect → Evidence。
// 会话接收输入并驱动执行，提案经权限与披露裁决后提交，效果派发与回执对账以实际证据为准。
// 删除墓碑约束后续读写和派发，物理清理由回收队列异步推进。
//
// Projection 由 session 从权威日志恢复。Service 读取投影，获取时钟、标识和外部策略结果，
// 交给 transition 做确定性决策。Transaction 通过 session.Store 或单会话执行事务提交，
// 将事件与相应的唤醒、提案回执和效果账本写入绑定在一起。并发冲突后按最新投影重新决策。
package service
