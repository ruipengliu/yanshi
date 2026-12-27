// Package eventlog 定义 Session Event 日志的存储契约。
//
// 每个 Session 一条只追加日志，seq 从 1 开始连续递增。实现必须通过
// eventlogtest.Run 的一致性测试。
package eventlog

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/internal/kernel/outbox"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
)

// ErrConflict 表示 Append 时日志末尾已不是 expectedSeq。
var ErrConflict = errors.New("eventlog: append conflict")

type Log interface {
	// Append 原子地追加 events 与已由合法投影派生的 envelopes，仅当日志末尾 seq 等于 expectedSeq 时成功。
	// 信封必须属于同一 Session、同一批事件；任何失败不得留下事件或信封。
	// 实现为每个事件设置 session_id 与 seq（会修改入参），返回新的末尾 seq。
	// 追加后事件视为不可变，调用方不得再修改。
	Append(ctx context.Context, sessionID string, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error)

	// Read 按顺序返回 seq > after 的事件，最多 limit 条；limit <= 0 表示不限。
	// 返回的事件不可修改。
	Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v2.Event, error)

	// Wait 阻塞直到日志末尾 seq > after，或 ctx 结束；返回当前末尾 seq。
	Wait(ctx context.Context, sessionID string, after uint64) (uint64, error)

	// Delete 物理删除整个 Session 的日志。只能在 Session 已有删除记录、
	// 不再有任何写入方之后调用；之后该 Session 视为空日志。
	Delete(ctx context.Context, sessionID string) error
}

// ReadAll 读取 seq > after 的全部事件。
func ReadAll(ctx context.Context, l Log, sessionID string, after uint64) ([]*v2.Event, error) {
	return l.Read(ctx, sessionID, after, 0)
}

// HeadHinter 是 Log 的可选接口：不访问存储就给出日志末尾 seq 的提示。提示可能滞后（新提交的通知尚未到达），
// 但不会超前；ok 为 false 表示不知道。调用方据此跳过不必要的读取，滞后由追加时的乐观并发冲突兜底。
type HeadHinter interface {
	HeadHint(sessionID string) (head uint64, ok bool)
}

// ProjectionLoader 是 Log 的可选单 RTT 读取扩展：
// LoadProjection 在单次查询中返回墓碑状态、可选快照及锚点之后的事件；
// SyncProjection 在单次查询中校验墓碑、槽位围栏与已知锚点，并返回增量事件。
type ProjectionLoader interface {
	LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (snap *v2.SessionSnapshot, events []*v2.Event, deleted bool, err error)
	SyncProjection(ctx context.Context, sessionID string, afterSeq uint64) (events []*v2.Event, anchorOK, deleted bool, err error)
}

// WakingLog 在追加的同一事务中把 Session 放入工作队列。外部写入（输入、审批、回答、
// Node 结果）之后必须有 Worker 推进 Session；追加与入队分两步时，二者之间崩溃会使 Run 停在原地，直到下一次输入。
//
// 实现只能把与自己同一存储的日志与队列组合起来（memlog 与 memqueue、pglog 与 pgqueue），
// 不能退回"先追加、再入队"两步：没有原子实现就不提供 WakingLog。实现必须通过 eventlogtest.RunWaking。
type WakingLog interface {
	// AppendAndEnqueue 与 Log.Append 相同，追加成功时在同一事务中以 wake.Class 入队（语义同 workqueue.Queue.Enqueue）：
	// 二者同时生效或同时不生效。冲突时先返回 ErrConflict 以便重算。容量不足返回 workqueue.ErrFull。
	// 有容量限制的唤醒必须包含事件，检查与写入之间不允许其他受限请求抢占名额。
	AppendAndEnqueue(ctx context.Context, sessionID string, expectedSeq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error)
}
