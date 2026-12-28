// Package eventlog 定义 Session Event 日志的存储契约。
//
// 每个 Session 一条只追加日志，seq 从 1 开始连续递增。实现必须通过
// eventlogtest.Run 的一致性测试。
package eventlog

import (
	"context"
	"errors"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrConflict 表示 Append 时日志末尾已不是 expectedSeq。
var ErrConflict = tracing.NewError("eventlog_conflict", "eventlog: append conflict")

// ErrInvalidPage 表示读取不满足归属、序号或数量约束，不能发布其中任何事件。
var ErrInvalidPage = tracing.NewError("eventlog_invalid_page", "eventlog: inconsistent event page")

// ErrGone 表示会话已被删除，不能再追加新事件。
var ErrGone = lifecycle.ErrGone

type Log interface {
	// Append 原子地追加 events 与已由合法投影派生的 envelopes，仅当日志末尾 seq 等于 expectedSeq 时成功。
	// 批次必须非空。追加时须同时核验会话墓碑和 scope 中的本库用户屏障，事务包装层必须原样转交归属。
	// 信封必须属于同一 Session、同一批事件。本库事务只能全部提交或全部回滚。
	// 若提交回包丢失或异库归属复查失败，调用方不能假定未提交，须按幂等标识核对事实。
	// 实现为每个事件设置 session_id 与 seq（会修改入参），返回新的末尾 seq。
	// 追加后事件视为不可变，调用方不得再修改。
	Append(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error)

	// Read 按顺序返回 seq > after 的事件，最多 limit 条；limit <= 0 表示不限。
	// 返回的事件不可修改。
	Read(ctx context.Context, sessionID string, after uint64, limit int) ([]*v2.Event, error)

	// Wait 阻塞直到日志末尾 seq > after，或 ctx 结束；返回当前末尾 seq。
	Wait(ctx context.Context, sessionID string, after uint64) (uint64, error)

	// Delete 物理删除整个 Session 的日志。只能在 Session 已有删除记录、
	// 不再有任何写入方之后调用；之后该 Session 视为空日志。
	Delete(ctx context.Context, sessionID string) error
}

// ValidateAppend 防止事务错误地把其他 Session 或批次的信封带入。
func ValidateAppend(scope lifecycle.Scope, expectedSeq uint64, count int, envelopes []outbox.Envelope) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	if count <= 0 {
		return errors.New("eventlog: empty append")
	}
	for _, e := range envelopes {
		if err := outbox.Validate(e); err != nil {
			return err
		}
		if e.SessionID != scope.SessionID || e.Kind == outbox.SessionDeleted || e.Seq <= expectedSeq || e.Seq-expectedSeq > uint64(count) {
			return errors.New("eventlog: envelope outside event batch")
		}
	}
	return nil
}

// Contiguous 检查未裁剪的原始页，必须在过滤公开事件或复用缓存之前调用。
func Contiguous(rows []*v2.Event, sessionID string, after uint64) bool {
	for _, e := range rows {
		after++
		if after == 0 || e.GetSessionId() != sessionID || e.GetSeq() != after {
			return false
		}
	}
	return true
}

// ReadPage 在整页通过归属、序号和数量校验后返回原始事件。已知日志头的读者另行判断缺页。
func ReadPage(ctx context.Context, l Log, sessionID string, after uint64, limit int) ([]*v2.Event, error) {
	rows, err := l.Read(ctx, sessionID, after, limit)
	if err != nil {
		return nil, err
	}
	if (limit > 0 && len(rows) > limit) || !Contiguous(rows, sessionID, after) {
		return nil, ErrInvalidPage
	}
	return rows, nil
}

// ReadAll 读取 seq > after 的全部事件。
func ReadAll(ctx context.Context, l Log, sessionID string, after uint64) ([]*v2.Event, error) {
	return ReadPage(ctx, l, sessionID, after, 0)
}

// CheckHead 校验调用者投影的锚点仍是实际日志尾。HeadHint 可能滞后，不能用于外发授权。
// 日志从 1 连续递增，同时读取锚点和紧随的一条，防止把已清理的空日志误判为未变化。
func CheckHead(ctx context.Context, log Log, sid string, expected uint64) error {
	if log == nil {
		return errors.New("eventlog: missing log")
	}
	after := expected
	if expected > 0 {
		after--
	}
	tail, err := log.Read(ctx, sid, after, 2)
	if err != nil {
		return err
	}
	if expected == 0 && len(tail) == 0 {
		return nil
	}
	if len(tail) != 1 || tail[0].GetSeq() != expected || tail[0].GetSessionId() != sid {
		return ErrConflict
	}
	return nil
}

// HeadHinter 是 Log 的可选接口：不访问存储就给出日志末尾 seq 的提示。提示可能滞后（新提交的通知尚未到达），
// 但不会超前；ok 为 false 表示不知道。调用方据此跳过不必要的读取，滞后由追加时的乐观并发冲突兜底。
type HeadHinter interface {
	HeadHint(sessionID string) (head uint64, ok bool)
}

// ProjectionDelta 区分进程内投影的锚点与持久化快照的水位。
// SnapshotSeq 只用于判断何时写回缓存，不能作为事件重放起点。
type ProjectionDelta struct {
	Events      []*v2.Event
	SnapshotSeq uint64
	AnchorOK    bool
	Deleted     bool
}

// DeletionGuard 由能在读取时核对墓碑，或在写入时与墓碑串行化的存储实现。
// 必须覆盖传入的删除记录。同类型但不同连接池不能相互代替。
type DeletionGuard interface {
	CoversDeletions(lifecycle.Deletions) bool
}

// Visibility 仅对这次读取生效。Live 只包含本次在同一存储核实的身份，
// 读者必须与重放后会话的实际归属逐项比对。空值表示仍需独立检查。
type Visibility struct {
	Deleted bool
	Live    lifecycle.Scope
}

type Projection struct {
	Snapshot *v2.SessionSnapshot
	Events   []*v2.Event
	Visibility
}

// ProjectionLoader 是 Log 的可选单 RTT 读取扩展：
// LoadProjection 在单次查询中返回墓碑状态、可选快照及锚点之后的事件；
// SyncProjection 在单次查询中校验会话与用户墓碑、槽位围栏与已知锚点，并返回增量事件。
type ProjectionLoader interface {
	DeletionGuard
	LoadProjection(ctx context.Context, sessionID string, includeSnapshot, skipIfDeleted bool) (Projection, error)
	SyncProjection(ctx context.Context, scope lifecycle.Scope, afterSeq uint64) (ProjectionDelta, error)
}

// WakingLog 在追加的同一事务中把 Session 放入工作队列。外部写入（输入、审批、回答、
// Node 结果）之后必须有 Worker 推进 Session；追加与入队分两步时，二者之间崩溃会使 Run 停在原地，直到下一次输入。
//
// 实现只能把与自己同一存储的日志与队列组合起来（memlog 与 memqueue、pglog 与 pgqueue），
// 不能退回"先追加、再入队"两步：没有原子实现就不提供 WakingLog。实现必须通过 eventlogtest.RunWaking。
type WakingLog interface {
	// AppendAndEnqueue 与 Log.Append 相同，追加成功时在同一事务中以 wake.Class 入队（语义同 workqueue.Queue.Enqueue）：
	// 二者同时生效或同时不生效。冲突时先返回 ErrConflict 以便重算。容量不足返回 workqueue.ErrFull。
	// 所有追加必须包含事件。启用准入时，检查与写入之间不允许其他受限请求抢占名额。
	AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, expectedSeq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error)
}
