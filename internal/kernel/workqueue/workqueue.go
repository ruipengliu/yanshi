// Package workqueue 定义按 Session 发放租约的工作队列。
//
// 队列只负责活性（让某个 Worker 去推进某个 Session），不负责正确性：
// 正确性由 Event 日志的 Attempt fencing 保证。核心契约直接别名至 spi/storage。
package workqueue

import (
	"context"
	"time"

	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	// ErrEmpty 表示当前没有可认领的 Session。
	ErrEmpty = storage.ErrEmpty
	// ErrFull 表示本次有容量限制的唤醒被拒绝，未写入任何事件。
	ErrFull = storage.ErrFull
	// ErrLeaseLost 表示租约已过期并可能已被他人认领。
	ErrLeaseLost = storage.ErrLeaseLost
)

type (
	Priority  = storage.Priority
	Class     = storage.WorkClass
	UserTag   = storage.UserTag
	Admission = storage.Admission
	Wake      = storage.Wake
	Pool      = storage.WorkPool
	Lease     = storage.WorkLease
	Depth     = storage.WorkDepth
	Queue     = storage.WorkQueue
)

const (
	// Background 是长任务：活跃执行已做了很多工作（见 Classify），多半没有人盯着等。
	Background = storage.PriorityBackground
	// Resumed 是用户刚做出审批或回答的长任务：仍属后台池，但在其中先被认领（恢复名额）。
	Resumed = storage.PriorityResumed
	// Interactive 是有人在等的工作：新输入、问答、刚开始的执行。
	Interactive = storage.PriorityInteractive
)

// 长任务的阈值。按已做的工作而不是经过的时间判定：积压时排队久了的新执行不应被降级。
const (
	// LongRunTurns 是执行推进回合多少次之后被视为长任务。
	LongRunTurns = 6
	// LongRunOutputTokens 是执行累计输出多少 token 之后被视为长任务。
	LongRunOutputTokens = 16_000
)

// Work 是活跃执行已经做的工作；没有活跃执行时为零值。
type Work struct {
	Turns        int
	OutputTokens int64
	// Resume 表示用户刚做出审批或回答，下一个 Attempt 尚未开始。
	Resume bool
}

// Classify 返回推进一个 Session 的工作的类别。
func Classify(businessLine string, w Work) Class {
	p := Interactive
	if w.Turns >= LongRunTurns || w.OutputTokens >= LongRunOutputTokens {
		p = Background
		if w.Resume {
			p = Resumed
		}
	}
	return Class{BusinessLine: businessLine, Priority: p}
}

// ReturnedClass 是归还租约后项的类别。通常是持有者给的 lease.Class；例外是租约期间有人以 Resumed 入队
// （用户刚做出审批或回答）而持有者给的是 Background：持有者的投影多半还没读到那条审批，按它写回会丢掉恢复名额。
func ReturnedClass(queued, lease Class, enqueuedDuringLease bool) Class {
	if enqueuedDuringLease && queued.Priority == Resumed && lease.Priority == Background && queued.BusinessLine == lease.BusinessLine {
		return queued
	}
	return lease
}

// Stats 是 Queue 的积压统计接口（WorkQueue 默认实现）。
type Stats interface {
	Depths(ctx context.Context) ([]Depth, error)
}

// Signaler 是 Queue 的可选接口：Ready 返回的通道在可能有新工作入队时收到信号。
type Signaler interface {
	Ready() <-chan struct{}
}

// DefaultHorizon 使默认一分钟一次的 Sweep 有多轮重试余量。
const DefaultHorizon = time.Hour

// Deferrer 是远期停放的可选维护接口；Promote 只搬移，不提前唤醒。
type Deferrer interface {
	Promote(ctx context.Context, before time.Time, limit int) (int, error)
	Horizon() time.Duration
}

// Inspector 供模拟测试检查队列成员；远期停放也算在队列中。
type Inspector interface {
	Contains(ctx context.Context, sessionID string) (bool, error)
}

// Peeker 只读当前头部候选，供单线程差分模拟合并各库顺序；生产认领不依赖它。
type Peeker interface {
	Peek(ctx context.Context, pool Pool) (*Lease, error)
}
