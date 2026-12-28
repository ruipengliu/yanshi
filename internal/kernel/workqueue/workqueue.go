// Package workqueue 定义按 Session 发放租约的工作队列。
//
// 队列只负责活性（让某个 Worker 去推进某个 Session），不负责正确性：
// 正确性由 Event 日志的 Attempt fencing 保证。
package workqueue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

var (
	// ErrEmpty 表示当前没有可认领的 Session。
	ErrEmpty = tracing.NewError("workqueue_empty", "workqueue: empty")
	// ErrFull 表示本次有容量限制的唤醒被拒绝，未写入任何事件。
	ErrFull = tracing.NewError("workqueue_full", "workqueue: full")
	// ErrLeaseLost 表示租约已过期并可能已被他人认领。
	ErrLeaseLost = tracing.NewError("workqueue_lease_lost", "workqueue: lease lost")
)

// Priority 是工作的优先级：同一队列中先认领优先级高的工作，同一优先级内按入队顺序。
// 顺序只在一个分片内成立：分片后每个分片一个队列，跨分片没有全局顺序，
// 只保证各分片都有人认领、不饿死。
type Priority int16

const (
	// Background 是长任务：活跃 Run 已经做了很多工作（见 Classify），多半没有人盯着等。
	Background Priority = 0
	// Resumed 是用户刚做出审批或回答的长任务：仍属后台池，但在其中先被认领（恢复名额）。
	// 它不回到交互池，因此不与"每个长任务至多移交一次"冲突。
	Resumed Priority = 1
	// Interactive 是有人在等的工作：新输入、问答、刚开始的 Run。
	Interactive Priority = 2
)

// 长任务的阈值。按已做的工作而不是经过的时间判定：积压时排队久了的新 Run 不应被降级，
// 从挂起恢复的 Run（如用户刚做出审批）也不应因此降级。阈值是代码常量，同一个版本的二进制对同一段日志
// 总是给出同样的类别。
const (
	// LongRunTurns 是 Run 调用模型（回合与上下文压缩）多少次之后被视为长任务。
	LongRunTurns = 6
	// LongRunOutputTokens 是 Run 累计输出多少 token 之后被视为长任务：回合不多、但每回合都很长的 Run
	// （如撰写长文）同样占用 Worker 很久。
	LongRunOutputTokens = 16_000
)

// String 是优先级的名称（指标标签）。
func (p Priority) String() string {
	switch p {
	case Background:
		return "background"
	case Resumed:
		return "resumed"
	case Interactive:
		return "interactive"
	}
	return fmt.Sprint(int16(p))
}

// Class 是工作的类别：所属业务线与优先级。
type Class struct {
	BusinessLine string
	Priority     Priority
}

// UserTag 由服务端从会话的业务线和用户派生。零值不跟踪，禁止用作指标标签。
type UserTag [32]byte

// Bytes 供持久化队列写入，零值对应 SQL NULL。
func (t UserTag) Bytes() []byte {
	if t == (UserTag{}) {
		return nil
	}
	return t[:]
}

// Admission 只随开启新交互执行的决策传递。上限为零时关闭对应检查。
// 两项检查都在会话所在分片、同一工作类别内执行。
type Admission struct {
	// MaxReady 限制同类可认领的会话数量。
	MaxReady int
	// MaxActivePerUser 统计当前用户已接收且尚未办结或停放的会话，含已租出的项。
	MaxActivePerUser int
	UserTag          UserTag
}

func (a Admission) Enabled() bool {
	return a.MaxReady > 0 || a.MaxActivePerUser > 0
}

// Wake 描述本次原子追加。后续普通唤醒保留队列中的用户标记，永远不继承准入检查。
type Wake struct {
	Class Class
	Admission
}

func (w Wake) Validate() error {
	if w.MaxReady < 0 || w.MaxActivePerUser < 0 {
		return errors.New("workqueue: invalid admission limit")
	}
	if (w.MaxActivePerUser > 0) != (w.UserTag != (UserTag{})) {
		return errors.New("workqueue: user limit and tag must be set together")
	}
	return nil
}

// Work 是活跃 Run 已经做的工作；没有活跃 Run 时为零值。
type Work struct {
	// Turns 是模型调用次数：已提交的回合与上下文压缩。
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

// Pool 选择认领哪些类别的工作；零值认领任意工作。
type Pool struct {
	// SessionID 仅供确定性模拟精确认领已选出的候选；生产留空。
	SessionID string
	// BusinessLines 非空时只认领这些业务线的工作。
	BusinessLines []string
	// MinPriority 是认领的最低优先级。
	MinPriority Priority
}

// Admits 报告 c 类的工作是否属于本池。
func (p Pool) Admits(c Class) bool {
	return c.Priority >= p.MinPriority && (len(p.BusinessLines) == 0 || slices.Contains(p.BusinessLines, c.BusinessLine))
}

type Lease struct {
	// Shard 是认领来源，Sharded 区分单库零值；归还不得重新猜测来源。
	Shard     int
	Sharded   bool
	SessionID string
	// Class 是认领时工作的类别。持有者可以改写它：Park 与 Release 以它更新类别。
	Class  Class
	Holder string
	// Token 在每次认领时变化，用于识别租约是否仍属于持有者。
	Token   uint64
	Expires time.Time
	// Waited 是这项工作在被认领之前已可认领多久（排队等待；租约过期后被接管的，从过期时算起）。
	Waited time.Duration
	// HandledThrough 仅用于本次 Release(done=true)，表示已检查到该事件且无待办。
	// 零值不确认任何唤醒。普通入队和该序号以后的唤醒仍须再次领取。
	HandledThrough uint64
}

type Queue interface {
	// Remove 无条件移除键（包括已租出的）：持有者随后的续约与释放得到 ErrLeaseLost。
	// 用于 Session 删除。
	Remove(ctx context.Context, sessionID string) error
	// Enqueue 标记 Session 需要推进，并设置其类别（已在队列中时改用新类别：最近一次入队最了解当前情况）；
	// 幂等。对已被租出的 Session 调用，会使其在 Release(done=true) 或 Park 后仍立即可认领；
	// 对已 Park 的 Session 调用会唤醒它。
	Enqueue(ctx context.Context, sessionID string, class Class) error

	// Claim 在 pool 中认领一个可用或租约已过期的 Session：优先级高的先认领，同一优先级内按入队顺序
	// （分片内有序：分片的实现只保证每个分片内的顺序）。无可认领时返回 ErrEmpty。
	Claim(ctx context.Context, holder string, ttl time.Duration, pool Pool) (*Lease, error)

	// Renew 延长租约；租约已失效时返回 ErrLeaseLost。
	Renew(ctx context.Context, lease *Lease, ttl time.Duration) error

	// Park 归还租约，并使 Session 在 until 之前不可认领，除非期间被 Enqueue 唤醒
	// （租约期间发生的 Enqueue 同样生效，此时 Session 立即可认领）。类别更新为 lease.Class（见 ReturnedClass）。
	Park(ctx context.Context, lease *Lease, until time.Time) error

	// Release 归还租约。done=true 表示 Session 已无待办工作，从队列移除
	// （普通入队或 HandledThrough 未覆盖的唤醒除外）。done=false 表示立即可被他人认领。
	// 类别更新为 lease.Class（见 ReturnedClass）。
	Release(ctx context.Context, lease *Lease, done bool) error
}

// ReturnedClass 是归还租约后项的类别。通常是持有者给的 lease.Class；例外是租约期间有人以 Resumed 入队
// （用户刚做出审批或回答）而持有者给的是 Background：持有者的投影多半还没读到那条审批，按它写回会丢掉恢复名额。
// 名额由下一次 AttemptStarted 消费，那时的入队或归还会把类别降回 Background。
func ReturnedClass(queued, lease Class, enqueuedDuringLease bool) Class {
	if enqueuedDuringLease && queued.Priority == Resumed && lease.Priority == Background && queued.BusinessLine == lease.BusinessLine {
		return queued
	}
	return lease
}

// Depth 是一类工作的积压：可认领（未租出且未挂起，或租约已过期）的工作数，以及其中等得最久的已等多久。
type Depth struct {
	Class      Class
	Ready      int
	OldestWait time.Duration
}

// Stats 是 Queue 的可选接口：按类别统计积压，用于指标与 Submit 准入。实现可能扫描整个队列，调用方应限频。
type Stats interface {
	Depths(ctx context.Context) ([]Depth, error)
}

// Signaler 是 Queue 的可选接口：Ready 返回的通道在可能有新工作入队时收到信号。信号只是提示，
// 可能合并或丢失；挂起到期与租约过期也不会发信号，因此等待者仍须定时轮询兜底。
type Signaler interface {
	Ready() <-chan struct{}
}

// DefaultHorizon 使默认一分钟一次的 Sweep 有多轮重试余量。
const DefaultHorizon = time.Hour

// Deferrer 是远期停放的可选维护接口；Promote 只搬移，不提前唤醒。
// 返回实际搬移数，最多 limit 个；before 是包含端点的到期上限。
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
