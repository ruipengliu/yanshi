// Package runtime 是执行纯 yanshi.v2 Execution 的无状态确定性 Worker。
//
// Worker 以 Step 为单位推进：每次 Step 同步完成一件事（认领、递增 ExecEpoch、
// 一次远端 Decider 决策或一次待派发效果推进），内部不启动影响结果的 goroutine，
// 以便确定性模拟测试在任意两步之间注入故障。
package runtime

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/faults"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ScheduleFirer 在到点后原子记录进度与输入，Worker 仅在没有活跃执行时调用。
type ScheduleFirer interface {
	FireSchedule(ctx context.Context, st *session.State, scheduleID string) error
}

// Reporter 把委托派生的子 Session 中 Execution 的终态写回父效果（delegation.Delegator）。
type Reporter interface {
	Report(ctx context.Context, child *session.State) error
	Reconcile(ctx context.Context, child *session.State) (bool, error)
}

// Notifier 处理提醒（由 notify.Notifier 实现）；不得阻塞 Step。
type Notifier interface {
	Notify(ctx context.Context, n notify.Notification)
}

// Config 定义纯 L0 Worker 的装配依赖与超时参数。
type Config struct {
	ID                     string
	Store                  *session.Store
	Queue                  workqueue.Queue
	Targets                target.Registry
	ExecutionLoops         ExecutionLoops
	ExecutionService       ExecutionService
	ExecutionBackoff       time.Duration
	Policy                 *policy.Evaluator
	AcceptRelay            func(string, string) bool
	CurrentCapabilityScope func(context.Context, *session.State) (policy.CapabilityScope, error)
	RecoverCallTools       func(context.Context, *session.State) (bool, error)
	Catalog                *capability.Catalog
	Delegation             Reporter
	Schedules              ScheduleFirer
	ModelGateway           *modelgw.Gateway
	Live                   live.Bus
	LiveEndpoint           string
	Logger                 *slog.Logger
	Tracer                 *tracing.Tracer
	Meter                  *usage.Meter
	Quotas                 *usage.Quotas
	Notify                 Notifier
	NotifyRunsAfter        time.Duration
	Faults                 *faults.Injector

	LeaseTTL        time.Duration
	Heartbeat       time.Duration
	HeartbeatTicker func(time.Duration) (<-chan time.Time, func())
	// MaxTakeovers 限制可推进执行的连续无进展接管，不含首次启动和正常恢复。
	MaxTakeovers       int
	ApprovalTimeout    time.Duration
	MaxModelErrors     int
	StepErrorBudget    time.Duration
	IdleWait           time.Duration
	Idle               *workqueue.IdleGate
	Pool               workqueue.Pool
	DrainTimeout       time.Duration
	QuotaRecheck       time.Duration
	ModerationRetry    time.Duration
	ModerationRetryMax time.Duration
	ModerationWaitMax  time.Duration
}

func (c *Config) defaults() {
	if c.LeaseTTL == 0 {
		c.LeaseTTL = 30 * time.Second
	}
	if c.HeartbeatTicker == nil {
		c.HeartbeatTicker = func(interval time.Duration) (<-chan time.Time, func()) {
			t := time.NewTicker(interval)
			return t.C, t.Stop
		}
	}
	if c.MaxTakeovers <= 0 {
		c.MaxTakeovers = 4
	}
	if c.ApprovalTimeout == 0 {
		c.ApprovalTimeout = time.Hour
	}
	if c.MaxModelErrors == 0 {
		c.MaxModelErrors = 3
	}
	if c.IdleWait == 0 {
		c.IdleWait = 100 * time.Millisecond
	}
	if c.StepErrorBudget == 0 {
		c.StepErrorBudget = 2 * time.Minute
	}
	if c.DrainTimeout == 0 {
		c.DrainTimeout = 20 * time.Second
	}
	if c.NotifyRunsAfter == 0 {
		c.NotifyRunsAfter = 2 * time.Minute
	}
	if c.QuotaRecheck == 0 {
		c.QuotaRecheck = 10 * time.Minute
	}
	if c.ModerationRetry == 0 {
		c.ModerationRetry = 30 * time.Second
	}
	if c.ModerationRetryMax == 0 {
		c.ModerationRetryMax = 10 * time.Minute
	}
	if c.ModerationWaitMax == 0 {
		c.ModerationWaitMax = 6 * time.Hour
	}
	if c.Live == nil {
		c.Live = live.Discard{}
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

type Worker struct {
	cfg             Config
	lease           *workqueue.Lease
	st              *session.State
	renewedMu       sync.Mutex
	renewed         time.Time
	claimStart      time.Time
	execID          string
	execEpoch       uint64
	generationSeq   uint32
	attemptActive   bool
	attemptSpan     *tracing.Span
	modelErrors     int
	pending         *pendingCommit
	failingSince    time.Time
	readDeadline    time.Time
	callToolRetryAt time.Time

	barrierExecID   string
	barrierStateRev uint64
	barrierRetries  int

	killed atomic.Bool
	killMu sync.Mutex
	kill   context.CancelFunc
}

func New(cfg Config) *Worker {
	cfg.defaults()
	if cfg.ModelGateway == nil {
		cfg.ModelGateway = &modelgw.Gateway{Meter: cfg.Meter, Quotas: cfg.Quotas}
		if cfg.Store != nil {
			cfg.ModelGateway.Clock = cfg.Store.Clock
		}
	}
	return &Worker{cfg: cfg}
}

func (w *Worker) ID() string { return w.cfg.ID }

func (w *Worker) now() time.Time { return w.cfg.Store.Clock.Now() }

func (w *Worker) setRenewed(t time.Time) {
	w.renewedMu.Lock()
	w.renewed = t
	w.renewedMu.Unlock()
}

func (w *Worker) lastRenewed() time.Time {
	w.renewedMu.Lock()
	t := w.renewed
	w.renewedMu.Unlock()
	return t
}

// Run 持续执行 Step 直到 ctx 结束，然后优雅停机移交租约。
func (w *Worker) Run(ctx context.Context) {
	stepCtx, cancelStep := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelStep()
	w.killMu.Lock()
	w.kill = cancelStep
	w.killMu.Unlock()
	drain := context.AfterFunc(ctx, func() { time.AfterFunc(w.cfg.DrainTimeout, cancelStep) })
	defer drain()
	defer func() {
		if w.killed.Load() {
			w.endAttempt(tracing.Lost)
			return
		}
		hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := w.Stop(hctx); err != nil {
			w.cfg.Logger.Warn("worker hand-off failed", "worker", w.cfg.ID, "err_code", tracing.ErrorCode(err))
		}
	}()
	for ctx.Err() == nil && !w.killed.Load() {
		if w.lease == nil && w.cfg.Idle != nil {
			var claimed bool
			w.cfg.Idle.Idle(ctx, func() bool {
				did, err := w.claim(stepCtx)
				if err != nil && ctx.Err() == nil {
					w.cfg.Logger.Warn("worker claim failed", "worker", w.cfg.ID, "err_code", tracing.ErrorCode(err))
				}
				claimed = did && err == nil && w.lease != nil
				return claimed
			})
			if !claimed {
				continue
			}
		}
		did, err := w.Step(stepCtx)
		if err != nil && ctx.Err() == nil {
			w.cfg.Logger.Warn("worker step failed", "worker", w.cfg.ID, "err_code", tracing.ErrorCode(err))
		}
		if !did || err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(w.cfg.IdleWait):
			}
		}
	}
}

// Kill 模拟进程崩溃：立即取消当前步，退出时不释放/移交租约。
func (w *Worker) Kill() {
	w.killed.Store(true)
	w.killMu.Lock()
	defer w.killMu.Unlock()
	if w.kill != nil {
		w.kill()
	}
}

func (w *Worker) claim(ctx context.Context) (bool, error) {
	var claimStart time.Time
	if w.cfg.Tracer.Enabled() {
		claimStart = time.Now()
	}
	l, err := w.cfg.Queue.Claim(ctx, w.cfg.ID, w.cfg.LeaseTTL, w.cfg.Pool)
	if errors.Is(err, workqueue.ErrEmpty) {
		metrics.QueueClaims.WithLabelValues("empty").Inc()
		return false, nil
	}
	if err != nil {
		metrics.QueueClaims.WithLabelValues("error").Inc()
		return false, err
	}
	metrics.QueueClaims.WithLabelValues("ok").Inc()
	metrics.QueueWait.WithLabelValues("sessions", l.Class.Priority.String()).Observe(l.Waited.Seconds())
	w.drop()
	w.lease, w.claimStart = l, claimStart
	w.setRenewed(w.now())
	return true, nil
}

// Step 同步推进一件工作；返回 false 表示当前无事可做。
func (w *Worker) Step(ctx context.Context) (bool, error) {
	if w.lease == nil {
		if did, err := w.claim(ctx); !did || err != nil {
			return did, err
		}
	} else if w.now().Sub(w.lastRenewed()) >= w.cfg.LeaseTTL/3 {
		if err := w.cfg.Queue.Renew(ctx, w.lease, w.cfg.LeaseTTL); err != nil {
			w.drop()
			if errors.Is(err, workqueue.ErrLeaseLost) {
				return true, nil
			}
			return false, err
		}
		w.setRenewed(w.now())
	}
	claimStart := w.claimStart
	w.claimStart = time.Time{}

	if w.st == nil {
		start := time.Now()
		st, err := w.cfg.Store.Load(ctx, w.lease.SessionID)
		if err == nil {
			metrics.SessionLoad.WithLabelValues().Observe(metrics.Since(start))
			w.st = st
		}
		if !claimStart.IsZero() {
			outcome := tracing.OK
			if err != nil {
				outcome = tracing.Error
			}
			w.cfg.Tracer.Record(tracing.QueueClaim, claimStart, time.Now(), outcome,
				tracing.Session(w.lease.SessionID), tracing.Worker(w.cfg.ID), tracing.QueueWait(w.lease.Waited))
		}
		if err != nil {
			return w.readFailure(ctx, err)
		}
	} else if w.pending != nil {
		// 丢回包后的第一次重试必须绕过可能滞后的日志头提示。
		if err := w.syncAndNotify(ctx); err != nil {
			return w.readFailure(ctx, err)
		}
		if !w.pending.current(w.st, w.st.Active()) {
			w.pending = nil
		}
	} else if !w.readDeadline.IsZero() || !w.upToDate() {
		if err := w.cfg.Store.Sync(ctx, w.st); err != nil {
			return w.readFailure(ctx, err)
		}
	}
	w.observeAttempt()

	if changed, err := w.recoverCallTools(ctx); changed || err != nil {
		return changed, err
	}
	exec := w.st.Active()
	// 接管还要回查日志尾部，不能让重试前成功的 Sync 重置连续读错预算。
	if exec == nil || w.owns(exec) {
		w.readDeadline = time.Time{}
	}
	if exec == nil {
		pending, failed := w.st.DoneWork()
		if pending != nil {
			handled, err := w.dispatchPendingEffect(ctx, pending.ExecID, nil)
			if handled || err != nil {
				return true, err
			}
			return true, w.parkExecution(ctx, pending, w.now().Add(w.cfg.ApprovalTimeout))
		}
		if failed != nil {
			return true, w.failPostDoneExecution(ctx, failed.ExecID)
		}
		if open := w.st.OpenSchedules(); w.cfg.Schedules != nil && len(open) > 0 && !open[0].NextDue.After(w.now()) {
			err := w.cfg.Schedules.FireSchedule(ctx, w.st, open[0].Created.GetScheduleId())
			if errors.Is(err, session.ErrGone) {
				w.drop()
				return true, nil
			}
			if errors.Is(err, policy.ErrDenied) {
				return true, nil
			}
			return true, err
		}
		if w.st.Created.GetParent() != nil && w.cfg.Delegation != nil {
			if err := w.cfg.Delegation.Report(ctx, w.st); err != nil {
				return true, err
			}
		}
		if !w.callToolRetryAt.IsZero() {
			return true, w.park(ctx, w.callToolRetryAt)
		}
		if until, ok := w.st.NextScheduleDue(); ok {
			return true, w.park(ctx, until)
		}
		// 本轮投影已没有待办。只能确认读到的事件，不能吞掉并发的新输入或普通唤醒。
		w.lease.HandledThrough = w.st.Seq
		return true, w.release(ctx, true)
	}
	// 上一轮结束后若新输入已经到达，交回队尾再认领。保留当前执行内部的连续步骤，
	// 不给尚未开始的新执行写挂起事件，也不消耗它的接管预算。
	if w.execID != "" && exec.ExecID != w.execID {
		if last := w.st.Executions.Get(w.execID); last != nil && last.Status.Terminal() {
			// 新输入可能使上一轮的派发提交冲突。交回队列之前先推进仍然可派发的动作，
			// 不等待外部回执或尚未通过的审批。
			if last.Status == session.ExecutionDone && w.st.Closed == nil && hasDispatchWork(w.st, last, w.now()) {
				handled, err := w.dispatchPendingEffect(ctx, last.ExecID, nil)
				if handled || err != nil {
					return true, err
				}
			}
			return true, w.release(ctx, false)
		}
	}
	if !w.cfg.Pool.Admits(w.st.WorkClass()) {
		return true, w.handOff(ctx, exec, "pool")
	}
	if w.st.Closed != nil {
		return true, w.release(ctx, true)
	}
	if exec.Status == session.ExecutionWaiting {
		now := w.now()
		if wait, until := waitBeforeStart(w.st, exec, now); wait {
			if until.IsZero() {
				until = now.Add(w.cfg.ApprovalTimeout)
			}
			return true, w.parkExecution(ctx, exec, until)
		}
	}
	if !w.owns(exec) {
		return true, w.startExecutionEpoch(ctx, exec)
	}
	ctx = faults.WithSession(ctx, w.st.SessionID)
	err := w.advanceExecution(ctx, exec)
	if err == nil && w.cfg.Faults != nil && w.lease != nil {
		if _, crash := w.cfg.Faults.Take(ctx, faults.WorkerCrash); crash {
			w.cfg.Logger.Warn("injected worker crash", "worker", w.cfg.ID)
			w.drop()
			return true, nil
		}
	}
	if err == nil || ctx.Err() != nil || errors.Is(err, errCommitPending) {
		w.failingSince = time.Time{}
		return true, err
	}
	if w.failingSince.IsZero() {
		w.failingSince = w.now()
	} else if w.now().Sub(w.failingSince) >= w.cfg.StepErrorBudget {
		w.failingSince = time.Time{}
		return true, w.failExecution(ctx, exec, "internal_error")
	}
	return true, err
}

func (w *Worker) recoverCallTools(ctx context.Context) (bool, error) {
	if !w.st.HasCallToolRequests() {
		w.callToolRetryAt = time.Time{}
		return false, nil
	}
	if w.cfg.RecoverCallTools == nil {
		return false, service.ErrExecutionConfiguration
	}
	if w.now().Before(w.callToolRetryAt) {
		return false, nil
	}
	sid := w.st.SessionID
	changed, err := w.cfg.RecoverCallTools(ctx, w.st)
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return true, nil
	}
	w.callToolRetryAt = time.Time{}
	if changed {
		w.st = nil
	}
	if errors.Is(err, service.ErrExecutionConfiguration) {
		return changed, err
	}
	if err != nil {
		now := w.now()
		reason := "error"
		delay := w.cfg.ModerationRetry
		switch {
		case errors.Is(err, usage.ErrExceeded):
			reason = "quota"
			delay = w.cfg.QuotaRecheck
			var exceeded *usage.ExceededError
			if errors.As(err, &exceeded) && exceeded.Period != nil && exceeded.Period.ResetAt.After(now) {
				delay = min(delay, exceeded.Period.ResetAt.Sub(now))
			}
		case errors.Is(err, moderation.ErrUnavailable):
			reason = "moderation"
		}
		w.callToolRetryAt = now.Add(max(delay, time.Millisecond))
		metrics.CallToolRecoveryErrors.WithLabelValues(reason).Inc()
		w.cfg.Logger.Warn("call tool recovery deferred", "session", sid, "worker", w.cfg.ID, "reason", reason)
	}
	return changed, nil
}
