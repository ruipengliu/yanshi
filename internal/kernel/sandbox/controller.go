package sandbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// Controller 是沙箱外的受信组件：认领沙箱、领取其 Inbox 中的调用、
// 在沙箱内执行并回写结果。与 Worker 一样以 Step 推进，以便确定性模拟。
type Controller struct {
	ID       string
	Queue    workqueue.Queue // 沙箱队列，键为沙箱 Node ID
	Hub      *node.Hub       // 提供 Inbox 与结果回写
	Provider Provider
	Activity Activity
	Ledger   Ledger // 共享存储，使任一控制器都能接管
	// 接收端只持验签公钥。复核通过后才可在共享账本上认领。
	Verifier          adapter.ProofVerifier
	ExecutionVerifier adapter.ExecutionProofVerifier
	CheckExecution    func(context.Context, *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error)
	RequireControlled bool
	// Artifacts 用于工作区与工件之间的导入导出。
	Artifacts *artifact.Service
	// Lifecycle 非 nil 时，创建沙箱后复查 Session 是否已关闭或删除，是则销毁。
	Lifecycle *lifecycle.Guard
	// Meter 非空时按执行时长记录用量（需要 Lifecycle 的索引查得 Session 的归属）。
	Meter  *usage.Meter
	Clock  clock.Clock
	Logger *slog.Logger
	Tracer *tracing.Tracer

	LeaseTTL time.Duration
	// Heartbeat > 0 时在执行期间续约（真实时间）；模拟测试置 0。
	Heartbeat time.Duration
	// IdleTTL 是沙箱空闲多久后回收计算资源。
	IdleTTL  time.Duration
	IdleWait time.Duration
	// Idle 非空时，同一进程的控制器共享它：空闲时至多一个控制器轮询沙箱队列。
	Idle *workqueue.IdleGate

	lease       *workqueue.Lease
	lastRenewed time.Time
	lastReap    time.Time
	activeMu    sync.Mutex
	active      map[string]int
}

func (c *Controller) enterActive(id string) func() {
	c.activeMu.Lock()
	if c.active == nil {
		c.active = map[string]int{}
	}
	c.active[id]++
	c.activeMu.Unlock()
	return func() {
		c.activeMu.Lock()
		if c.active[id] <= 1 {
			delete(c.active, id)
		} else {
			c.active[id]--
		}
		c.activeMu.Unlock()
	}
}

func (c *Controller) isActive(id string) bool {
	c.activeMu.Lock()
	defer c.activeMu.Unlock()
	return c.active[id] > 0
}

// reapDue 报告是否到了回收空闲沙箱的时间：持有门控等待时也要定期离开，执行回收。
func (c *Controller) reapDue() bool { return c.Clock.Now().Sub(c.lastReap) > c.IdleTTL/4 }

func (c *Controller) init() {
	if c.LeaseTTL == 0 {
		c.LeaseTTL = 30 * time.Second
	}
	if c.IdleTTL == 0 {
		c.IdleTTL = 10 * time.Minute
	}
	if c.IdleWait == 0 {
		c.IdleWait = 100 * time.Millisecond
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

// Run 持续执行 Step，并周期性回收空闲沙箱，直到 ctx 结束。
func (c *Controller) Run(ctx context.Context) {
	c.init()
	defer c.release(ctx)
	if provider, ok := c.Provider.(interface {
		RunExecRecovery(context.Context, *slog.Logger)
	}); ok {
		done := make(chan struct{})
		go func() {
			defer close(done)
			provider.RunExecRecovery(ctx, c.Logger)
		}()
		defer func() { <-done }()
	}
	for ctx.Err() == nil {
		var did bool
		var err error
		if c.lease == nil && c.Idle != nil {
			c.Idle.Idle(ctx, func() bool {
				did, err = c.Step(ctx)
				return c.lease != nil || (did && err == nil) || c.reapDue()
			})
		} else {
			did, err = c.Step(ctx)
		}
		if err != nil && ctx.Err() == nil {
			c.Logger.Warn("sandbox controller step failed", "controller", c.ID, "err_code", tracing.ErrorCode(err))
		}
		if c.reapDue() {
			c.lastReap = c.Clock.Now()
			if err := c.Reap(ctx); err != nil && ctx.Err() == nil {
				c.Logger.Warn("sandbox reap failed", "err_code", tracing.ErrorCode(err))
			}
		}
		if !did || err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(c.IdleWait):
			}
		}
	}
}

// release 在停机时归还持有的租约，使其他控制器立即接手，而不必等租约过期。进行中的执行已随 ctx 取消，
// 接手的控制器按账本处理（非幂等的调用报告结果未知）。
func (c *Controller) release(ctx context.Context) {
	if c.lease == nil {
		return
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := c.Queue.Release(rctx, c.lease, false); err != nil && !errors.Is(err, workqueue.ErrLeaseLost) {
		c.Logger.Warn("sandbox controller release failed", "controller", c.ID, "err_code", tracing.ErrorCode(err))
	}
	c.lease = nil
}

// Step 推进一件工作；返回 false 表示无事可做。
func (c *Controller) Step(ctx context.Context) (bool, error) {
	c.init()
	var claimed time.Time
	if c.Tracer.Enabled() {
		claimed = time.Now()
	}
	if c.lease == nil {
		l, err := c.Queue.Claim(ctx, c.ID, c.LeaseTTL, workqueue.Pool{})
		if errors.Is(err, workqueue.ErrEmpty) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		c.lease = l
		if c.Clock != nil {
			c.lastRenewed = c.Clock.Now()
		}
	} else if c.Clock == nil || c.Clock.Now().Sub(c.lastRenewed) >= c.LeaseTTL/3 {
		if err := c.Queue.Renew(ctx, c.lease, c.LeaseTTL); err != nil {
			c.lease, c.lastRenewed = nil, time.Time{}
			if errors.Is(err, workqueue.ErrLeaseLost) {
				return true, nil
			}
			return false, err
		}
		if c.Clock != nil {
			c.lastRenewed = c.Clock.Now()
		}
	}

	id := c.lease.SessionID
	st, err := c.Hub.Store.Load(ctx, SessionOf(id))
	if err != nil {
		return false, err
	}
	if st.Created == nil {
		// 日志已清除时不能猜 EndUser；Janitor 负责清除投递副本，控制器只释放陈旧工作项。
		err := c.Queue.Release(ctx, c.lease, true)
		c.lease = nil
		if errors.Is(err, workqueue.ErrLeaseLost) {
			err = nil
		}
		return true, err
	}
	endUser := st.Created.GetEndUser()
	pending, _, err := c.Hub.Inbox.PendingItems(ctx, endUser, id)
	if err != nil {
		return false, err
	}
	if len(pending) == 0 {
		err := c.Queue.Release(ctx, c.lease, true)
		c.lease = nil
		if errors.Is(err, workqueue.ErrLeaseLost) {
			err = nil
		}
		return true, err
	}
	item := pending[0]
	callID, sid, ok := node.InboxItemMeta(item)
	inv, ci := item.GetInvoke(), item.GetControlledInvoke()
	if item.GetForgetSession() != nil {
		return true, c.Hub.Inbox.Remove(ctx, endUser, id, callID)
	}
	execID := inv.GetExecId()
	if ci != nil {
		cmd := ci.GetDispatch().GetCommand()
		execID = cmd.GetExecId()
		ok = ok && cmd.GetReceiverId() == id && cmd.GetBusinessLine() == st.Created.GetBusinessLine() &&
			cmd.GetEndUser() == endUser && cmd.GetAdapterId() == effect.SandboxAdapterID && v2.ValidateControlledDispatch(ci.Dispatch) == nil
	} else if c.RequireControlled {
		metrics.RecordControlledRejection("sandbox", "uncontrolled_blocked")
		return true, c.Hub.Inbox.Remove(ctx, endUser, id, callID)
	}
	if !ok || id != NodeID(sid) {
		if ci != nil {
			metrics.RecordControlledRejection("sandbox", "binding_mismatch")
		}
		return true, c.Hub.Inbox.Remove(ctx, endUser, id, callID)
	}

	unlockActive := c.enterActive(id)
	defer unlockActive()
	span := c.Tracer.StartAt(tracing.SandboxExec, claimed, tracing.Session(sid),
		tracing.Exec(execID), tracing.Call(callID), tracing.Kind(tracing.Sandbox))
	defer span.End(tracing.Error)
	prepare := span.Child(tracing.SandboxPrepare)
	if c.Activity != nil {
		err = c.Activity.Touch(ctx, id, c.Clock.Now())
	}
	if err == nil {
		err = c.Provider.Ensure(ctx, id)
	}
	if err != nil {
		prepare.End(tracing.Error)
		_, cleanupErr := c.recheckWorkspace(ctx, id)
		return false, errors.Join(err, cleanupErr)
	}
	// 先创建、后复查：Session 已关闭或删除时销毁刚创建（或恢复）的沙箱，不执行调用。
	// 关闭方先记关闭、再让 Janitor 销毁沙箱，因此二者无论如何交错，工作区都不会残留。
	if gone, err := c.ended(ctx, endUser, sid); err != nil || gone {
		if gone {
			prepare.End(tracing.Lost)
			span.End(tracing.Lost)
		} else {
			prepare.End(tracing.Error)
		}
		if gone {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancel()
			err = errors.Join(c.destroy(cleanupCtx, id), c.Hub.Inbox.RemoveAndDropEmptyVersion(cleanupCtx, endUser, id, callID))
		} else {
			_, cleanupErr := c.recheckWorkspace(ctx, id)
			err = errors.Join(err, cleanupErr)
		}
		return false, err
	}
	prepare.End(tracing.OK)
	start := c.Clock.Now()
	// 已核对沙箱 Node 与调用的 Session；每次执行绑定账本并透传上下文，共享持久记录承担接管去重。
	exec := nodesdk.NewExecutor(BindLedgerContext(ctx, c.Ledger, sid), Capabilities(c.Provider, c.Artifacts)...)
	if c.Clock != nil {
		exec.Now = c.Clock.Now
	}
	run := span.Child(tracing.SandboxRun)
	res, err := c.during(ctx, endUser, id, callID, func(ctx context.Context) (*v2.InvokeResult, error) {
		ctx = WithSandbox(ctx, id, callID)
		if ci == nil {
			return exec.Execute(ctx, inv)
		}
		exec.SetControlled(nodesdk.ControlledConfig{Domain: st.Created.GetBusinessLine(), Audience: effect.SandboxAdapterID, NodeID: id,
			Verifier: c.Verifier, ExecutionVerifier: c.ExecutionVerifier, Checker: executionCheck(c.CheckExecution)})
		res, err := exec.ExecuteControlled(ctx, ci)
		if errors.Is(err, nodesdk.ErrControlledRejected) {
			reason := "denied"
			if c.CheckExecution == nil || c.ExecutionVerifier == nil && c.Verifier == nil {
				reason = "config"
			} else if !c.Clock.Now().Before(ci.Dispatch.Request.Deadline.AsTime()) {
				reason = "expired"
			}
			metrics.RecordControlledRejection("sandbox", reason)
		}
		return res, err
	})
	var duration time.Duration
	if err == nil && res != nil {
		duration = c.Clock.Now().Sub(start) // 计量在追踪输出之前取样。
	}
	if run != nil {
		outcome := tracing.OK
		switch {
		case errors.Is(err, errWithdrawn), errors.Is(err, context.Canceled):
			outcome = tracing.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			outcome = tracing.Timeout
		case err != nil:
			outcome = tracing.Error
		case res == nil:
			outcome = tracing.Lost
		case res.GetIsError():
			outcome = tracing.Failed
		}
		run.End(outcome)
		span.End(outcome)
	}
	if err == nil && res != nil {
		c.meter(ctx, endUser, sid, callID, duration)
	}
	if errors.Is(err, errWithdrawn) {
		_, err := c.recheckWorkspace(ctx, id)
		return true, err
	}
	if err == nil && c.Activity != nil {
		err = c.Activity.Touch(ctx, id, c.Clock.Now())
	}
	if gone, cleanupErr := c.recheckWorkspace(ctx, id); gone || cleanupErr != nil || err != nil {
		return false, errors.Join(err, cleanupErr)
	}
	if res == nil {
		return true, nil // 同一调用正在本进程内执行
	}
	return true, c.Hub.Result(ctx, endUser, id, res)
}

type executionCheck func(context.Context, *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error)

func (check executionCheck) CheckExecution(ctx context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	if check == nil {
		return nil, nodesdk.ErrControlledRejected
	}
	return check(ctx, req)
}

var errWithdrawn = errors.New("call withdrawn")

// during 执行 fn；期间调用被撤回（中断）时取消 fn，配置了 Heartbeat 时持续续约。
func (c *Controller) during(ctx context.Context, endUser, id, callID string, fn func(context.Context) (*v2.InvokeResult, error)) (*v2.InvokeResult, error) {
	opCtx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel(nil)
		wg.Wait()
	}()
	wg.Go(func() {
		for {
			items, version, err := c.Hub.Inbox.PendingItems(opCtx, endUser, id)
			if err != nil {
				return
			}
			present := false
			for _, it := range items {
				candidate, _, _ := node.InboxItemMeta(it)
				present = present || candidate == callID
			}
			if !present {
				cancel(errWithdrawn)
				return
			}
			if c.Hub.Inbox.Wait(opCtx, endUser, id, version) != nil {
				return
			}
		}
	})
	if c.Heartbeat > 0 && c.lease != nil {
		lease := *c.lease
		wg.Go(func() {
			t := time.NewTicker(c.Heartbeat)
			defer t.Stop()
			for {
				select {
				case <-opCtx.Done():
					return
				case <-t.C:
					if err := c.Queue.Renew(opCtx, &lease, c.LeaseTTL); err != nil {
						cancel(err)
						return
					}
					if c.Activity != nil {
						_ = c.Activity.Touch(opCtx, id, c.Clock.Now())
					}
				}
			}
		})
	}
	res, err := fn(opCtx)
	if cause := context.Cause(opCtx); errors.Is(cause, errWithdrawn) {
		return nil, errWithdrawn
	}
	return res, err
}

// Reap 回收空闲沙箱的计算资源，工作区保留。
func (c *Controller) Reap(ctx context.Context) error {
	c.init()
	if c.Activity == nil {
		return nil
	}
	ids, result := c.Activity.ClaimIdle(ctx, c.Clock.Now().Add(-c.IdleTTL), 32)
	for _, id := range ids {
		result = errors.Join(result, c.reapWorkspace(ctx, id))
	}
	return result
}

func (c *Controller) hasPendingWork(ctx context.Context, id string) bool {
	if c.Hub == nil || c.Hub.Store == nil || c.Hub.Inbox == nil {
		return false
	}
	st, err := c.Hub.Store.Load(ctx, SessionOf(id))
	if err != nil || st.Created == nil {
		return false
	}
	items, _, err := c.Hub.Inbox.PendingItems(ctx, st.Created.GetEndUser(), id)
	return err == nil && len(items) > 0
}

func (c *Controller) reapWorkspace(ctx context.Context, id string) error {
	// 正在本进程执行或仍有待处理调用时跳过回收，仅推迟下次空闲检查，避免打断在途执行或覆盖队列优先级。
	if c.isActive(id) || c.hasPendingWork(ctx, id) {
		return c.retryReap(ctx, id)
	}
	// ClaimIdle 已移除原活跃行；先写入短重试租约，避免控制器在 Stop 期间崩溃造成孤儿沙箱。
	retryTTL := min(time.Minute, c.IdleTTL)
	leaseAt := c.Clock.Now().Add(-c.IdleTTL + retryTTL)
	leaseCtx, leaseCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	leaseErr := c.Activity.Touch(leaseCtx, id, leaseAt)
	leaseCancel()
	if leaseErr != nil {
		c.Logger.Warn("sandbox reap retry lease touch failed", "sandbox", id, "err_code", tracing.ErrorCode(leaseErr))
	}
	if gone, err := c.recheckWorkspace(ctx, id); gone || err != nil {
		if gone {
			return errors.Join(leaseErr, err)
		}
		return errors.Join(leaseErr, err, c.retryReap(ctx, id))
	}
	if c.isActive(id) || c.hasPendingWork(ctx, id) {
		return errors.Join(leaseErr, c.retryReap(ctx, id))
	}
	stopErr := c.Provider.Stop(ctx, id)
	// 即使 Stop 报错，归档也可能已经提交，晚于 Janitor 最后一轮销毁。
	if gone, err := c.recheckWorkspace(ctx, id); gone {
		return errors.Join(leaseErr, err)
	} else if err != nil {
		return errors.Join(leaseErr, stopErr, err, c.retryReap(ctx, id))
	}
	switch {
	case errors.Is(stopErr, ErrWorkspaceTooLarge):
		c.Logger.Warn("sandbox not stopped: workspace too large to save", "sandbox", id)
	case errors.Is(stopErr, ErrStopConflict):
		c.Logger.Warn("sandbox stop hit concurrent updates", "sandbox", id)
	case stopErr != nil:
		return errors.Join(leaseErr, stopErr, c.retryReap(ctx, id))
	default:
		delCtx, delCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_, delErr := c.Activity.DeleteIfIdle(delCtx, id, leaseAt)
		delCancel()
		c.Logger.Info("sandbox stopped (idle)", "sandbox", id)
		return errors.Join(leaseErr, delErr)
	}
	return errors.Join(leaseErr, c.retryReap(ctx, id))
}

func (c *Controller) retryReap(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err := c.Activity.Touch(ctx, id, c.Clock.Now())
	// 补记活跃本身也可能晚于清扫。
	_, cleanupErr := c.recheckWorkspace(ctx, id)
	return errors.Join(err, cleanupErr)
}

// recheckWorkspace 的清理独立于已经取消的执行或归档上下文。
func (c *Controller) recheckWorkspace(ctx context.Context, id string) (bool, error) {
	var deletions lifecycle.Deletions
	if c.Lifecycle != nil {
		deletions = c.Lifecycle.Deletions
	}
	if deletions == nil && c.Hub != nil {
		deletions = c.Hub.Deletions
	}
	if deletions == nil {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	sid := SessionOf(id)
	return lifecycle.Recheck(ctx, deletions, sid, func(ctx context.Context) error {
		// 清理与账本 Forget 统一沿用这里的截止时间。
		err := c.destroy(ctx, id)
		if c.Ledger != nil {
			err = errors.Join(err, ForgetWithContext(ctx, c.Ledger, sid))
		}
		return err
	})
}

// Router 把路由调用分发给沙箱或设备：沙箱调用写入 Inbox 并唤醒沙箱队列，其余交给 Hub。
type Router struct {
	Hub   *node.Hub
	Queue workqueue.Queue // 沙箱队列
}

// Dispatch 派发调用；class 是调用所属 Session 的工作类别，沙箱队列沿用它。
func (r *Router) Dispatch(ctx context.Context, endUser, nodeID string, inv *v2.Invoke, class workqueue.Class) error {
	if !IsNode(nodeID) {
		return r.Hub.Dispatch(ctx, endUser, nodeID, inv)
	}
	if nodeID != NodeID(inv.GetSessionId()) {
		return fmt.Errorf("sandbox %s does not belong to session %s", nodeID, inv.GetSessionId())
	}
	if err := r.Hub.Inbox.Put(ctx, endUser, nodeID, inv); err != nil {
		return err
	}
	return r.enqueue(ctx, endUser, nodeID, inv.GetSessionId(), inv.GetCallId(), class)
}

// DispatchControlled 受控调用独立入箱，禁止转换成裸调用。
func (r *Router) DispatchControlled(ctx context.Context, endUser, nodeID string, call *v2.ControlledInvoke, class workqueue.Class) error {
	if call.GetCallId() == "" {
		return nodesdk.ErrControlledRejected
	}
	if err := v2.ValidateControlledDispatch(call.GetDispatch()); err != nil {
		return err
	}
	if !IsNode(nodeID) {
		return r.Hub.DispatchControlled(ctx, endUser, nodeID, call)
	}
	cmd := call.Dispatch.Command
	if nodeID != NodeID(cmd.SessionId) || cmd.ReceiverId != nodeID {
		return nodesdk.ErrControlledRejected
	}
	item := &v2.InboxItem{Item: &v2.InboxItem_ControlledInvoke{ControlledInvoke: call}}
	if err := r.Hub.Inbox.PutItem(ctx, endUser, nodeID, item); err != nil {
		return err
	}
	return r.enqueue(ctx, endUser, nodeID, cmd.SessionId, call.CallId, class)
}

func (r *Router) enqueue(ctx context.Context, endUser, nodeID, sid, callID string, class workqueue.Class) error {
	if gone, err := lifecycle.Recheck(ctx, r.Hub.Deletions, sid, func(ctx context.Context) error {
		return r.Hub.Inbox.RemoveAndDropEmptyVersion(ctx, endUser, nodeID, callID)
	}); err != nil || gone {
		return err
	}
	return r.Queue.Enqueue(ctx, nodeID, class)
}

func (r *Router) Cancel(ctx context.Context, endUser, nodeID, callID string) error {
	return r.Hub.Cancel(ctx, endUser, nodeID, callID)
}

func (c *Controller) destroy(ctx context.Context, id string) error {
	err := c.Provider.Destroy(ctx, id)
	if c.Activity != nil {
		err = errors.Join(err, c.Activity.Delete(ctx, id))
	}
	return err
}

// meter 记录一次执行的用量。以 call_id 为幂等键：调用被重新投递、由账本返回已有结果时不重复计费。
func (c *Controller) meter(ctx context.Context, endUser, sid, callID string, d time.Duration) {
	if c.Meter == nil || c.Lifecycle == nil || c.Lifecycle.Index == nil {
		return
	}
	s, err := c.Lifecycle.Index.Get(ctx, endUser, sid)
	if err != nil {
		return // Session 已删除：执行结果也会被撤回，不计费
	}
	c.Meter.Sandbox(ctx, usage.Scope{SessionID: s.ID, BusinessLine: s.BusinessLine, EndUser: s.EndUser}, "sbx_"+callID, d, c.Clock.Now())
}

func (c *Controller) ended(ctx context.Context, endUser, sessionID string) (bool, error) {
	if c.Lifecycle != nil {
		return c.Lifecycle.Ended(ctx, endUser, sessionID)
	}
	return node.Withdrawn(ctx, c.Hub.Deletions, sessionID)
}

// Workspaces 销毁 Session 的沙箱工作区：移出沙箱队列、销毁沙箱、删除活动记录。Session 关闭与删除时由 Janitor 调用。
type Workspaces struct {
	Queue workqueue.Queue // 沙箱队列
	// Provider 为 nil 表示未启用沙箱。
	Provider Provider
	Activity Activity
}

// DeleteSession 销毁 sessionID 的沙箱工作区；幂等。
func (w Workspaces) DeleteSession(ctx context.Context, sessionID string) error {
	id := NodeID(sessionID)
	if w.Queue != nil {
		if err := w.Queue.Remove(ctx, id); err != nil {
			return err
		}
	}
	if w.Provider != nil {
		if err := w.Provider.Destroy(ctx, id); err != nil {
			return err
		}
	}
	if w.Activity != nil {
		return w.Activity.Delete(ctx, id)
	}
	return nil
}
