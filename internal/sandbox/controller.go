package sandbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/clock"
	"yanshi/internal/lifecycle"
	"yanshi/internal/node"
	"yanshi/internal/tracing"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
	"yanshi/sdk/nodesdk"
)

// Controller 是沙箱外的受信组件（ADR-0008）：认领沙箱、领取其 Inbox 中的调用、
// 在沙箱内执行并回写结果。与 Worker 一样以 Step 推进，以便确定性模拟。
type Controller struct {
	ID       string
	Queue    workqueue.Queue // 沙箱队列，键为沙箱 Node ID
	Hub      *node.Hub       // 提供 Inbox 与结果回写
	Provider Provider
	Activity Activity
	Ledger   Ledger // 共享存储，使任一控制器都能接管
	// Artifacts 用于工作区与工件之间的导入导出。
	Artifacts *artifact.Service
	// Lifecycle 非 nil 时，创建沙箱后复查 Session 是否已关闭或删除，是则销毁（ADR-0015）。
	Lifecycle *lifecycle.Guard
	// Meter 非空时按执行时长记录用量（需要 Lifecycle 的索引查得 Session 的归属，docs/design/m4-quota-usage.md §2）。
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

	lease    *workqueue.Lease
	lastReap time.Time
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
			c.Logger.Warn("sandbox controller step failed", "controller", c.ID, "err", err)
		}
		if c.reapDue() {
			c.lastReap = c.Clock.Now()
			if err := c.Reap(ctx); err != nil && ctx.Err() == nil {
				c.Logger.Warn("sandbox reap failed", "err", err)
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
		c.Logger.Warn("sandbox controller release failed", "controller", c.ID, "err", err)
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
	} else if err := c.Queue.Renew(ctx, c.lease, c.LeaseTTL); err != nil {
		c.lease = nil
		if errors.Is(err, workqueue.ErrLeaseLost) {
			return true, nil
		}
		return false, err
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
	pending, _, err := c.Hub.Inbox.Pending(ctx, endUser, id)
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
	inv := pending[0]
	if id != NodeID(inv.GetSessionId()) {
		// 沙箱只执行本 Session 的调用：工作区按 Node ID 打开，调用方的 Session 必须与之一致（Router 已拒绝，这里防御）。
		c.Logger.Warn("sandbox call for another session dropped", "sandbox", id, "session", inv.GetSessionId(), "call", inv.GetCallId())
		return true, c.Hub.Inbox.Remove(ctx, endUser, id, inv.GetCallId())
	}

	did, res, err := c.execute(ctx, endUser, id, inv, claimed)
	// 首次 Touch、Ensure 或执行可能在出错时也已写入。所有出口先复查，再决定是否回写结果。
	gone, checkErr := c.recheckWorkspace(ctx, id)
	if checkErr != nil {
		return false, errors.Join(err, checkErr, c.retryReap(ctx, []string{id}))
	}
	if gone || err != nil || res == nil {
		return did, err
	}
	return true, c.Hub.Result(ctx, endUser, id, res)
}

func (c *Controller) execute(ctx context.Context, endUser, id string, inv *v1.Invoke, claimed time.Time) (bool, *v1.InvokeResult, error) {
	span := c.Tracer.StartAt(tracing.SandboxExec, claimed, tracing.Session(inv.GetSessionId()),
		tracing.Run(inv.GetRunId()), tracing.Call(inv.GetCallId()), tracing.Kind(tracing.Sandbox))
	defer span.End(tracing.Error)
	prepare := span.Child(tracing.SandboxPrepare)
	if err := c.Activity.Touch(ctx, id, c.Clock.Now()); err != nil {
		prepare.End(tracing.Error)
		return false, nil, err
	}
	if err := c.Provider.Ensure(ctx, id); err != nil {
		prepare.End(tracing.Error)
		return false, nil, err
	}
	// 先创建、后复查：Session 已关闭或删除时销毁刚创建（或恢复）的沙箱，不执行调用（ADR-0015）。
	// 关闭方先记关闭、再让 Janitor 销毁沙箱，因此二者无论如何交错，工作区都不会残留。
	if ended, deleted, err := c.ended(ctx, endUser, inv.GetSessionId()); err != nil || ended {
		if ended {
			prepare.End(tracing.Lost)
			span.End(tracing.Lost)
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), workspaceCleanupTimeout)
			defer cancel()
			err = c.destroy(cleanup, id)
			if deleted {
				err = errors.Join(err, c.Hub.Inbox.RemoveSession(cleanup, endUser, inv.GetSessionId()))
			} else {
				_ = c.Hub.Inbox.Remove(cleanup, endUser, id, inv.GetCallId())
			}
		} else {
			prepare.End(tracing.Error)
		}
		return false, nil, err
	}
	prepare.End(tracing.OK)
	start := c.Clock.Now()
	// 已核对沙箱 Node 与调用的 Session；每次执行绑定账本，共享持久记录承担接管去重。
	exec := nodesdk.NewExecutor(BindLedger(c.Ledger, inv.GetSessionId()), Capabilities(c.Provider, c.Artifacts)...)
	run := span.Child(tracing.SandboxRun)
	res, err := c.during(ctx, endUser, id, inv.GetCallId(), func(ctx context.Context) (*v1.InvokeResult, error) {
		return exec.Execute(WithSandbox(ctx, id, inv.GetCallId()), inv)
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
		c.meter(ctx, endUser, inv, duration)
	}
	if errors.Is(err, errWithdrawn) {
		return true, nil, nil
	}
	if err != nil {
		return false, nil, err
	}
	if err := c.Activity.Touch(ctx, id, c.Clock.Now()); err != nil {
		return false, nil, err
	}
	return true, res, nil
}

var errWithdrawn = errors.New("call withdrawn")

// during 执行 fn；期间调用被撤回（中断）时取消 fn，配置了 Heartbeat 时持续续约。
func (c *Controller) during(ctx context.Context, endUser, id, callID string, fn func(context.Context) (*v1.InvokeResult, error)) (*v1.InvokeResult, error) {
	opCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		for {
			items, version, err := c.Hub.Inbox.Pending(opCtx, endUser, id)
			if err != nil {
				return
			}
			present := false
			for _, it := range items {
				present = present || it.GetCallId() == callID
			}
			if !present {
				cancel(errWithdrawn)
				return
			}
			if c.Hub.Inbox.Wait(opCtx, endUser, id, version) != nil {
				return
			}
		}
	}()
	if c.Heartbeat > 0 {
		lease := c.lease
		go func() {
			t := time.NewTicker(c.Heartbeat)
			defer t.Stop()
			for {
				select {
				case <-opCtx.Done():
					return
				case <-t.C:
					if err := c.Queue.Renew(opCtx, lease, c.LeaseTTL); err != nil {
						cancel(err)
						return
					}
				}
			}
		}()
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
	if err := ctx.Err(); err != nil {
		return err
	}
	// 分片存储可以同时返回已认领的沙箱和部分失败，已认领的仍需处理。
	ids, result := c.Activity.ClaimIdle(ctx, c.Clock.Now().Add(-c.IdleTTL), 32)
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return errors.Join(result, err, c.retryReap(ctx, ids[i:]))
		}
		if err := c.reapWorkspace(ctx, id); err != nil {
			result = errors.Join(result, err, c.retryReap(ctx, ids[i:i+1]))
		}
	}
	return result
}

func (c *Controller) reapWorkspace(ctx context.Context, id string) error {
	// 重试撤回时，已经删除的 Session 只做销毁，避免再次归档。
	if gone, err := c.recheckWorkspace(ctx, id); gone || err != nil {
		return err
	}
	stopErr := c.Provider.Stop(ctx, id)
	// Janitor 先记删除、再销毁。归档若在 Stop 返回前提交，销毁时要么已经可见，要么这里能看到删除记录并撤回。
	// Stop 报错时也可能已提交，例如对象存储的响应丢失。
	if gone, err := c.recheckWorkspace(ctx, id); err != nil {
		return errors.Join(stopErr, err)
	} else if gone {
		return nil
	}
	if errors.Is(stopErr, ErrWorkspaceTooLarge) {
		// 无法保存就不能释放。重新记一次活跃供下次回收，并撤回与删除交错的写入。
		c.Logger.Warn("sandbox not stopped: workspace too large to save", "sandbox", id)
		touchErr := c.Activity.Touch(ctx, id, c.Clock.Now())
		gone, err := c.recheckWorkspace(ctx, id)
		if gone && err == nil {
			return nil
		}
		return errors.Join(touchErr, err)
	}
	if stopErr != nil {
		return stopErr
	}
	c.Logger.Info("sandbox stopped (idle)", "sandbox", id)
	return nil
}

// 活跃记录可能已被 ClaimIdle 或 Janitor 移除。失败或停机时尽力补写，让下一个空闲周期重试。
func (c *Controller) retryReap(ctx context.Context, ids []string) (result error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for _, id := range ids {
		result = errors.Join(result, c.Activity.Touch(ctx, id, c.Clock.Now()))
	}
	return result
}

// 撤回需要依次访问 Kubernetes、对象存储和活跃记录，预算比归还单条租约长。
const workspaceCleanupTimeout = 15 * time.Second

func (c *Controller) recheckWorkspace(ctx context.Context, id string) (bool, error) {
	// 取消不能证明此前的写入未提交，仍须查询删除记录。
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), workspaceCleanupTimeout)
	defer cancel()
	sessionID := SessionOf(id)
	return lifecycle.Recheck(ctx, c.deletions(), sessionID, func(context.Context) error {
		// Recheck 会给回调解除取消，这里仍沿用查询的截止时间。PG 账本的 Forget 有独立超时。
		err := c.destroy(ctx, id)
		if c.Ledger != nil {
			err = errors.Join(err, c.Ledger.Forget(sessionID))
		}
		return err
	})
}

// Router 把路由调用分发给沙箱或设备：沙箱调用写入 Inbox 并唤醒沙箱队列，其余交给 Hub。
type Router struct {
	Hub   *node.Hub
	Queue workqueue.Queue // 沙箱队列
}

// Dispatch 派发调用；class 是调用所属 Session 的工作类别，沙箱队列沿用它（ADR-0029）。
func (r *Router) Dispatch(ctx context.Context, endUser, nodeID string, inv *v1.Invoke, class workqueue.Class) error {
	if !IsNode(nodeID) {
		return r.Hub.Dispatch(ctx, endUser, nodeID, inv)
	}
	if nodeID != NodeID(inv.GetSessionId()) {
		return fmt.Errorf("sandbox %s does not belong to session %s", nodeID, inv.GetSessionId())
	}
	if err := r.Hub.Inbox.Put(ctx, endUser, nodeID, inv); err != nil {
		return err
	}
	if gone, err := lifecycle.Recheck(ctx, r.Hub.Deletions, inv.GetSessionId(), func(ctx context.Context) error {
		return r.Hub.Inbox.RemoveSession(ctx, endUser, inv.GetSessionId())
	}); err != nil || gone {
		return err
	}
	return r.Queue.Enqueue(ctx, nodeID, class)
}

func (r *Router) Cancel(ctx context.Context, endUser, nodeID, callID string) error {
	return r.Hub.Cancel(ctx, endUser, nodeID, callID)
}

func (c *Controller) destroy(ctx context.Context, id string) error {
	if err := c.Provider.Destroy(ctx, id); err != nil {
		return err
	}
	return c.Activity.Delete(ctx, id)
}

// meter 记录一次执行的用量。以 call_id 为幂等键：调用被重新投递、由账本返回已有结果时不重复计费。
func (c *Controller) meter(ctx context.Context, endUser string, inv *v1.Invoke, d time.Duration) {
	if c.Meter == nil || c.Lifecycle == nil || c.Lifecycle.Index == nil {
		return
	}
	s, err := c.Lifecycle.Index.Get(ctx, endUser, inv.GetSessionId())
	if err != nil {
		return // Session 已删除：执行结果也会被撤回，不计费
	}
	c.Meter.Sandbox(ctx, usage.Scope{SessionID: s.ID, BusinessLine: s.BusinessLine, EndUser: s.EndUser}, "sbx_"+inv.GetCallId(), d, c.Clock.Now())
}

func (c *Controller) deletions() lifecycle.Deletions {
	if c.Lifecycle != nil && c.Lifecycle.Deletions != nil {
		return c.Lifecycle.Deletions
	}
	if c.Hub != nil {
		return c.Hub.Deletions
	}
	return nil
}

// ended 区分关闭与删除。只有删除才撤回该 Session 在所有 Node 上的调用和沙箱独占版本。
func (c *Controller) ended(ctx context.Context, endUser, sessionID string) (ended, deleted bool, err error) {
	if d := c.deletions(); d != nil {
		if deleted, err = lifecycle.Deleted(ctx, d, sessionID); deleted || err != nil {
			return deleted, deleted, err
		}
	}
	if c.Lifecycle != nil {
		ended, err = (lifecycle.Guard{Index: c.Lifecycle.Index}).Ended(ctx, endUser, sessionID)
	}
	return ended, false, err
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
	if err := w.Queue.Remove(ctx, id); err != nil {
		return err
	}
	if w.Provider != nil {
		if err := w.Provider.Destroy(ctx, id); err != nil {
			return err
		}
	}
	return w.Activity.Delete(ctx, id)
}
