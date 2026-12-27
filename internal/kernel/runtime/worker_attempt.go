package runtime

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func (w *Worker) owns(exec *session.Execution) bool {
	return exec != nil && exec.Active && exec.ExecID == w.execID && exec.ExecEpoch == w.execEpoch && w.execEpoch > 0
}

// 主动移交或退避必须在放租前留下边界，包括恢复决策和派发效果期间。纯等待不另写挂起。
func (w *Worker) suspendRunning(ctx context.Context, reason string, until time.Time) error {
	return w.cfg.Store.Update(ctx, w.st, func(st *session.State) (session.Decision, error) {
		cur := st.Active()
		if !w.owns(cur) || w.leaseExpired() {
			return session.Decision{}, nil
		}
		if wait, _ := waitBeforeStart(st, cur, w.now()); wait {
			return session.Decision{}, nil
		}
		m := &v2.ExecutionSuspended{ExecId: cur.ExecID, ExecEpoch: cur.ExecEpoch, Reason: reason}
		if !until.IsZero() {
			m.Until = timestamppb.New(until)
		}
		return session.Decision{Events: []*v2.Event{{
			Envelope: w.executionEnvelope(cur.ExecID, cur.ExecEpoch, cur.BizVersion),
			Payload:  &v2.Event_ExecutionSuspended{ExecutionSuspended: m},
		}}}, nil
	})
}

func (w *Worker) startExecutionEpoch(ctx context.Context, exec *session.Execution) error {
	exhausted, err := w.takeoversExhausted(ctx, exec)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		if errors.Is(err, errInvalidTakeoverLog) {
			return errors.Join(err, w.parkLease(ctx, w.now().Add(w.cfg.StepErrorBudget)))
		}
		_, err = w.readFailure(ctx, err)
		return err
	}
	nextEpoch := exec.ExecEpoch + 1
	root := exec.RootExecID
	budget := exec.CallBudget
	startSeq := exec.StartSeq
	bizVersion := exec.BizVersion
	if exec.ExecEpoch == 0 {
		if w.cfg.ExecutionService != nil {
			r, b, err := w.cfg.ExecutionService.ExecutionRoot(ctx, w.st, exec.ExecID)
			if err != nil {
				_, err = w.readFailure(ctx, err)
				return err
			}
			root, budget = r, b
		}
		if root == "" {
			root = exec.ExecID
		}
		if startSeq == 0 {
			startSeq = w.st.Seq
		}
		if bizVersion == "" {
			bizVersion = w.st.Target.GetVersion()
		}
		if bizVersion == "" {
			bizVersion = "1"
		}
	}
	if w.dropExpired() {
		return nil
	}
	kind := "start"
	if exec.ExecEpoch > 0 {
		kind = "takeover"
	}
	span := w.cfg.Tracer.Start(tracing.ExecAttempt,
		tracing.Session(w.st.SessionID), tracing.Exec(exec.ExecID), tracing.ExecEpoch(nextEpoch), tracing.Worker(w.cfg.ID))
	started := &v2.ExecutionStarted{
		ExecId:       exec.ExecID,
		ExecEpoch:    nextEpoch,
		BizVersion:   bizVersion,
		RootExecId:   root,
		ParentExecId: exec.ParentExecID,
		StartSeq:     startSeq,
		CallBudget:   budget,
		WorkerId:     w.cfg.ID,
		LiveEndpoint: w.cfg.LiveEndpoint,
	}
	events := []*v2.Event{{
		Envelope: w.executionEnvelope(exec.ExecID, nextEpoch, bizVersion),
		Payload:  &v2.Event_ExecutionStarted{ExecutionStarted: started},
	}}
	if exhausted {
		// 栅栏和失败同批提交，避免旧 Worker 继续提案或在两次写入之间再次崩溃。
		events = append(events, w.failureEvent(exec, nextEpoch, "max_takeovers_exceeded"))
	}
	// 冲突同步后交回下一步重新选取执行、检查工作池和接管预算。
	expectedSeq := w.st.Seq
	var written bool
	err = w.cfg.Store.Update(ctx, w.st, func(st *session.State) (session.Decision, error) {
		written = st.Seq == expectedSeq && !w.leaseExpired()
		if !written {
			return session.Decision{}, nil
		}
		return session.Decision{Events: events}, nil
	})
	if errors.Is(err, session.ErrGone) {
		span.End(tracing.Lost)
		return w.release(ctx, true)
	}
	if err != nil {
		span.End(tracing.Error)
		_, err = w.readFailure(ctx, err)
		return err
	}
	// 尾部同步成功不代表能写入接管事件，只有归属检查和本次更新结束才清空连续错误预算。
	w.readDeadline = time.Time{}
	if !written {
		span.End(tracing.Lost)
		return nil
	}
	w.execID, w.execEpoch, w.modelErrors = exec.ExecID, nextEpoch, 0
	w.pending = nil
	w.generationSeq = 0
	w.attemptActive, w.attemptSpan = true, span
	w.barrierExecID, w.barrierStateRev, w.barrierRetries = "", 0, 0
	metrics.ExecutionEpochs.WithLabelValues(kind).Inc()
	if exhausted {
		w.cfg.Logger.Warn("execution failed", "session", w.st.SessionID, "exec", exec.ExecID, "code", "max_takeovers_exceeded")
		w.notifyCommitted(events)
		w.observeAttempt()
		return nil
	}
	w.cfg.Logger.Info("execution epoch started", "worker", w.cfg.ID, "session", w.st.SessionID, "exec", exec.ExecID, "epoch", nextEpoch)
	return nil
}

func (w *Worker) endAttempt(outcome tracing.Outcome) {
	if w.attemptSpan != nil {
		w.attemptSpan.End(outcome)
	}
	w.attemptSpan = nil
	w.attemptActive = false
}

func (w *Worker) recordRunFinished(status string, exec *session.Execution) {
	agent := "unknown"
	if ref := w.st.Target; ref != nil && ref.GetTargetId() != "" {
		if ref.GetVersion() != "" {
			agent = ref.GetTargetId() + "@" + ref.GetVersion()
		} else {
			agent = ref.GetTargetId()
		}
	}
	metrics.ExecutionsFinished.WithLabelValues(status, agent).Inc()
	if !exec.RequestedAt.IsZero() {
		if d := w.now().Sub(exec.RequestedAt); d >= 0 {
			metrics.ExecutionDuration.WithLabelValues(status, agent).Observe(d.Seconds())
		}
	}
}

func (w *Worker) observeAttempt() {
	if !w.attemptActive {
		return
	}
	exec := w.st.Executions.Get(w.execID)
	if exec == nil || exec.ExecEpoch != w.execEpoch {
		w.endAttempt(tracing.Lost)
		return
	}
	switch exec.Status {
	case session.ExecutionDone:
		w.recordRunFinished("done", exec)
		w.endAttempt(tracing.Done)
	case session.ExecutionFailed:
		w.recordRunFinished("failed", exec)
		w.endAttempt(tracing.Failed)
	case session.ExecutionInterrupted:
		w.endAttempt(tracing.Interrupted)
	case session.ExecutionWaiting:
		w.endAttempt(tracing.Suspended)
	}
}

func (w *Worker) failureEvent(cur *session.Execution, epoch uint64, code string) *v2.Event {
	return &v2.Event{
		Envelope: w.executionEnvelope(cur.ExecID, epoch, cur.BizVersion),
		Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExecId:      cur.ExecID,
			ExecEpoch:   epoch,
			ProposalId:  "sys:" + code + ":" + cur.ExecID + ":" + strconv.FormatUint(cur.StateRev, 10),
			StateRev:    cur.StateRev + 1,
			ConsumedSeq: cur.ConsumedSeq,
			ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
			FailureCode: code,
		}},
	}
}

func (w *Worker) failExecution(ctx context.Context, exec *session.Execution, code string) error {
	epoch, rev := exec.ExecEpoch, exec.StateRev
	return w.recordFailure(ctx, exec.ExecID, func(_ *session.State, cur *session.Execution) string {
		if !w.owns(cur) || cur.ExecEpoch != epoch || cur.StateRev != rev {
			return ""
		}
		return code
	})
}

func (w *Worker) failPostDoneExecution(ctx context.Context, execID string) error {
	return w.recordFailure(ctx, execID, func(st *session.State, cur *session.Execution) string {
		if cur == nil || cur.Status != session.ExecutionDone || len(cur.PendingEffectIDs(st)) > 0 || len(cur.UnhandledFailedEffects(st)) == 0 {
			return ""
		}
		return cur.UnhandledFailedEffectReason(st)
	})
}

// recordFailure 仅对仍有效的执行写入内核失败事件。删除期间依赖可能返回
// “权限拒绝”，不能把这个中间结果当作新的业务失败。冲突重试也要重新检查。
func (w *Worker) recordFailure(ctx context.Context, execID string, reason func(*session.State, *session.Execution) string) error {
	var code string
	committed, err := w.cfg.Store.UpdateEvents(ctx, w.st, func(st *session.State) (session.Decision, error) {
		cur := st.Executions.Get(execID)
		code = reason(st, cur)
		if code == "" || w.leaseExpired() {
			return session.Decision{}, nil
		}
		// 有些授权路径在删除期间只能返回拒绝。先核实是否还需要构造失败事件，
		// 避免为已删除的会话分配事件 ID，提交时仍需串行核验。
		if gone, err := lifecycle.Blocked(ctx, w.cfg.Store.Deletions, st.LifecycleScope()); err != nil {
			return session.Decision{}, err
		} else if gone {
			return session.Decision{}, session.ErrGone
		}
		if w.leaseExpired() {
			return session.Decision{}, nil
		}
		return session.Decision{Events: []*v2.Event{w.failureEvent(cur, cur.ExecEpoch, code)}}, nil
	})
	if errors.Is(err, session.ErrGone) {
		return w.release(ctx, true)
	}
	if err != nil {
		return err
	}
	if len(committed) > 0 {
		w.cfg.Logger.Warn("execution failed", "code", code)
		w.notifyCommitted(committed)
		w.observeAttempt()
	}
	return nil
}

var errSuperseded = errors.New("execution superseded")

// during 执行耗时操作 fn，期间监视 ExecutionInterrupted/ExecutionStarted 与可选 Heartbeat。
func (w *Worker) during(ctx context.Context, exec *session.Execution, fn func(context.Context) error) error {
	opCtx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	// defer 按后进先出执行，先 cancel 再等待后台监视退出，避免 fn panic 时阻塞。
	defer wg.Wait()
	defer cancel(nil)

	lease := *w.lease
	sid, execID, after := w.st.SessionID, exec.ExecID, w.st.Seq
	wg.Go(func() {
		w.watchSupersede(opCtx, cancel, sid, execID, after)
	})
	var heartbeatDone chan struct{}
	if w.cfg.Heartbeat > 0 {
		heartbeatDone = make(chan struct{})
		go func() {
			defer close(heartbeatDone)
			tick, stop := w.cfg.HeartbeatTicker(w.cfg.Heartbeat)
			defer stop()
			for {
				select {
				case <-opCtx.Done():
					return
				case _, ok := <-tick:
					if !ok {
						return
					}
					if err := w.cfg.Queue.Renew(opCtx, &lease, w.cfg.LeaseTTL); err != nil {
						if opCtx.Err() == nil {
							cancel(errors.Join(errSuperseded, err))
						}
						return
					}
					w.expiryMu.Lock()
					w.lease.Expires = lease.Expires
					w.expiryMu.Unlock()
				}
			}
		}()
	}

	err := fn(opCtx)
	cancel(context.Cause(opCtx))
	if heartbeatDone != nil {
		<-heartbeatDone
	}
	wg.Wait()
	if errors.Is(context.Cause(opCtx), errSuperseded) {
		return context.Cause(opCtx)
	}
	return err
}

func (w *Worker) watchSupersede(ctx context.Context, cancel context.CancelCauseFunc, sid, execID string, after uint64) {
	for {
		if _, err := w.cfg.Store.Log.Wait(ctx, sid, after); err != nil {
			return
		}
		events, err := eventlog.ReadAll(ctx, w.cfg.Store.Log, sid, after)
		if err != nil {
			return
		}
		for _, e := range events {
			after = e.GetSeq()
			switch p := e.GetPayload().(type) {
			case *v2.Event_ExecutionInterrupted:
				if p.ExecutionInterrupted.GetExecId() == execID {
					cancel(errSuperseded)
					return
				}
			case *v2.Event_ExecutionStarted:
				if p.ExecutionStarted.GetExecId() == execID {
					cancel(errSuperseded)
					return
				}
			case *v2.Event_SessionClosed:
				cancel(errSuperseded)
				return
			}
		}
	}
}
