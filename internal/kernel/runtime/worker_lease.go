package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func (w *Worker) drop() {
	w.endAttempt(tracing.Lost)
	w.pending = nil
	w.lease, w.st, w.execID, w.execEpoch, w.modelErrors, w.failingSince = nil, nil, "", 0, 0, time.Time{}
	w.claimStart = time.Time{}
	w.generationSeq = 0
	w.readDeadline = time.Time{}
	w.callToolRetryAt = time.Time{}
	w.barrierExecID, w.barrierStateRev, w.barrierRetries = "", 0, 0
}

// readFailure 与执行步骤的错误预算独立。读取失败时投影可能为空或只重放了一部分，
// 不可据此写失败事件、重算类别或缩短退避时间。
func (w *Worker) readFailure(ctx context.Context, err error) (bool, error) {
	if errors.Is(err, session.ErrGone) {
		return true, w.release(ctx, true)
	}
	if ctx.Err() != nil {
		return false, err
	}
	now := w.now()
	if w.readDeadline.IsZero() {
		w.readDeadline = now.Add(w.cfg.StepErrorBudget)
	}
	if now.Before(w.readDeadline) {
		return false, err
	}
	return false, errors.Join(err, w.parkLease(ctx, now.Add(w.cfg.StepErrorBudget)))
}

func (w *Worker) upToDate() bool {
	h, ok := w.cfg.Store.Log.(eventlog.HeadHinter)
	if !ok {
		return false
	}
	head, known := h.HeadHint(w.st.SessionID)
	return known && head <= w.st.Seq
}

func (w *Worker) park(ctx context.Context, until time.Time) error {
	now, active := w.now(), w.st.Active() != nil
	if due, ok := w.st.NextScheduleDue(); ok && due.Before(until) && (!active || due.After(now)) {
		until = due
	}
	if !active && !w.callToolRetryAt.IsZero() && !until.After(now) {
		until = now.Add(max(w.cfg.IdleWait, time.Millisecond))
	}
	if err := w.suspendRunning(ctx, "backoff", until); err != nil {
		if errors.Is(err, session.ErrGone) {
			return w.release(ctx, true)
		}
		return err
	}
	w.observeAttempt()
	w.lease.Class = w.st.WorkClass()
	return w.parkLease(ctx, until)
}

func (w *Worker) parkLease(ctx context.Context, until time.Time) error {
	err := w.cfg.Queue.Park(ctx, w.lease, until)
	w.drop()
	if errors.Is(err, workqueue.ErrLeaseLost) {
		return nil
	}
	return err
}

func (w *Worker) release(ctx context.Context, done bool) error {
	if w.st != nil {
		w.lease.Class = w.st.WorkClass()
	}
	err := w.cfg.Queue.Release(ctx, w.lease, done)
	w.drop()
	if errors.Is(err, workqueue.ErrLeaseLost) {
		return nil
	}
	return err
}

func (w *Worker) handOff(ctx context.Context, exec *session.Execution, reason string) error {
	metrics.Handoffs.WithLabelValues(reason).Inc()
	w.cfg.Logger.Info("execution handed off", "worker", w.cfg.ID, "session", w.st.SessionID, "exec", exec.ExecID, "reason", reason)
	w.endAttempt(tracing.Handoff)
	err := w.suspendRunning(ctx, "handoff", time.Time{})
	return errors.Join(err, w.release(ctx, false))
}

func (w *Worker) Stop(ctx context.Context) error {
	if w.lease == nil {
		return nil
	}
	if w.st != nil && w.cfg.Store.Sync(ctx, w.st) == nil {
		w.observeAttempt()
		if exec := w.st.Active(); exec != nil {
			return w.handOff(ctx, exec, "shutdown")
		}
	}
	return w.release(ctx, false)
}
