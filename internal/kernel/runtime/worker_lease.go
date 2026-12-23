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
	w.lease, w.st, w.execID, w.execEpoch, w.modelErrors, w.failingSince = nil, nil, "", 0, 0, time.Time{}
	w.generationSeq = 0
	w.callToolRetryAt = time.Time{}
	w.barrierExecID, w.barrierStateRev, w.barrierRetries = "", 0, 0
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
	w.lease.Class = w.st.WorkClass()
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
	return w.release(ctx, false)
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
