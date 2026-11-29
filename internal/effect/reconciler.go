package effect

import (
	"context"
	"errors"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
)

const (
	reconcileLease = 30 * time.Second
	adapterTimeout = 5 * time.Second
)

// AdapterClient 绑定受信适配器。Dispatch 以账本的 EffectID 作为稳定去重键，
// 重投须传递 RetryDeadline，接收方须重新校验参数绑定、权限和截止时间。
type AdapterClient interface {
	Dispatch(context.Context, Effect) (*Evidence, error)
	Reconcile(context.Context, Effect) (*Evidence, error)
	Cancel(context.Context, Effect) (*Evidence, error)
}

// Reconciler 每次 Step 认领有界批次。调用者决定何时驱动下一轮。
type Reconciler struct {
	Clock   clock.Clock
	Effects Effects
	Adapter AdapterClient
	// SessionOpen 查询权威关闭状态。关闭后只查询既有且允许迟到证据的效果。
	SessionOpen func(context.Context, string) (bool, error)
	// AuthorizeDispatch 可在重投前重验批准凭证和现行策略。
	AuthorizeDispatch func(context.Context, Effect) (VerifiedApproval, error)
	// RecordEvidence 可将证据交给同时提交账本、事件与 Outbox 的入口。
	RecordEvidence func(context.Context, Evidence) error
	// OnOutcome 接收新增未知或终局知识以及已验证的取消处置。
	OnOutcome func(context.Context, Effect, bool)
}

func (r Reconciler) Step(ctx context.Context, limit int) error {
	if r.Clock == nil || r.Effects == nil || r.Adapter == nil || r.SessionOpen == nil || r.OnOutcome == nil {
		return ErrInvalid
	}
	rows, claimErr := r.Effects.ClaimDueReconciles(ctx, reconcileLease, limit)
	errs := []error{claimErr}
	for _, e := range rows {
		err := r.step(ctx, e)
		if err != nil && !errors.Is(err, ErrClaimLost) && !errors.Is(err, ErrDeleted) && !errors.Is(err, ErrNotFound) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r Reconciler) step(ctx context.Context, e Effect) error {
	current, err := r.Effects.Get(ctx, e.Key)
	if err != nil {
		return err
	}
	if err := current.checkClaim(e.ReconcileClaim, r.Clock.Now()); err != nil {
		return err
	}
	e = current
	open, err := r.SessionOpen(ctx, e.SessionID)
	if err != nil {
		return err
	}
	now := r.Clock.Now()
	if err := e.checkClaim(e.ReconcileClaim, now); err != nil {
		return err
	}
	if !now.Before(e.ReconcileUntil) {
		return r.finish(ctx, e, time.Time{}, !open)
	}
	// 取消优先。接收方没有确认取消时仍可查询，但不能重发原命令。
	var checkErr error
	if open && e.CancelDisposition == CancelRequested && e.CancelMode == v1.CancelMode_CANCEL_MODE_REQUEST {
		stop, err := r.call(ctx, e, e.ReconcileUntil, r.Adapter.Cancel, true)
		if stop {
			return err
		}
		checkErr = err
	} else if open && e.canRetry(now) && (r.AuthorizeDispatch != nil || e.ApprovalProofID == "") {
		var proof VerifiedApproval
		if r.AuthorizeDispatch != nil {
			proof, checkErr = r.AuthorizeDispatch(ctx, e)
			if checkErr != nil && !dispatchRejected(checkErr) {
				return checkErr
			}
		}
		open, err = r.SessionOpen(ctx, e.SessionID)
		if err != nil {
			return errors.Join(checkErr, err)
		}
		if checkErr == nil && open {
			sent, markErr := r.Effects.MarkDispatchStarted(ctx, e.Key, Dispatch{Claim: e.ReconcileClaim, Proof: proof})
			if markErr == nil {
				open, err = r.SessionOpen(ctx, e.SessionID)
				if err != nil {
					return err
				}
				if open {
					return r.dispatch(ctx, sent)
				}
			} else if !dispatchRejected(markErr) {
				return markErr
			}
			checkErr = markErr
		}
	}
	if e.canPoll(open) {
		stop, err := r.call(ctx, e, e.ReconcileUntil, r.Adapter.Reconcile, false)
		if stop {
			return errors.Join(checkErr, err)
		}
		return errors.Join(checkErr, err, r.finish(ctx, e, r.Clock.Now().Add(reconcileBackoff(e.ReconcileClaim)), !open))
	}
	return errors.Join(checkErr, r.finish(ctx, e, time.Time{}, !open))
}

func dispatchRejected(err error) bool {
	// 账本可能同时返回状态拒绝和墓碑复查错误。只有所有原因都不可重试，才结束派发重试。
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if joined, ok := cause.(interface{ Unwrap() []error }); ok {
			for _, item := range joined.Unwrap() {
				if !dispatchRejected(item) {
					return false
				}
			}
			return true
		}
	}
	return errors.Is(err, auth.ErrInvalidKernelToken) || errors.Is(err, ErrTransition) || errors.Is(err, ErrInvalid)
}

func (e Effect) canPoll(open bool) bool {
	return e.ReconcileMode == v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID && (open || e.AcceptsLateEvidence)
}

func (r Reconciler) dispatch(ctx context.Context, e Effect) error {
	stop, callErr := r.call(ctx, e, e.RetryDeadline(), r.Adapter.Dispatch, false)
	if stop {
		return callErr
	}
	next := r.Clock.Now().Add(reconcileBackoff(e.ReconcileClaim))
	if !e.canPoll(true) {
		next = minTime(next, e.RetryDeadline())
	}
	return errors.Join(callErr, r.finish(ctx, e, next, false))
}

// 返回 true 时结束本次认领，避免在证据尚未写入时推进调度。
func (r Reconciler) call(ctx context.Context, e Effect, deadline time.Time, call func(context.Context, Effect) (*Evidence, error), cancelling bool) (bool, error) {
	remaining := deadline.Sub(r.Clock.Now())
	if remaining <= 0 {
		return false, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, min(adapterTimeout, remaining))
	ev, callErr := call(callCtx, e)
	cancel()
	if ev == nil || (cancelling && ev.Outcome == FailedConfirmed && !ev.CancellationVerified) {
		return false, callErr
	}
	// 网络调用期间 Session 可能关闭；证据仍须走关闭后受限入口。
	open, err := r.SessionOpen(ctx, e.SessionID)
	if err != nil {
		return true, errors.Join(callErr, err)
	}
	if ev.Key != e.Key {
		return false, errors.Join(callErr, ErrInvalid)
	}
	evCopy := *ev
	evCopy.AfterClose = !open
	var updated Effect
	var notify bool
	if r.RecordEvidence != nil {
		if err = r.RecordEvidence(ctx, evCopy); err == nil {
			updated, err = r.Effects.Get(ctx, e.Key)
			// 该入口会吸收重复证据，只通知可观察到的状态变化。
			notify = (updated.OutcomeKnowledge != e.OutcomeKnowledge && updated.OutcomeKnowledge.terminal()) ||
				updated.CancelDisposition != e.CancelDisposition
		}
	} else {
		var inserted bool
		updated, inserted, err = r.Effects.RecordEvidence(ctx, evCopy)
		notify = inserted && (updated.OutcomeKnowledge.terminal() || updated.CancelDisposition != e.CancelDisposition)
	}
	if err != nil {
		return true, errors.Join(callErr, err)
	}
	if notify {
		r.OnOutcome(context.WithoutCancel(ctx), updated, !open)
	}
	return updated.OutcomeKnowledge.terminal(), callErr
}

func (r Reconciler) finish(ctx context.Context, e Effect, next time.Time, closed bool) error {
	updated, err := r.Effects.FinishReconcile(ctx, e.Key, e.ReconcileClaim, next)
	if err != nil {
		return err
	}
	if !closed && updated.OutcomeKnowledge == Unknown && e.OutcomeKnowledge != Unknown {
		open, err := r.SessionOpen(ctx, e.SessionID)
		if err != nil {
			return err
		}
		if open {
			r.OnOutcome(context.WithoutCancel(ctx), updated, false)
		}
	}
	return nil
}

func reconcileBackoff(claim int64) time.Duration {
	return time.Second << min(claim-1, 8)
}
