package effect

import (
	"context"
	"errors"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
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

// ControlledAdapterClient 由支持受控派发信封的自定义适配器实现。
type ControlledAdapterClient interface {
	DispatchControlled(context.Context, Effect, *v1.ControlledDispatch) (*Evidence, error)
}

// SessionStatus 由既有的关闭检查返回，并携带该投影中的执行身份。
type SessionStatus struct {
	Open               bool
	ExecID, BizVersion string
	ExecEpoch          uint64
}

// Reconciler 每次 Step 认领有界批次。调用者决定何时驱动下一轮。
type Reconciler struct {
	Clock   clock.Clock
	Effects Effects
	Adapter AdapterClient
	// SessionStatus 查询权威关闭状态。关闭后只查询既有且允许迟到证据的效果。
	SessionStatus func(context.Context, Effect) (SessionStatus, error)
	Tracer        *tracing.Tracer
	// CheckBeforePoll 在重投窗口内查询回执前复核披露策略与首投凭证。暂时无法判定时保留认领，
	// 明确拒绝时仅可查询首投回执并报告拒绝原因。它不签发许可，也不能替代重投前的鉴权。
	CheckBeforePoll func(context.Context, Key) error
	// AuthorizeDispatch 可在重投前重验批准凭证和现行策略。
	AuthorizeDispatch func(context.Context, Effect) (VerifiedApproval, error)
	// StartRetry 在同一事务中分配新投递号并写入派发事件，缺少该入口时禁止重投。
	StartRetry func(context.Context, Key, Dispatch) (Effect, error)
	// RecordEvidence 可将证据交给同时提交账本、事件与 Outbox 的入口。
	RecordEvidence func(context.Context, Evidence) error
	// FinishUnknown 在截止时间到达或无法继续对账时原子完成向 Unknown 的转移及事件发布。
	// 返回非 nil 错误时不得吞错或清除对账调度。
	FinishUnknown func(context.Context, Effect, int64) (Effect, error)
	// ReconcileBudgets 独立核对未结预留，效果已终结时也要运行。
	ReconcileBudgets func(context.Context, int) error
	// OnOutcome 接收新增未知或终局知识以及已验证的取消处置。
	OnOutcome func(context.Context, Effect, bool)
}

func (r Reconciler) Step(ctx context.Context, limit int) error {
	if r.Clock == nil || r.Effects == nil || r.Adapter == nil || r.SessionStatus == nil || r.OnOutcome == nil {
		return ErrInvalid
	}
	if limit <= 0 {
		return ErrInvalid
	}
	var errs []error
	// 每个执行槽只在空闲时认领，排队时间不占租约。
	for range limit {
		rows, err := r.Effects.ClaimDueReconciles(ctx, reconcileLease, 1)
		if err != nil {
			metrics.ReconcileErrors.WithLabelValues("claim").Inc()
			errs = append(errs, err)
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			err := r.step(ctx, row)
			switch {
			case err == nil, errors.Is(err, ErrDeleted), errors.Is(err, ErrNotFound):
			case errors.Is(err, ErrClaimLost):
				metrics.ReconcileErrors.WithLabelValues("lease_lost").Inc()
			default:
				metrics.ReconcileErrors.WithLabelValues("process").Inc()
				errs = append(errs, err)
			}
		}
	}
	if r.ReconcileBudgets != nil {
		errs = append(errs, r.ReconcileBudgets(ctx, limit))
	}
	return errors.Join(errs...)
}

func (r Reconciler) step(ctx context.Context, e Effect) error {
	current, err := r.Effects.Get(ctx, e.Key)
	if err != nil {
		return err
	}
	if err := checkClaim(current, e.ReconcileClaim, r.Clock.Now()); err != nil {
		return err
	}
	e = current
	status, err := r.SessionStatus(ctx, e)
	if err != nil {
		return err
	}
	now := r.Clock.Now()
	if err := checkClaim(e, e.ReconcileClaim, now); err != nil {
		return err
	}
	if !now.Before(e.ReconcileUntil) {
		return r.finish(ctx, e, time.Time{}, !status.Open)
	}
	// 先处理取消，再查已有回执，最后才为确实需要的重投申请许可。
	// 查询已经执行的事实不依赖再次执行的权限。
	cancel := status.Open && e.CancelDisposition == CancelRequested && e.CancelMode == v1.CancelMode_CANCEL_MODE_REQUEST
	checkBeforePoll := status.Open && canRetryEffect(e, now) && canPollEffect(e, true) && r.CheckBeforePoll != nil
	var checkErr error
	if cancel {
		result, err := r.call(ctx, e, status, e.ReconcileUntil, r.Adapter.Cancel, true, tracing.EffectReconcileAttempt)
		if result == stopClaim {
			return err
		}
		checkErr = err
	} else if checkBeforePoll {
		checkErr = r.CheckBeforePoll(ctx, e.Key)
		if checkErr != nil && !dispatchRejected(checkErr) {
			return checkErr
		}
	}
	if cancel || checkBeforePoll {
		status, err = r.SessionStatus(ctx, e)
		if err != nil {
			return errors.Join(checkErr, err)
		}
	}

	if canPollEffect(e, status.Open) {
		result, err := r.call(ctx, e, status, e.ReconcileUntil, r.Adapter.Reconcile, false, tracing.EffectReconcileAttempt)
		switch result {
		case stopClaim:
			return errors.Join(checkErr, err)
		case waitForEvidence:
			return errors.Join(checkErr, err, r.reschedule(ctx, e, status))
		case emptyReply:
			// 仅成功的空答可继续检查重投资格。查询失败和未决回执都在上面返回。
		}
	}
	if checkErr != nil || !status.Open || !canRetryEffect(e, r.Clock.Now()) || (r.AuthorizeDispatch == nil && e.ApprovalProofID != "") {
		return errors.Join(checkErr, r.reschedule(ctx, e, status))
	}
	return r.redeliver(ctx, e)
}

func (r Reconciler) redeliver(ctx context.Context, e Effect) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var proof VerifiedApproval
	var authErr error
	if r.AuthorizeDispatch != nil {
		proof, authErr = r.AuthorizeDispatch(ctx, e)
		if authErr != nil && !dispatchRejected(authErr) {
			return authErr
		}
	}
	// 查询或鉴权期间会话可能关闭。账本加锁后还会复核租约、取消、审批和去重窗口。
	status, err := r.SessionStatus(ctx, e)
	if err != nil {
		return errors.Join(authErr, err)
	}
	if authErr != nil || !status.Open || !canRetryEffect(e, r.Clock.Now()) {
		return errors.Join(authErr, r.reschedule(ctx, e, status))
	}
	if r.StartRetry == nil {
		return ErrInvalid
	}
	sent, err := r.StartRetry(ctx, e.Key, Dispatch{Claim: e.ReconcileClaim, Proof: proof})
	if err != nil {
		if dispatchRejected(err) {
			return errors.Join(err, r.reschedule(ctx, e, status))
		}
		return err
	}
	status, err = r.SessionStatus(ctx, sent)
	if err != nil {
		return err
	}
	if !status.Open {
		return r.reschedule(ctx, sent, status)
	}
	return r.dispatch(ctx, sent, status)
}

func (r Reconciler) reschedule(ctx context.Context, e Effect, status SessionStatus) error {
	var next time.Time
	if canPollEffect(e, status.Open) {
		next = r.Clock.Now().Add(reconcileBackoff(e.ReconcileClaim))
	}
	return r.finish(ctx, e, next, !status.Open)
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

func canPollEffect(e Effect, open bool) bool {
	return e.ReconcileMode == v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID && (open || e.AcceptsLateEvidence)
}

func (r Reconciler) dispatch(ctx context.Context, e Effect, status SessionStatus) error {
	result, callErr := r.call(ctx, e, status, e.RetryDeadline(), r.Adapter.Dispatch, false, tracing.EffectDispatch)
	if result == stopClaim {
		return callErr
	}
	next := r.Clock.Now().Add(reconcileBackoff(e.ReconcileClaim))
	if !canPollEffect(e, true) {
		next = minTime(next, e.RetryDeadline())
	}
	return errors.Join(callErr, r.finish(ctx, e, next, false))
}

type callResult uint8

const (
	stopClaim       callResult = iota // 已终结或证据未能落盘，不能推进调度。
	waitForEvidence                   // 已收到非终局证据、调用出错或已过期。
	emptyReply                        // 仅限查询成功且确实没有回执。
)

func (r Reconciler) call(ctx context.Context, e Effect, status SessionStatus, deadline time.Time, call func(context.Context, Effect) (*Evidence, error), cancelling bool, name tracing.Name) (callResult, error) {
	deadline = minTime(deadline, e.ReconcileLeaseUntil)
	remaining := deadline.Sub(r.Clock.Now())
	if remaining <= 0 {
		return waitForEvidence, nil
	}
	execID := status.ExecID
	if execID == "" {
		execID = e.ExecID
	}
	span := r.Tracer.Start(name, tracing.Session(e.SessionID), tracing.EffectID(e.EffectID),
		tracing.Exec(execID), tracing.BizVersion(status.BizVersion), tracing.ExecEpoch(status.ExecEpoch))
	// 建 span 后按效果截止时间重算预算，追踪开销不能延长适配器调用窗口。
	if remaining = deadline.Sub(r.Clock.Now()); remaining <= 0 {
		span.End(tracing.Timeout)
		return waitForEvidence, nil
	}
	callCtx, cancel := context.WithTimeout(span.Context(ctx), min(adapterTimeout, remaining))
	ev, callErr := call(callCtx, e)
	ctxErr := callCtx.Err()
	cancel()
	if span != nil {
		outcome := tracing.OK
		switch {
		case errors.Is(callErr, context.DeadlineExceeded), errors.Is(ctxErr, context.DeadlineExceeded):
			outcome = tracing.Timeout
		case errors.Is(callErr, context.Canceled), errors.Is(ctxErr, context.Canceled):
			outcome = tracing.Canceled
		case callErr != nil:
			outcome = tracing.Error
		case ev == nil:
			outcome = tracing.NoEvidence
		}
		span.End(outcome)
	}
	if ev == nil {
		if callErr != nil || ctxErr != nil {
			return waitForEvidence, errors.Join(callErr, ctxErr)
		}
		return emptyReply, nil
	}
	if cancelling && ev.Outcome == FailedConfirmed && !ev.CancellationVerified {
		return waitForEvidence, callErr
	}
	// 网络调用期间 Session 可能关闭；证据仍须走关闭后受限入口。
	status, err := r.SessionStatus(ctx, e)
	if err != nil {
		return stopClaim, errors.Join(callErr, err)
	}
	if ev.Key != e.Key {
		return waitForEvidence, errors.Join(callErr, ErrInvalid)
	}
	evCopy := *ev
	evCopy.AfterClose = !status.Open
	var updated Effect
	var notify bool
	if r.RecordEvidence != nil {
		if err = r.RecordEvidence(ctx, evCopy); err == nil {
			updated, err = r.Effects.Get(ctx, e.Key)
			// 该入口会吸收重复证据，只通知可观察到的状态变化。
			notify = (updated.OutcomeKnowledge != e.OutcomeKnowledge && updated.OutcomeKnowledge.Terminal()) ||
				updated.CancelDisposition != e.CancelDisposition
		}
	} else {
		var inserted bool
		updated, inserted, err = r.Effects.RecordEvidence(ctx, evCopy)
		notify = inserted && (updated.OutcomeKnowledge.Terminal() || updated.CancelDisposition != e.CancelDisposition)
	}
	if err != nil {
		return stopClaim, errors.Join(callErr, err)
	}
	if notify {
		r.OnOutcome(context.WithoutCancel(ctx), updated, !status.Open)
	}
	if updated.OutcomeKnowledge.Terminal() {
		return stopClaim, callErr
	}
	return waitForEvidence, callErr
}

func (r Reconciler) finish(ctx context.Context, e Effect, next time.Time, closed bool) error {
	if !r.Clock.Now().Before(e.ReconcileUntil) {
		next = time.Time{}
	}
	if next.IsZero() && r.FinishUnknown != nil {
		_, err := r.FinishUnknown(ctx, e, e.ReconcileClaim)
		return err
	}
	updated, err := r.Effects.FinishReconcile(ctx, e.Key, e.ReconcileClaim, next)
	if err != nil {
		return err
	}
	if !closed && updated.OutcomeKnowledge == Unknown && e.OutcomeKnowledge != Unknown {
		status, err := r.SessionStatus(ctx, e)
		if err != nil {
			return err
		}
		if status.Open {
			r.OnOutcome(context.WithoutCancel(ctx), updated, false)
		}
	}
	return nil
}

func reconcileBackoff(claim int64) time.Duration {
	return time.Second << min(claim-1, 8)
}
