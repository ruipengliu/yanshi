package effect_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
)

// 模拟适配器已经执行、首投回执未落盘。接管者可以查回执，也支持按同一键重发。
func TestReconcilerRecoversReceiptBeforeRedelivery(t *testing.T) {
	for _, outcome := range []effect.OutcomeKnowledge{effect.Succeeded, effect.FailedConfirmed, effect.Pending, effect.Unknown} {
		t.Run(string(outcome), func(t *testing.T) {
			ctx := t.Context()
			r, e, c, a := reconcilerFixture(t)
			e.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
			e.IdempotencyWindowSeconds = 60
			e.ReconcileMode = v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
			e.ReconcileUntil = c.Now().Add(time.Minute)
			r.AuthorizeDispatch = func(context.Context, effect.Effect) (effect.VerifiedApproval, error) {
				t.Fatal("the receipt lookup must not require another dispatch permit")
				return effect.VerifiedApproval{}, effect.ErrInvalid
			}
			first := start(t, r, e)
			claims, err := r.Effects.ClaimDueReconciles(ctx, time.Second, 1)
			must(t, err)
			if len(claims) != 1 {
				t.Fatal("missing first claim")
			}
			c.Advance(time.Second)
			a.poll = func(row effect.Effect) *effect.Evidence { return reconcileEvidence(row, outcome) }
			var notified int
			r.OnOutcome = func(context.Context, effect.Effect, bool) { notified++ }
			must(t, r.Step(ctx, 1))
			got, err := r.Effects.Get(ctx, e.Key)
			must(t, err)
			if len(a.polled) != 1 || len(a.dispatched) != 0 || got.DeliveryNo != first.DeliveryNo || got.DispatchEpoch != first.DispatchEpoch || got.ReconcileClaim <= claims[0].ReconcileClaim {
				t.Fatalf("polls=%d redeliveries=%d delivery=%d claim=%d", len(a.polled), len(a.dispatched), got.DeliveryNo, got.ReconcileClaim)
			}
			if outcome == effect.Pending || outcome == effect.Unknown {
				if got.OutcomeKnowledge != effect.Pending || notified != 0 || !got.NextReconcileAt.After(c.Now()) || !got.ReconcileLeaseUntil.IsZero() {
					t.Fatal("lost follow-up after nonfinal receipt")
				}
			} else if got.OutcomeKnowledge != outcome || notified != 1 || !got.NextReconcileAt.IsZero() {
				t.Fatal("did not settle the original receipt")
			}
		})
	}
}

type pauseBeforeFinish struct {
	effect.Effects
	pause func()
}

func (x pauseBeforeFinish) FinishReconcile(ctx context.Context, key effect.Key, claim int64, next time.Time) (effect.Effect, error) {
	if !next.IsZero() {
		x.pause()
	}
	return x.Effects.FinishReconcile(ctx, key, claim, next)
}

// 尝试续排时尚未过期，拿到账本行锁时才到期。未知必须通过会话事务发布。
func TestReconcilerDeadlineWhileRescheduling(t *testing.T) {
	ctx := t.Context()
	r, e, c, _ := reconcilerFixture(t)
	e.ReconcileMode = v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	start(t, r, e)
	ledger := r.Effects
	r.Effects = pauseBeforeFinish{ledger, func() { c.Advance(e.ReconcileUntil.Sub(c.Now())) }}
	var commits int
	r.FinishUnknown = func(ctx context.Context, row effect.Effect, claim int64) (effect.Effect, error) {
		commits++
		return ledger.FinishReconcile(ctx, row.Key, claim, time.Time{})
	}
	must(t, r.Step(ctx, 1))
	first, err := ledger.Get(ctx, e.Key)
	must(t, err)
	if commits == 0 && (first.OutcomeKnowledge != effect.Pending || first.NextReconcileAt.IsZero() || first.NextReconcileAt.After(c.Now()) || !first.ReconcileLeaseUntil.IsZero()) {
		t.Fatalf("unpublished transition: outcome=%s scheduled=%v commits=%d", first.OutcomeKnowledge, !first.NextReconcileAt.IsZero(), commits)
	}
	must(t, r.Step(ctx, 2))
	got, err := ledger.Get(ctx, e.Key)
	must(t, err)
	if commits != 1 || got.OutcomeKnowledge != effect.Unknown || !got.NextReconcileAt.IsZero() {
		t.Fatalf("outcome=%s commits=%d", got.OutcomeKnowledge, commits)
	}
}

type failedPoll struct {
	*fakeAdapter
	err error
}

func (x failedPoll) Reconcile(context.Context, effect.Effect) (*effect.Evidence, error) {
	return nil, x.err
}

func TestReconcilerFailedPollIsNotAnEmptyAnswer(t *testing.T) {
	ctx := t.Context()
	r, e, c, a := reconcilerFixture(t)
	e.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	e.IdempotencyWindowSeconds = 4
	e.ReconcileMode = v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	first := start(t, r, e)
	lost := errors.New("receiver unreachable")
	r.Adapter = failedPoll{a, lost}
	if err := r.Step(ctx, 1); !errors.Is(err, lost) {
		t.Fatalf("poll failure: %v", err)
	}
	got, err := r.Effects.Get(ctx, e.Key)
	must(t, err)
	if len(a.dispatched) != 0 || got.DeliveryNo != first.DeliveryNo || !got.NextReconcileAt.After(c.Now()) || !got.ReconcileLeaseUntil.IsZero() {
		t.Fatal("unreachable receiver must be polled again")
	}
	r.Adapter = a
	a.poll = func(row effect.Effect) *effect.Evidence { return reconcileEvidence(row, effect.Succeeded) }
	c.Advance(time.Second)
	must(t, r.Step(ctx, 1))
	got, err = r.Effects.Get(ctx, e.Key)
	must(t, err)
	if got.OutcomeKnowledge != effect.Succeeded || len(a.dispatched) != 0 {
		t.Fatal("did not recover receipt")
	}
}

// 对账是跨进程调用，空答返回时，另一条链路可能已经改变了授权、状态或租约。
func TestReconcilerRechecksAfterEmptyReply(t *testing.T) {
	for _, event := range []string{"revoked", "cancelled", "settled", "retry_deadline", "lease_expired", "closed"} {
		t.Run(event, func(t *testing.T) {
			ctx := t.Context()
			r, e, c, a := reconcilerFixture(t)
			e.ReconcileUntil = c.Now().Add(2 * time.Minute)
			e.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
			e.IdempotencyWindowSeconds = 60
			e.ReconcileMode = v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
			open, revoked := true, false
			r.SessionStatus = func(context.Context, effect.Effect) (effect.SessionStatus, error) {
				return effect.SessionStatus{Open: open}, nil
			}
			r.AuthorizeDispatch = func(context.Context, effect.Effect) (effect.VerifiedApproval, error) {
				if revoked {
					return effect.VerifiedApproval{}, effect.ErrInvalid
				}
				return effect.VerifiedApproval{}, nil
			}
			a.poll = func(row effect.Effect) *effect.Evidence {
				switch event {
				case "revoked":
					revoked = true
				case "cancelled":
					_, err := r.Effects.RequestCancel(ctx, row.Key)
					must(t, err)
				case "settled":
					_, _, err := r.Effects.RecordEvidence(ctx, *reconcileEvidence(row, effect.Succeeded))
					must(t, err)
				case "retry_deadline":
					c.Advance(2 * time.Second)
				case "lease_expired":
					c.Advance(row.ReconcileLeaseUntil.Sub(c.Now()))
				case "closed":
					open = false
				}
				return nil
			}
			if event == "retry_deadline" {
				e.IdempotencyWindowSeconds = 2
			}
			start(t, r, e)
			err := r.Step(ctx, 1)
			if event == "revoked" {
				if !errors.Is(err, effect.ErrInvalid) {
					t.Fatalf("missing authorization failure: %v", err)
				}
			} else {
				must(t, err)
			}
			got, err := r.Effects.Get(ctx, e.Key)
			must(t, err)
			if len(a.polled) != 1 || len(a.dispatched) != 0 || got.DeliveryNo != 1 || got.LastRetryClaim != 0 {
				t.Fatalf("polls=%d retries=%d delivery=%d", len(a.polled), len(a.dispatched), got.DeliveryNo)
			}
			if event == "settled" && got.OutcomeKnowledge != effect.Succeeded || event == "cancelled" && got.CancelDisposition != effect.CancelRequested {
				t.Fatal("concurrent decision was lost")
			}
		})
	}
}
