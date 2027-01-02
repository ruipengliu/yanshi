package effect_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type fakeAdapter struct {
	dispatched, polled, cancelled []effect.Effect
	dispatch                      func(context.Context, effect.Effect) (*effect.Evidence, error)
	poll                          func(effect.Effect) *effect.Evidence
	cancel                        func(effect.Effect) *effect.Evidence
}

func (a *fakeAdapter) Dispatch(ctx context.Context, e effect.Effect) (*effect.Evidence, error) {
	a.dispatched = append(a.dispatched, e)
	if a.dispatch != nil {
		return a.dispatch(ctx, e)
	}
	return nil, nil
}

func (a *fakeAdapter) Reconcile(_ context.Context, e effect.Effect) (*effect.Evidence, error) {
	a.polled = append(a.polled, e)
	if a.poll != nil {
		return a.poll(e), nil
	}
	return nil, nil
}

func (a *fakeAdapter) Cancel(_ context.Context, e effect.Effect) (*effect.Evidence, error) {
	a.cancelled = append(a.cancelled, e)
	if a.cancel != nil {
		return a.cancel(e), nil
	}
	return nil, nil
}

func reconcilerFixture(t *testing.T) (effect.Reconciler, effect.Effect, *clock.Fake, *fakeAdapter) {
	t.Helper()
	c := clock.NewFake(time.Unix(1700000000, 0))
	gen := ids.Sequential("reconcile")
	sid, err := gen.Session("user")
	must(t, err)
	key, err := effect.NewKey(gen, sid)
	must(t, err)
	digest := "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	e := effect.Effect{Key: key, ExecID: "exec", AdapterID: "adapter", CapabilityID: "cap",
		CapabilityVersion: "v1", Recipient: "recipient", Resource: "resource", DispatchStage: effect.Ready,
		ParamsSHA256: digest, ProjectionSHA256: digest, ReconcileUntil: c.Now().Add(5 * time.Second), AcceptsLateEvidence: true}
	a := &fakeAdapter{}
	ledger := effect.NewLedger(memstore.New(memstore.Options{Now: c.Now}).CoreStores().Effects, c, nil)
	return effect.Reconciler{Clock: c, Effects: ledger, Adapter: a, StartRetry: ledger.MarkDispatchStarted,
		SessionStatus: func(context.Context, effect.Effect) (effect.SessionStatus, error) {
			return effect.SessionStatus{Open: true}, nil
		},
		OnOutcome: func(context.Context, effect.Effect, bool) {},
	}, e, c, a
}

func start(t *testing.T, r effect.Reconciler, e effect.Effect) effect.Effect {
	t.Helper()
	_, err := r.Effects.Create(t.Context(), e)
	must(t, err)
	e, err = r.Effects.MarkDispatchStarted(t.Context(), e.Key, effect.Dispatch{})
	must(t, err)
	return e
}

func TestReconcilerNeverBlindlyRetries(t *testing.T) {
	r, e, _, a := reconcilerFixture(t)
	var outcomes []effect.OutcomeKnowledge
	r.OnOutcome = func(_ context.Context, e effect.Effect, _ bool) { outcomes = append(outcomes, e.OutcomeKnowledge) }
	start(t, r, e)
	must(t, r.Step(t.Context(), 1))
	must(t, r.Step(t.Context(), 1))
	if len(a.dispatched) != 0 || len(a.polled) != 0 || len(outcomes) != 1 || outcomes[0] != effect.Unknown {
		t.Fatalf("dispatched=%d polled=%d outcomes=%v", len(a.dispatched), len(a.polled), outcomes)
	}
}

func TestReconcilerRetriesOnlyAfterEmptyPollWithinWindow(t *testing.T) {
	r, e, c, a := reconcilerFixture(t)
	e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	e.IdempotencyWindowSeconds = 2
	e.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	first := start(t, r, e)
	must(t, r.Step(t.Context(), 1))
	must(t, r.Step(t.Context(), 1))
	c.Advance(time.Second)
	must(t, r.Step(t.Context(), 1))
	c.Advance(2 * time.Second)
	must(t, r.Step(t.Context(), 1))
	if len(a.dispatched) != 2 || len(a.polled) != 3 {
		t.Fatalf("dispatched=%d polled=%d", len(a.dispatched), len(a.polled))
	}
	for i, sent := range a.dispatched {
		if a.polled[i].DeliveryNo != int64(i+1) || sent.Key != e.Key || sent.DeliveryNo != int64(i+2) || sent.DispatchEpoch != first.DispatchEpoch {
			t.Fatalf("retry changed identity: %+v", sent)
		}
	}
	c.Advance(2 * time.Second)
	must(t, r.Step(t.Context(), 1))
	got, err := r.Effects.Get(t.Context(), e.Key)
	must(t, err)
	if len(a.polled) != 3 || got.OutcomeKnowledge != effect.Unknown {
		t.Fatalf("expired effect = %+v, polled=%d", got, len(a.polled))
	}
}

func reconcileEvidence(e effect.Effect, outcome effect.OutcomeKnowledge) *effect.Evidence {
	return &effect.Evidence{Key: e.Key, DispatchEpoch: e.DispatchEpoch, ReceiverReceiptID: "receipt",
		AdapterID: e.AdapterID, Recipient: e.Recipient, ParamsSHA256: e.ParamsSHA256, Outcome: outcome}
}

func TestReconcilerCancellationProof(t *testing.T) {
	for _, trusted := range []bool{false, true} {
		r, e, _, a := reconcilerFixture(t)
		e.CancelMode = v1.CancelMode_CANCEL_MODE_REQUEST
		e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		e.IdempotencyWindowSeconds = 60
		a.cancel = func(e effect.Effect) *effect.Evidence {
			ev := reconcileEvidence(e, effect.FailedConfirmed)
			ev.CancellationVerified, ev.EvidenceRef = trusted, "cancel-proof"
			return ev
		}
		ctx := t.Context()
		start(t, r, e)
		_, err := r.Effects.RequestCancel(ctx, e.Key)
		must(t, err)
		must(t, r.Step(ctx, 1))
		got, err := r.Effects.Get(ctx, e.Key)
		must(t, err)
		if len(a.dispatched) != 0 || len(a.cancelled) != 1 {
			t.Fatalf("cancelled=%d dispatched=%d", len(a.cancelled), len(a.dispatched))
		}
		if trusted {
			if got.CancelDisposition != effect.CancellationAcknowledged || got.OutcomeKnowledge != effect.FailedConfirmed {
				t.Fatalf("trusted acknowledgement = %+v", got)
			}
		} else if got.CancelDisposition != effect.CancelRequested || got.OutcomeKnowledge != effect.Unknown {
			t.Fatalf("untrusted acknowledgement = %+v", got)
		}
	}
}

func TestReconcilerOnlyPollsAfterClose(t *testing.T) {
	r, e, _, a := reconcilerFixture(t)
	e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	e.IdempotencyWindowSeconds = 20
	e.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	r.SessionStatus = func(context.Context, effect.Effect) (effect.SessionStatus, error) { return effect.SessionStatus{}, nil }
	calls := 0
	r.OnOutcome = func(_ context.Context, e effect.Effect, closed bool) {
		calls++
		if !closed || e.OutcomeKnowledge != effect.Succeeded {
			t.Fatalf("closed outcome = %v, %+v", closed, e)
		}
	}
	a.poll = func(e effect.Effect) *effect.Evidence { return reconcileEvidence(e, effect.Succeeded) }
	start(t, r, e)
	must(t, r.Step(t.Context(), 1))
	if len(a.dispatched) != 0 || len(a.cancelled) != 0 || len(a.polled) != 1 || calls != 1 {
		t.Fatalf("dispatched=%d cancelled=%d polled=%d notifications=%d", len(a.dispatched), len(a.cancelled), len(a.polled), calls)
	}
}

func TestReconcilerRoutesEvidence(t *testing.T) {
	r, e, c, a := reconcilerFixture(t)
	e.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	e.ReconcileUntil = c.Now().Add(time.Minute)
	r.SessionStatus = func(context.Context, effect.Effect) (effect.SessionStatus, error) { return effect.SessionStatus{}, nil }
	var returned *effect.Evidence
	a.poll = func(e effect.Effect) *effect.Evidence {
		returned = reconcileEvidence(e, effect.Succeeded)
		return returned
	}
	start(t, r, e)
	calls, outcomes := 0, 0
	r.RecordEvidence = func(ctx context.Context, ev effect.Evidence) error {
		calls++
		if !ev.AfterClose || ev.Key != e.Key || returned.AfterClose {
			t.Fatalf("routed evidence = %+v, adapter evidence = %+v", ev, returned)
		}
		if calls == 1 {
			return errors.Join(errors.New("claim expired"), effect.ErrClaimLost)
		}
		_, _, err := r.Effects.RecordEvidence(ctx, ev)
		return err
	}
	r.OnOutcome = func(_ context.Context, row effect.Effect, closed bool) {
		outcomes++
		if !closed || row.OutcomeKnowledge != effect.Succeeded {
			t.Fatalf("closed outcome = %v, %+v", closed, row)
		}
	}
	must(t, r.Step(t.Context(), 1))
	row, err := r.Effects.Get(t.Context(), e.Key)
	must(t, err)
	if calls != 1 || outcomes != 0 || row.OutcomeKnowledge != effect.Pending || row.ReconcileLeaseUntil.IsZero() {
		t.Fatalf("failed route: calls=%d outcomes=%d effect=%+v", calls, outcomes, row)
	}

	c.Advance(31 * time.Second)
	must(t, r.Step(t.Context(), 1))
	if calls != 2 || outcomes != 1 || returned.AfterClose {
		t.Fatalf("successful route: calls=%d outcomes=%d adapter evidence=%+v", calls, outcomes, returned)
	}
}

func TestReconcilerPersistsEvidenceAtDispatchDeadline(t *testing.T) {
	r, e, c, a := reconcilerFixture(t)
	e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	e.IdempotencyWindowSeconds = 1
	const remaining = 20 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r.SessionStatus = func(got context.Context, _ effect.Effect) (effect.SessionStatus, error) {
		if got != ctx {
			t.Error("SessionStatus did not receive the outer context")
		}
		return effect.SessionStatus{Open: true}, got.Err()
	}
	r.AuthorizeDispatch = func(got context.Context, _ effect.Effect) (effect.VerifiedApproval, error) {
		if got != ctx {
			t.Error("AuthorizeDispatch did not receive the outer context")
		}
		return effect.VerifiedApproval{}, got.Err()
	}
	a.dispatch = func(callCtx context.Context, e effect.Effect) (*effect.Evidence, error) {
		deadline, ok := callCtx.Deadline()
		if !ok || time.Until(deadline) > remaining {
			t.Fatal("adapter deadline exceeds the retry window")
		}
		<-callCtx.Done()
		c.Advance(remaining)
		return reconcileEvidence(e, effect.Succeeded), callCtx.Err()
	}
	start(t, r, e)
	c.Advance(time.Second - remaining)
	if err := r.Step(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("step error = %v, want adapter deadline exceeded", err)
	}
	must(t, ctx.Err())
	got, err := r.Effects.Get(ctx, e.Key)
	must(t, err)
	if got.OutcomeKnowledge != effect.Succeeded || !got.NextReconcileAt.IsZero() {
		t.Fatalf("terminal evidence was not persisted: %+v", got)
	}
}

type failingMark struct {
	effect.Effects
	err error
}

func (f *failingMark) MarkDispatchStarted(ctx context.Context, key effect.Key, d effect.Dispatch) (effect.Effect, error) {
	if f.err != nil {
		err := f.err
		f.err = nil
		return effect.Effect{}, err
	}
	return f.Effects.MarkDispatchStarted(ctx, key, d)
}

func TestReconcilerKeepsScheduleOnTransientRetryError(t *testing.T) {
	for _, stage := range []string{"authorize", "refresh_open", "mark", "mark_with_recheck_error", "check_open_before_send"} {
		t.Run(stage, func(t *testing.T) {
			r, e, c, a := reconcilerFixture(t)
			e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
			e.IdempotencyWindowSeconds = 120
			e.ReconcileUntil = c.Now().Add(2 * time.Minute)
			started := start(t, r, e)
			transient := errors.New("temporary store failure")
			switch stage {
			case "authorize":
				r.AuthorizeDispatch = func(context.Context, effect.Effect) (effect.VerifiedApproval, error) {
					r.AuthorizeDispatch = nil
					return effect.VerifiedApproval{}, transient
				}
			case "refresh_open", "check_open_before_send":
				calls, failAt := 0, 2
				if stage == "check_open_before_send" {
					failAt = 3
				}
				r.SessionStatus = func(context.Context, effect.Effect) (effect.SessionStatus, error) {
					calls++
					if calls == failAt {
						return effect.SessionStatus{}, transient
					}
					return effect.SessionStatus{Open: true}, nil
				}
			case "mark":
				r.Effects = &failingMark{Effects: r.Effects, err: transient}
			case "mark_with_recheck_error":
				r.Effects = &failingMark{Effects: r.Effects, err: errors.Join(effect.ErrTransition, transient)}
			}
			r.StartRetry = r.Effects.MarkDispatchStarted
			ctx := t.Context()
			if err := r.Step(ctx, 1); !errors.Is(err, transient) {
				t.Fatalf("step error = %v, want transient error", err)
			}
			got, err := r.Effects.Get(ctx, e.Key)
			must(t, err)
			if got.OutcomeKnowledge != effect.Pending || !got.NextReconcileAt.Equal(started.NextReconcileAt) ||
				!got.ReconcileLeaseUntil.After(c.Now()) || len(a.dispatched) != 0 {
				t.Fatalf("transient error changed schedule: %+v, dispatched=%d", got, len(a.dispatched))
			}
			c.Advance(time.Minute)
			must(t, r.Step(ctx, 1))
			if len(a.dispatched) != 1 {
				t.Fatalf("dispatches after lease expiry = %d", len(a.dispatched))
			}
		})
	}
}

func TestReconcilerStopsRetryOnInvalidProof(t *testing.T) {
	r, e, _, a := reconcilerFixture(t)
	e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	e.IdempotencyWindowSeconds = 30
	r.AuthorizeDispatch = func(context.Context, effect.Effect) (effect.VerifiedApproval, error) {
		return effect.VerifiedApproval{}, auth.ErrInvalidKernelToken
	}
	start(t, r, e)
	ctx := t.Context()
	if err := r.Step(ctx, 1); !errors.Is(err, auth.ErrInvalidKernelToken) {
		t.Fatalf("step error = %v, want invalid proof", err)
	}
	got, err := r.Effects.Get(ctx, e.Key)
	must(t, err)
	if got.OutcomeKnowledge != effect.Unknown || !got.NextReconcileAt.IsZero() || len(a.dispatched) != 0 {
		t.Fatalf("invalid proof did not stop retry: %+v, dispatched=%d", got, len(a.dispatched))
	}
}

func TestReconcilerUsesRefreshedClosedStateForPoll(t *testing.T) {
	r, e, _, a := reconcilerFixture(t)
	e.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	e.CancelMode = v1.CancelMode_CANCEL_MODE_REQUEST
	e.AcceptsLateEvidence = false
	open := true
	r.SessionStatus = func(context.Context, effect.Effect) (effect.SessionStatus, error) {
		return effect.SessionStatus{Open: open}, nil
	}
	a.cancel = func(effect.Effect) *effect.Evidence {
		open = false
		return nil
	}
	start(t, r, e)
	_, err := r.Effects.RequestCancel(t.Context(), e.Key)
	must(t, err)
	must(t, r.Step(t.Context(), 1))
	if len(a.cancelled) != 1 || len(a.dispatched) != 0 || len(a.polled) != 0 {
		t.Fatalf("closed effect was contacted after cancel: dispatched=%d polled=%d", len(a.dispatched), len(a.polled))
	}
}

func TestReconcilerClosesWhileAuthorizingAfterEmptyPoll(t *testing.T) {
	r, e, _, a := reconcilerFixture(t)
	e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	e.IdempotencyWindowSeconds = 30
	e.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
	e.AcceptsLateEvidence = false
	open := true
	r.SessionStatus = func(context.Context, effect.Effect) (effect.SessionStatus, error) {
		return effect.SessionStatus{Open: open}, nil
	}
	r.AuthorizeDispatch = func(context.Context, effect.Effect) (effect.VerifiedApproval, error) {
		if len(a.polled) != 1 || !open {
			t.Fatal("expected exactly one query before authorization")
		}
		open = false
		return effect.VerifiedApproval{}, nil
	}
	start(t, r, e)
	must(t, r.Step(t.Context(), 1))
	if len(a.dispatched) != 0 || len(a.polled) != 1 {
		t.Fatalf("closed effect was contacted: dispatched=%d polled=%d", len(a.dispatched), len(a.polled))
	}
}

// 适配器预算由效果截止时间决定，开启追踪不得延长它。
func TestReconcilerBudgetFollowsEffectDeadline(t *testing.T) {
	for _, traced := range []bool{false, true} {
		r, e, _, a := reconcilerFixture(t)
		if traced {
			r.Tracer, _ = tracing.NewRecorder()
		}
		e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
		e.IdempotencyWindowSeconds = 1
		var budget time.Duration
		a.dispatch = func(ctx context.Context, _ effect.Effect) (*effect.Evidence, error) {
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Fatal("适配器调用缺少截止时间")
			}
			budget = time.Until(deadline)
			return nil, nil
		}
		start(t, r, e)
		must(t, r.Step(t.Context(), 1))
		if len(a.dispatched) != 1 || budget <= 0 || budget > time.Second {
			t.Fatalf("traced=%v dispatched=%d budget=%v", traced, len(a.dispatched), budget)
		}
	}
}

func TestReconcileSlowBatch(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(fmt.Sprintf("pg=%v", pg), func(t *testing.T) {
			r, e, c, a := reconcilerFixture(t)
			if pg {
				pool, _ := pgtest.FreshDatabase(t)
				r.Effects = effect.NewLedger(pgeffect.New(pool), c, nil)
			}
			gen := ids.Sequential("batch")
			e.ReconcileUntil = c.Now().Add(time.Hour)
			e.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID
			for range 16 {
				key, err := effect.NewKey(gen, e.SessionID)
				must(t, err)
				e.Key = key
				start(t, r, e)
			}
			stats, err := r.Effects.ReconcileStats(t.Context())
			must(t, err)
			if stats.Pending != 16 || !stats.Oldest.Equal(c.Now()) {
				t.Fatalf("pending %+v", stats)
			}
			abandoned, err := r.Effects.ClaimDueReconciles(t.Context(), 30*time.Second, 16)
			must(t, err)
			must(t, r.Step(t.Context(), 16))
			if len(abandoned) != 16 || len(a.polled) != 0 {
				t.Fatal("overlapping claims")
			}
			c.Advance(30 * time.Second)
			seen := map[string]int{}
			a.poll = func(row effect.Effect) *effect.Evidence {
				seen[row.EffectID]++
				c.Advance(4 * time.Second)
				return reconcileEvidence(row, effect.Succeeded)
			}
			must(t, r.Step(t.Context(), 16))
			if _, err := r.Effects.FinishReconcile(t.Context(), abandoned[0].Key, abandoned[0].ReconcileClaim, time.Time{}); !errors.Is(err, effect.ErrClaimLost) {
				t.Fatalf("stale lease: %v", err)
			}
			stats, err = r.Effects.ReconcileStats(t.Context())
			must(t, err)
			if stats.Pending != 0 || stats.Unknown != 0 {
				t.Fatalf("unsettled %+v", stats)
			}
			if len(seen) != 16 || len(a.polled) != 16 {
				t.Fatalf("queried %d distinct effects in %d polls", len(seen), len(a.polled))
			}
		})
	}
}

func TestRetryHandoffDeadline(t *testing.T) {
	now := time.Unix(100, 0)
	sent := effect.Effect{DispatchStage: effect.DispatchStarted, ReconcileClaim: 4, LastRetryClaim: 4, DeliveryNo: 2,
		ReconcileLeaseUntil: now.Add(time.Minute), ReconcileUntil: now.Add(2 * time.Minute),
		IdempotencyMode: v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY, IdempotencyWindowSeconds: 30, DispatchedAt: now,
		CancelDisposition: effect.CancelNone, OutcomeKnowledge: effect.Pending}
	must(t, effect.CheckRetryHandoff(sent, now.Add(30*time.Second-time.Nanosecond)))
	if err := effect.CheckRetryHandoff(sent, now.Add(30*time.Second)); !errors.Is(err, effect.ErrTransition) {
		t.Fatalf("at retry deadline: %v", err)
	}
	if err := effect.CheckRetryHandoff(sent, sent.ReconcileLeaseUntil); !errors.Is(err, effect.ErrClaimLost) {
		t.Fatalf("at lease deadline: %v", err)
	}
	sent.LastRetryClaim--
	if err := effect.CheckRetryHandoff(sent, now); !errors.Is(err, effect.ErrTransition) {
		t.Fatalf("wrong claim: %v", err)
	}
}

func TestRetryRequiresAuditTransaction(t *testing.T) {
	r, e, _, a := reconcilerFixture(t)
	e.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
	e.IdempotencyWindowSeconds = 2
	first := start(t, r, e)
	r.StartRetry = nil
	if err := r.Step(t.Context(), 1); !errors.Is(err, effect.ErrInvalid) {
		t.Fatalf("missing retry transaction: %v", err)
	}
	row, err := r.Effects.Get(t.Context(), e.Key)
	must(t, err)
	if row.DeliveryNo != first.DeliveryNo || len(a.dispatched) != 0 {
		t.Fatal("unaudited retry")
	}
}
