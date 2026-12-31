package e2e

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestExpiredApprovalAfterDispatch(t *testing.T) {
	for _, kind := range []string{"poll", "unknown", "postgres"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			stores := wiring.Memory(clk)
			if kind == "postgres" {
				pool, n := pgtest.FreshDatabase(t)
				stores = pgwiring.Postgres(pool, n, clk)
			}
			gen := ids.Sequential("approval")
			core, p, cmd := newExecutionCore(t, stores, clk, gen)
			svc := core.Service
			keys, err := auth.NewKernelKeyring(clk, 0)
			executionMust(t, err)
			executionMust(t, keys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval"))
			svc.KernelKeys = keys
			sid, err := gen.Session("user")
			executionMust(t, err)
			seedExecution(ctx, t, core.Store, sid)
			resolve := svc.ResolveEffect
			svc.ResolveEffect = func(ctx context.Context, st *session.State, i *v1.EffectIntent) (service.EffectPolicy, error) {
				rules, err := resolve(ctx, st, i)
				rules.AllowWithoutApproval = false
				rules.Capability.IdempotencyMode = v1.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
				rules.Capability.IdempotencyWindowSeconds = 600
				if kind == "unknown" {
					rules.Capability.ReconcileMode = v1.ReconcileMode_RECONCILE_MODE_NONE
				}
				return rules, err
			}
			res, err := svc.SubmitProposal(ctx, sid, p, nil)
			executionMust(t, err)
			key := effect.Key{SessionID: sid, EffectID: res.EffectIdsByIntent["send"]}
			executionMust(t, svc.Decide(ctx, sid, key.EffectID, true, "end_user:user"))
			row, err := stores.Effects.Get(ctx, key)
			executionMust(t, err)
			cmd.Approver = row.ApprovalApprover
			calls := 0
			executionMust(t, svc.DispatchEffect(ctx, sid, key.EffectID, service.EffectDispatchAdapter{ID: "adapter", Command: cmd, Dispatch: func(_ context.Context, e effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
				calls++
				row = e
				return nil, nil
			}}, service.ApprovalProofFromEffect(row)))
			clk.Advance(effect.MaxApprovalTTL)
			if err := svc.CancelExpiredApproval(ctx, key); !errors.Is(err, service.ErrConflict) {
				t.Fatalf("cancel after dispatch: %v", err)
			}
			r := core.Reconciler(executionPoller{effect.Evidence{Key: key, AdapterID: row.AdapterID, Recipient: row.Recipient, ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, ReceiverReceiptID: "first", Outcome: effect.Succeeded}})
			if err := r.Step(ctx, 1); !errors.Is(err, auth.ErrApprovalExpired) {
				t.Fatalf("retry authorization: %v", err)
			}
			after, err := stores.Effects.Get(ctx, key)
			executionMust(t, err)
			want := effect.Succeeded
			if kind == "unknown" {
				want = effect.Unknown
			}
			st, err := svc.Load(ctx, sid)
			executionMust(t, err)
			if after.OutcomeKnowledge != want || after.CancelDisposition != effect.CancelNone || after.DeliveryNo != 1 || calls != 1 || !after.ReconcileLeaseUntil.IsZero() || st.EffectStates.Get(key.EffectID).OutcomeSeq == 0 {
				t.Fatalf("outcome=%s deliveries=%d lease=%v", after.OutcomeKnowledge, after.DeliveryNo, after.ReconcileLeaseUntil)
			}
		})
	}
}

func TestExpiredApprovalCompensation(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1700000000, 0))
			gen := ids.Sequential("expire")
			stores := wiring.Memory(clk)
			if backend == "postgres" {
				pool, n := pgtest.FreshDatabase(t)
				stores = pgwiring.Postgres(pool, n, clk)
			}
			core, p, _ := newExecutionCore(t, stores, clk, gen)
			sid, err := gen.Session("user")
			executionMust(t, err)
			seedExecution(ctx, t, core.Store, sid)
			svc := core.Service
			svc.KernelKeys, err = auth.NewKernelKeyring(clk, 0)
			executionMust(t, err)
			executionMust(t, svc.KernelKeys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval"))
			resolve := svc.ResolveEffect
			svc.ResolveEffect = func(ctx context.Context, st *session.State, i *v1.EffectIntent) (service.EffectPolicy, error) {
				rules, err := resolve(ctx, st, i)
				rules.AllowWithoutApproval = false
				return rules, err
			}
			res, err := svc.SubmitProposal(ctx, sid, p, nil)
			executionMust(t, err)
			key := effect.Key{SessionID: sid, EffectID: res.EffectIdsByIntent["send"]}
			executionMust(t, svc.Decide(ctx, sid, key.EffectID, true, "end_user:user"))
			st, err := svc.Load(ctx, sid)
			executionMust(t, err)
			if err := svc.CancelExpiredApproval(ctx, key); !errors.Is(err, service.ErrConflict) {
				t.Fatalf("premature expiry %v", err)
			}
			clk.Advance(effect.MaxApprovalTTL)
			tx := svc.ExecutionTransaction
			svc.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
				return tx(ctx, scope, func(ctx context.Context, stores service.ExecutionStores) error {
					copyStore := *stores.Store
					copyStore.Waking = crashApprovalWake{}
					stores.Store = &copyStore
					return fn(ctx, stores)
				})
			}
			if err := svc.CancelExpiredApproval(ctx, key); err == nil {
				t.Fatal("missing wake failure")
			}
			svc.ExecutionTransaction = tx
			row, err := stores.Effects.Get(ctx, key)
			executionMust(t, err)
			if row.CancelDisposition != effect.CancelNone || row.ApprovalProofToken == "" {
				t.Fatal("wake failed without rollback")
			}
			executionMust(t, core.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{ExecId: "exec", ExecEpoch: 2, BizVersion: "v1"}}}))
			before := st.Seq
			var wg sync.WaitGroup
			for range 2 {
				wg.Go(func() {
					if err := svc.CancelExpiredApproval(ctx, key); err != nil {
						t.Errorf("concurrent expiry: %v", err)
					}
				})
			}
			wg.Wait()
			executionMust(t, svc.CancelExpiredApproval(ctx, key))
			after, err := svc.Load(ctx, sid)
			executionMust(t, err)
			if after.Seq != before+1 || after.EffectStates.Get(key.EffectID).OutcomeSeq != after.Seq {
				t.Fatal("duplicate expiry")
			}
		})
	}
}
