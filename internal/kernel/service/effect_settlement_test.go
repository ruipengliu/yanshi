package service_test

import (
	"context"
	"errors"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestEffectBudgetSettlement(t *testing.T) {
	for _, mode := range []string{"cancel", "failure", "lost_reply", "repair"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			s, sid, wake := executionService(t)
			store := &unavailableInteractionBudget{BudgetStore: usage.NewMemBudgets()}
			s.Budgets = store
			charges := map[string]int64{"calls": 1, "claims": 3}
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(store.InitBudget(ctx, "biz", "user", "exec", sid, charges, s.Store.Clock.Now()))
			in, _ := submitInteractionEffect(t, s, sid, "user", v2.EffectKind_EFFECT_KIND_CAPABILITY, charges)
			key := effect.Key{SessionID: sid, EffectID: in.EffectID}
			check := func(state usage.ReservationState, held, calls int64) {
				t.Helper()
				b, err := store.GetBudget(ctx, "biz", "user", "exec")
				must(err)
				for dim, n := range charges {
					r, err := store.GetReservation(ctx, usage.BudgetReservationKey{BudgetKey: b.BudgetKey, EffectID: key.EffectID, Dimension: dim})
					must(err)
					want := int64(0)
					if dim == "calls" {
						want = calls
					}
					if r.State != state || b.Reserved[dim] != held*n || b.Consumed[dim] != want {
						t.Fatalf("%s: state=%s reserved=%d consumed=%d", dim, r.State, b.Reserved[dim], b.Consumed[dim])
					}
				}
			}
			if mode == "cancel" {
				for range 2 {
					must(s.CancelEffect(ctx, sid, key.EffectID))
					check(usage.BudgetReleasedUnstarted, 0, 0)
				}
				return
			}
			st, err := s.Load(ctx, sid)
			must(err)
			row, err := s.Effects.Get(ctx, key)
			must(err)
			cmd, err := service.ApprovalInputFromEffect(st, row)
			must(err)
			var ev effect.Evidence
			adapter := service.EffectDispatchAdapter{
				ID: row.AdapterID, Command: cmd,
				Dispatch: func(_ context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
					ev = effect.Evidence{
						Key: key, AdapterID: sent.AdapterID, Recipient: sent.Recipient,
						ParamsSHA256: sent.ParamsSHA256, DispatchEpoch: sent.DispatchEpoch,
						Outcome: effect.Unknown, ReceiverReceiptID: "unknown",
					}
					return &ev, nil
				},
			}
			must(s.DispatchEffect(ctx, sid, key.EffectID, adapter, effect.ApprovalProof{}))
			check(usage.BudgetUnknownHeld, 1, 0)
			// 已派发的取消不能证明接收方未执行，重放也不能释放未知占用。
			for range 2 {
				must(s.CancelEffect(ctx, sid, key.EffectID))
				check(usage.BudgetUnknownHeld, 1, 0)
			}
			ev.Outcome, ev.ReceiverReceiptID = effect.FailedConfirmed, "failed"
			tx := s.ExecutionTransaction
			if mode == "lost_reply" {
				s.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, f func(context.Context, service.ExecutionStores) error) error {
					if err := tx(ctx, scope, f); err != nil {
						return err
					}
					return shard.ErrUnavailable
				}
			}
			store.unavailable = mode == "repair"
			err = s.RecordEffectEvidence(ctx, ev)
			s.ExecutionTransaction, store.unavailable = tx, false
			if mode == "failure" {
				must(err)
			} else if !errors.Is(err, shard.ErrUnavailable) {
				t.Fatalf("未保留提交或结算错误: %v", err)
			}
			if mode == "repair" {
				check(usage.BudgetUnknownHeld, 1, 0)
				must(s.ReconcileBudgets(ctx, 10))
			}
			check(usage.BudgetSettled, 0, 1)
			before := wake.count
			must(s.RecordEffectEvidence(ctx, ev))
			check(usage.BudgetSettled, 0, 1)
			if wake.count != before {
				t.Fatal("重复回执再次唤醒执行")
			}
		})
	}
}
