package service_test

import (
	"context"
	"errors"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var errOwnerUnavailable = errors.New("owner store unavailable")

type unavailableOwner struct{ lifecycle.Deletions }

func (unavailableOwner) GetEndUser(context.Context, string, string) (*lifecycle.EndUserTombstone, error) {
	return nil, errOwnerUnavailable
}

func (unavailableOwner) Blocked(context.Context, lifecycle.Scope) (bool, error) {
	return false, errOwnerUnavailable
}

type unavailableOwnerView struct{ storage.SessionView }

func (unavailableOwnerView) Blocked(context.Context, storage.Scope) (bool, error) {
	return false, errOwnerUnavailable
}

// 已经发出的调用保留未知结果，归属核验失败不能把迟到的证据当成一次有效确认。
func TestEvidenceRechecksOwnerAtTransaction(t *testing.T) {
	for _, phase := range []string{"deleted", "offline", "live"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			s, sid, wake := executionService(t)
			in, _ := submitInteractionEffect(t, s, sid, "user", v1.EffectKind_EFFECT_KIND_CAPABILITY, nil)
			key := effect.Key{SessionID: sid, EffectID: in.EffectID}
			read := func() effect.Effect {
				t.Helper()
				got, err := s.Effects.Get(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				return got
			}
			st, err := s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			row := read()
			cmd, err := service.ApprovalInputFromEffect(st, row)
			if err != nil {
				t.Fatal(err)
			}
			var calls int
			adapter := service.EffectDispatchAdapter{
				ID: row.AdapterID, Command: cmd,
				Dispatch: func(_ context.Context, _ *session.State, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
					calls++
					ev := interactionEvidence(sent)
					ev.Outcome, ev.ReceiverReceiptID = effect.Unknown, "unknown"
					return &ev, nil
				},
			}
			if err := s.DispatchEffect(ctx, sid, in.EffectID, adapter, effect.ApprovalProof{}); err != nil {
				t.Fatal(err)
			}
			st, err = s.Load(ctx, sid)
			if err != nil {
				t.Fatal(err)
			}
			before := wake.count
			tx, d := s.SessionTx, s.Deletions
			s.SessionTx = storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, f func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
				switch phase {
				case "deleted":
					if _, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "user", RequestID: "erase", RequestedAt: s.Store.Clock.Now()}); err != nil {
						return storage.SessionCommitResult{}, err
					}
				case "offline":
					return tx.Transact(ctx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
						return f(txCtx, unavailableOwnerView{view})
					})
				}
				return tx.Transact(ctx, scope, f)
			})
			row = read()
			ev := interactionEvidence(row)
			err = s.RecordEffectEvidence(ctx, ev)
			s.Deletions, s.SessionTx = d, tx
			if phase != "live" {
				if phase == "deleted" && (!errors.Is(err, session.ErrGone) || !errors.Is(err, effect.ErrDeleted)) {
					t.Errorf("deleted owner: %v", err)
				}
				if phase == "offline" && !errors.Is(err, errOwnerUnavailable) {
					t.Errorf("offline owner: %v", err)
				}
				if got := read(); got.OutcomeKnowledge != row.OutcomeKnowledge || wake.count != before {
					t.Errorf("outcome=%s want=%s wakes=%d", got.OutcomeKnowledge, row.OutcomeKnowledge, wake.count-before)
				}
				if err := eventlog.CheckHead(ctx, s.Store.Log, sid, st.Seq); err != nil {
					t.Errorf("log changed: %v", err)
				}
				if phase == "deleted" {
					return
				}
			} else if err != nil {
				t.Fatal(err)
			}
			// 重连后只重交相同回执。先前请求若已成功，重交也不能重复唤醒或再次调用。
			for range 2 {
				if err := s.RecordEffectEvidence(ctx, ev); err != nil {
					t.Fatal(err)
				}
			}
			if got := read(); got.OutcomeKnowledge != effect.Succeeded || calls != 1 || wake.count != before+1 {
				t.Fatalf("outcome=%s calls=%d wakes=%d", got.OutcomeKnowledge, calls, wake.count-before)
			}
			if err := eventlog.CheckHead(ctx, s.Store.Log, sid, st.Seq+1); err != nil {
				t.Fatal(err)
			}
		})
	}
}
