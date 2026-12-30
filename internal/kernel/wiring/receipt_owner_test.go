package wiring_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// 使用真实的提案、派发和账本，保留一次执行状态未明的外部调用。
func pendingReceipt(t *testing.T, k *wiring.Kernel, st *session.State) effect.Evidence {
	t.Helper()
	ctx := t.Context()
	s := k.Service
	s.ResolveEffect = func(context.Context, *session.State, *v2.EffectIntent) (service.EffectPolicy, error) {
		return service.EffectPolicy{
			AdapterID: "device", ReconcileUntil: time.Now().Add(time.Hour), AllowWithoutApproval: true, LocalDestination: true,
			Capability: &v2.AdapterCapabilitySpec{CapabilityId: "confirm", CapabilityVersion: "v1", CanonicalizerVersion: "jcs"},
		}, nil
	}
	digest, err := jcs.ParamsSHA256([]byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	p := projectionProposal(st)
	p.Control.Kind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
	p.Intents = []*v2.EffectIntent{{IntentId: "confirm", Kind: v2.EffectKind_EFFECT_KIND_CAPABILITY,
		CapabilityId: "confirm", CapabilityVersion: "v1", Recipient: "device", Resource: "review", ParamsJson: []byte("{}"),
		SafetyProjection: &v2.SafetyProjection{Recipient: "device", PayloadSha256: digest}}}
	reply, err := s.SubmitProposal(ctx, st.SessionID, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := effect.Key{SessionID: st.SessionID, EffectID: reply.GetEffectIdsByIntent()["confirm"]}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Store.Sync(ctx, st); err != nil {
		t.Fatal(err)
	}
	cmd, err := service.ApprovalInputFromEffect(st, row)
	if err != nil {
		t.Fatal(err)
	}
	var ev effect.Evidence
	err = s.DispatchEffect(ctx, key.SessionID, key.EffectID, service.EffectDispatchAdapter{
		ID: row.AdapterID, Command: cmd, Dispatch: func(_ context.Context, sent effect.Effect, _ effect.ApprovalInput, _ effect.ApprovalProof) (*effect.Evidence, error) {
			ev = effect.Evidence{Key: key, AdapterID: sent.AdapterID, Recipient: sent.Recipient, ParamsSHA256: sent.ParamsSHA256,
				DispatchEpoch: sent.DispatchEpoch, ReceiverReceiptID: "pending", Outcome: effect.Unknown}
			return &ev, nil
		},
	}, effect.ApprovalProof{})
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Store.Sync(ctx, st); err != nil {
		t.Fatal(err)
	}
	ev.ReceiverReceiptID, ev.Outcome = "confirmed", effect.Succeeded
	return ev
}

func TestEvidenceBracketsForeignOwner(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		for _, phase := range []string{"deleted_before", "offline_before", "deleted_after", "offline_after"} {
			t.Run(backend+"/"+phase, func(t *testing.T) {
				ctx := t.Context()
				k, st, offline, erase := foreignOwnerProjection(t, backend)
				ev := pendingReceipt(t, k, st)
				tx := k.Service.ExecutionTransaction
				k.Service.ExecutionTransaction = func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
					switch phase {
					case "deleted_before":
						erase()
					case "offline_before":
						offline.Store(true)
					}
					err := tx(ctx, scope, fn)
					switch phase {
					case "deleted_after":
						erase()
					case "offline_after":
						offline.Store(true)
					}
					return err
				}
				err := k.Service.RecordEffectEvidence(ctx, ev)
				unavailable := offline.Load()
				offline.Store(false)
				k.Service.ExecutionTransaction = tx
				want := effect.ErrDeleted
				if unavailable {
					want = shard.ErrUnavailable
				}
				if !errors.Is(err, want) {
					t.Fatalf("receipt err=%v want=%v", err, want)
				}
				check := func(committed bool) {
					t.Helper()
					row, err := k.Stores.Effects.Get(ctx, ev.Key)
					if err != nil {
						t.Fatal(err)
					}
					events, err := k.Store.Log.Read(ctx, ev.SessionID, st.Seq, 0)
					if err != nil {
						t.Fatal(err)
					}
					if committed {
						if len(events) != 1 || events[0].GetEffectEvidenceRecorded().GetReceiverReceiptId() != ev.ReceiverReceiptID || row.OutcomeKnowledge != effect.Succeeded {
							t.Fatalf("outcome=%s events=%d", row.OutcomeKnowledge, len(events))
						}
					} else if len(events) != 0 || row.OutcomeKnowledge == effect.Succeeded {
						t.Fatalf("forbidden commit outcome=%s events=%d", row.OutcomeKnowledge, len(events))
					}
				}
				committed := phase == "deleted_after" || phase == "offline_after"
				check(committed)
				err = k.Service.RecordEffectEvidence(ctx, ev)
				if unavailable {
					if err != nil {
						t.Fatal(err)
					}
					check(true)
				} else {
					if !errors.Is(err, effect.ErrDeleted) {
						t.Fatalf("receipt replay: %v", err)
					}
					check(committed)
				}
			})
		}
	}
}

type eraseOnEvidence struct {
	effect.Effects
	erase func() error
}

func (x eraseOnEvidence) RecordEvidence(ctx context.Context, ev effect.Evidence) (effect.Effect, bool, error) {
	row, inserted, err := x.Effects.RecordEvidence(ctx, ev)
	if err == nil {
		err = x.erase()
	}
	return row, inserted, err
}

// 在效果行已经更新、会话事件尚未追加时提交注销，事务必须同时撤回账本、日志和唤醒。
func TestEvidenceRollsBackWhenLocalOwnerDeletedDuringTransaction(t *testing.T) {
	for _, backend := range []string{"memory", "postgres", "memory-after-stage", "memory-replay", "postgres-replay"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			stores := wiring.Memory(clock.Real{})
			if backend == "postgres" || backend == "postgres-replay" {
				pool, n := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, n, clock.Real{})
			}
			k, st := activeProjection(t, stores)
			ev := pendingReceipt(t, k, st)
			if backend == "postgres-replay" || backend == "memory-replay" {
				if err := k.Service.RecordEffectEvidence(ctx, ev); err != nil {
					t.Fatal(err)
				}
				if err := k.Store.Sync(ctx, st); err != nil {
					t.Fatal(err)
				}
			}
			if err := k.Stores.Queue.Remove(ctx, ev.SessionID); err != nil {
				t.Fatal(err)
			}
			q := k.Stores.Queue.(workqueue.Inspector)
			if has, err := q.Contains(ctx, ev.SessionID); err != nil || has {
				t.Fatalf("fixture queue=%v err=%v", has, err)
			}
			before, err := k.Stores.Effects.Get(ctx, ev.Key)
			if err != nil {
				t.Fatal(err)
			}
			tx := k.Service.ExecutionTransaction
			k.Service.ExecutionTransaction = func(call context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
				return tx(call, scope, func(txctx context.Context, s service.ExecutionStores) error {
					erase := func() error {
						_, err := k.Service.Deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "biz", EndUser: "u", RequestID: "erase", RequestedAt: time.Now()})
						return err
					}
					if backend == "memory-after-stage" {
						if err := fn(txctx, s); err != nil {
							return err
						}
						return erase()
					}
					s.Effects = eraseOnEvidence{s.Effects, erase}
					return fn(txctx, s)
				})
			}
			if err := k.Service.RecordEffectEvidence(ctx, ev); !errors.Is(err, effect.ErrDeleted) {
				t.Errorf("receipt: %v", err)
			}
			if row, err := k.Stores.Effects.Get(ctx, ev.Key); err != nil || row != before {
				t.Errorf("changed ledger=%v err=%v", row != before, err)
			}
			if events, err := k.Store.Log.Read(ctx, ev.SessionID, st.Seq, 0); err != nil || len(events) != 0 {
				t.Errorf("events=%d err=%v", len(events), err)
			}
			if has, err := q.Contains(ctx, ev.SessionID); err != nil || has {
				t.Errorf("queue=%v err=%v", has, err)
			}
		})
	}
}
