package wiring_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func eachSessionTx(t *testing.T, test func(*testing.T, *service.Service, string)) {
	t.Helper()
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			stores := wiring.Memory(clock.Real{})
			if backend == "postgres" {
				pool, n := pgtest.Fresh(t)
				stores = pgwiring.Postgres(pool, n, clock.Real{})
			}
			k, st := activeProjection(t, stores)
			test(t, k.Service, st.SessionID)
		})
	}
}

func TestExecutionExcludesIndependentWrites(t *testing.T) {
	eachSessionTx(t, func(t *testing.T, svc *service.Service, sid string) {
		ctx := t.Context()
		budgets := usage.ProtectBudgets(usage.NewMemBudgets(), svc.Deletions)
		initBudget := func(ctx context.Context) error {
			return budgets.InitBudget(ctx, "biz", "u", "exec", sid, map[string]int64{"calls": 10}, time.Now())
		}
		stop := errors.New("rollback")
		if err := svc.ExecutionTransaction(ctx, lifecycle.Scope{SessionID: sid}, func(tx context.Context, _ service.ExecutionStores) error {
			if err := initBudget(context.WithoutCancel(tx)); err == nil {
				t.Error("independent budget operation entered session transaction")
			}
			return stop
		}); !errors.Is(err, stop) {
			t.Fatal(err)
		}
		if _, err := budgets.GetBudget(ctx, "biz", "u", "exec"); !errors.Is(err, usage.ErrBudgetNotFound) {
			t.Fatalf("budget persisted across rollback, err=%v", err)
		}
		if err := initBudget(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestProposalWriteIsConfinedToOneSession(t *testing.T) {
	eachSessionTx(t, func(t *testing.T, svc *service.Service, sid string) {
		ctx := t.Context()
		c := svc.Store.Clock
		digest := "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
		id, err := ids.WithSession("prop", "one", sid)
		if err != nil {
			t.Fatal(err)
		}
		r := effect.ProposalReceipt{SessionID: sid, ProposalID: id, ProposalDigest: digest, AcceptedSeq: 3, ResultJSON: []byte("{}")}
		row := func(sessionID, token string) effect.Effect {
			key, err := effect.NewKey(ids.Sequential(token), sessionID)
			if err != nil {
				t.Fatal(err)
			}
			return effect.Effect{Key: key, ExecID: "exec", AdapterID: "adapter", CapabilityID: "cap", CapabilityVersion: "v1", Recipient: "recipient", Resource: "resource", DispatchStage: effect.Ready, ParamsSHA256: digest, ProjectionSHA256: digest, ReconcileUntil: c.Now().Add(time.Hour)}
		}
		other, err := ids.Sequential("other").Session("u")
		if err != nil {
			t.Fatal(err)
		}
		one, two, foreign := row(sid, "one"), row(sid, "two"), row(other, "foreign")
		write := func(tx context.Context, e effect.Effects, p effect.ProposalReceipts, rows []effect.Effect) ([]effect.Effect, error) {
			return effect.CommitProposal(tx, e, p, r, rows)
		}
		checkNothing := func() {
			t.Helper()
			for _, e := range []effect.Effect{one, two, foreign} {
				if _, err := svc.Effects.Get(ctx, e.Key); !errors.Is(err, effect.ErrNotFound) {
					t.Fatalf("residual effect, err=%v", err)
				}
			}
			if _, err := svc.ProposalReceipts.GetProposalReceipt(ctx, sid, id); !errors.Is(err, effect.ErrNotFound) {
				t.Fatalf("residual receipt, err=%v", err)
			}
		}
		for _, tc := range []struct {
			name string
			rows []effect.Effect
			want error
		}{
			{"mixed sessions", []effect.Effect{one, foreign}, effect.ErrInvalid},
			{"duplicate effect", []effect.Effect{one, one}, effect.ErrConflict},
		} {
			err := svc.ExecutionTransaction(ctx, lifecycle.Scope{SessionID: sid}, func(tx context.Context, s service.ExecutionStores) error {
				_, err := write(tx, s.Effects, s.Proposals, tc.rows)
				return err
			})
			if !errors.Is(err, tc.want) {
				t.Errorf("%s err=%v, want=%v", tc.name, err, tc.want)
			}
			checkNothing()
		}
		if _, err := write(ctx, svc.Effects, svc.ProposalReceipts, []effect.Effect{one, two}); !errors.Is(err, effect.ErrInvalid) {
			t.Errorf("unscoped batch accepted, err=%v", err)
		}
		checkNothing()
		stop := errors.New("rollback after insert")
		err = svc.ExecutionTransaction(ctx, lifecycle.Scope{SessionID: sid}, func(tx context.Context, s service.ExecutionStores) error {
			if _, err := write(tx, s.Effects, s.Proposals, []effect.Effect{one, two}); err != nil {
				return err
			}
			return stop
		})
		if !errors.Is(err, stop) {
			t.Fatal(err)
		}
		checkNothing()
		err = svc.ExecutionTransaction(ctx, lifecycle.Scope{SessionID: sid}, func(tx context.Context, s service.ExecutionStores) error {
			created, err := write(tx, s.Effects, s.Proposals, []effect.Effect{one, two})
			if err != nil {
				return err
			}
			if len(created) != 2 || created[0].Key != one.Key || created[1].Key != two.Key {
				t.Error("unexpected result order")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range []effect.Effect{one, two} {
			if stored, err := svc.Effects.Get(ctx, e.Key); err != nil || stored.OutcomeKnowledge != effect.Pending || stored.AuthorizationEpoch != 1 {
				t.Fatalf("incorrect persisted effect, err=%v", err)
			}
		}
		if stored, err := svc.ProposalReceipts.GetProposalReceipt(ctx, sid, id); err != nil || stored.AcceptedSeq != 3 {
			t.Fatalf("receipt after commit, err=%v", err)
		}
	})
}

func TestTransactionAllowsOnlyLocalDisclosureChecks(t *testing.T) {
	eachSessionTx(t, func(t *testing.T, svc *service.Service, sid string) {
		ctx := t.Context()
		req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "biz", EndUser: "u", Destination: "u", TaintContext: policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_PLATFORM_SYSTEM}}
		evaluator := &policy.Evaluator{}
		if _, err := evaluator.AuthorizeDisclosure(ctx, req); err != nil {
			t.Fatal(err)
		}
		if err := svc.ExecutionTransaction(ctx, lifecycle.Scope{SessionID: sid}, func(tx context.Context, _ service.ExecutionStores) error {
			if _, err := policy.CheckBoundary(req); err != nil {
				return err
			}
			if _, err := evaluator.AuthorizeDisclosure(context.WithoutCancel(tx), req); !errors.Is(err, policy.ErrDenied) {
				t.Errorf("external disclosure inside transaction err=%v", err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestMemoryTransactionAcceptsOnlyItsShard(t *testing.T) {
	ctx := t.Context()
	loc := splitLocator(t)
	parts := map[int]wiring.Stores{0: wiring.MemoryShard(clock.Real{}, loc), 1: wiring.MemoryShard(clock.Real{}, loc)}
	stores, err := wiring.Sharded(ctx, loc, parts, wiring.ShardOptions{})
	if err != nil {
		t.Fatal(err)
	}
	user := userIn(loc, 1)
	sid, other := keysIn(t, loc, 0, user), keysIn(t, loc, 1, user)
	k, _ := activeProjectionFor(t, stores, sid, user)
	var expired context.Context
	if err := k.Service.ExecutionTransaction(ctx, lifecycle.Scope{SessionID: sid}, func(tx context.Context, _ service.ExecutionStores) error {
		expired = tx
		if _, err := stores.Log.Read(tx, other, 0, 1); err == nil {
			t.Error("cross-shard access accepted")
		}
		_, err := stores.Log.Read(tx, sid, 0, 1)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Log.Read(expired, sid, 0, 1); err == nil {
		t.Fatal("expired transaction accepted")
	}
	if _, err := stores.Log.Read(ctx, other, 0, 1); err != nil {
		t.Fatal(err)
	}
}
