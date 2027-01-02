package wiring_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/spi/storage"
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
		now := c.Now().UTC().Truncate(time.Microsecond)
		row := func(sessionID, token string) effect.Effect {
			key, err := effect.NewKey(ids.Sequential(token), sessionID)
			if err != nil {
				t.Fatal(err)
			}
			e, err := effect.InitializeEffect(effect.Effect{Key: key, ExecID: "exec", AdapterID: "adapter", CapabilityID: "cap", CapabilityVersion: "v1", Recipient: "recipient", Resource: "resource", DispatchStage: effect.Ready, ParamsSHA256: digest, ProjectionSHA256: digest, ReconcileUntil: now.Add(time.Hour)}, now)
			if err != nil {
				t.Fatal(err)
			}
			return e
		}
		other, err := ids.Sequential("other").Session("u")
		if err != nil {
			t.Fatal(err)
		}
		one, two, foreign := row(sid, "one"), row(sid, "two"), row(other, "foreign")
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
			_, err := svc.SessionTx.Transact(ctx, lifecycle.Scope{SessionID: sid}, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
				return storage.SessionCommit{Proposal: &storage.ProposalCommit{Receipt: r, Effects: tc.rows}}, nil
			})
			if !errors.Is(err, tc.want) {
				t.Errorf("%s err=%v, want=%v", tc.name, err, tc.want)
			}
			checkNothing()
		}
		foreignReceipt := r
		foreignReceipt.SessionID = foreign.SessionID
		if _, err := svc.SessionTx.Transact(ctx, lifecycle.Scope{SessionID: sid}, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
			return storage.SessionCommit{Proposal: &storage.ProposalCommit{Receipt: foreignReceipt, Effects: []effect.Effect{one, two}}}, nil
		}); !errors.Is(err, storage.ErrInvalid) {
			t.Errorf("cross-session proposal receipt accepted, err=%v", err)
		}
		checkNothing()
		stop := errors.New("rollback after insert")
		_, err = svc.SessionTx.Transact(ctx, lifecycle.Scope{SessionID: sid}, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
			return storage.SessionCommit{Proposal: &storage.ProposalCommit{Receipt: r, Effects: []effect.Effect{one, two}}}, stop
		})
		if !errors.Is(err, stop) {
			t.Fatal(err)
		}
		checkNothing()
		_, err = svc.SessionTx.Transact(ctx, lifecycle.Scope{SessionID: sid}, func(context.Context, storage.SessionView) (storage.SessionCommit, error) {
			return storage.SessionCommit{Proposal: &storage.ProposalCommit{Receipt: r, Effects: []effect.Effect{one, two}}}, nil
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
		req := policy.DisclosureRequest{Exit: policy.ExitReplyArtifact, Local: true, BusinessLine: "biz", EndUser: "u", Destination: "u", TaintContext: policy.TaintContext{Provenance: v1.Provenance_PROVENANCE_PLATFORM_SYSTEM}}
		evaluator := &policy.Evaluator{}
		if _, err := evaluator.AuthorizeDisclosure(ctx, req); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.SessionTx.Transact(ctx, lifecycle.Scope{SessionID: sid}, func(tx context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
			if _, err := policy.CheckBoundary(req); err != nil {
				return storage.SessionCommit{}, err
			}
			if _, err := evaluator.AuthorizeDisclosure(context.WithoutCancel(tx), req); !errors.Is(err, policy.ErrDenied) {
				t.Errorf("external disclosure inside transaction err=%v", err)
			}
			return storage.SessionCommit{}, nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}
