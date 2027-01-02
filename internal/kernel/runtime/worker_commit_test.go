package runtime

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type commitFixture struct {
	*drainSetup
	decisions, submits int
	submit             func(context.Context, *v1.Proposal) (*v1.SubmitProposalResponse, error)
}

func newCommitFixture(t *testing.T) *commitFixture {
	t.Helper()
	f := &commitFixture{drainSetup: newDrainSetup(t, 0)}
	f.w.cfg.MaxDeciderErrors = 1
	f.w.cfg.StepErrorBudget = 3 * time.Second
	f.w.cfg.ExecutionLoops = fakeLoops{loop: fakeLoop{decide: func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
		f.decisions++
		return &v1.Proposal{
			ProposalId: fmt.Sprintf("p%d", f.decisions), ExecId: req.ExecId, ExecEpoch: req.ExecEpoch,
			ExpectedStateRev: req.StateRev, ConsumedSeq: req.FactsThrough, Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	}}}
	f.w.cfg.ExecutionService = fakeExecService{submit: func(ctx context.Context, _ string, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
		f.submits++
		return f.submit(ctx, p)
	}}
	mustStep(t, f.w)
	return f
}

func (f *commitFixture) accept(ctx context.Context, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
	st, err := f.store.Load(ctx, f.sid)
	if err != nil {
		return nil, err
	}
	ev := &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
		ExecId: p.ExecId, ExecEpoch: p.ExecEpoch, ProposalId: p.ProposalId, StateRev: p.ExpectedStateRev + 1,
		ConsumedSeq: p.ConsumedSeq, ControlKind: p.Control.GetKind(), ExactSnapshot: p.NewExactSnapshot,
	}}}
	if err := f.store.Commit(ctx, st, ev); err != nil {
		return nil, err
	}
	return &v1.SubmitProposalResponse{Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, nil
}

func TestCommitRetryPreservesDecision(t *testing.T) {
	f := newCommitFixture(t)
	f.submit = func(ctx context.Context, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
		if p.ProposalId != "p1" {
			t.Fatalf("changed proposal on retry: %s", p.ProposalId)
		}
		if f.submits <= 3 {
			return nil, errors.New("simulated unavailable storage")
		}
		return f.accept(ctx, p)
	}
	for range 3 {
		_, err := f.w.Step(t.Context())
		if err == nil || f.w.st.Active() == nil {
			t.Fatalf("transient commit failure exhausted the decision budget: %v", err)
		}
	}
	mustStep(t, f.w)
	x := f.w.st.Executions.Get("r1")
	if f.decisions != 1 || f.submits != 4 || x.Status != session.ExecutionDone || x.StateRev != 1 || x.FailureCode != "" {
		t.Fatalf("decisions=%d submits=%d status=%v rev=%d failure=%q", f.decisions, f.submits, x.Status, x.StateRev, x.FailureCode)
	}
}

func TestCommitLostResponseObservesLog(t *testing.T) {
	f := newCommitFixture(t)
	f.submit = func(ctx context.Context, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
		if _, err := f.accept(ctx, p); err != nil {
			t.Fatal(err)
		}
		return nil, errors.New("response lost after commit")
	}
	mustStep(t, f.w)
	mustStep(t, f.w)
	if f.decisions != 1 || f.submits != 1 || f.q.Has(f.sid) {
		t.Fatalf("lost response caused repeat work: decisions=%d submits=%d", f.decisions, f.submits)
	}
}

func TestCommitUnavailableParksWithoutFailingExecution(t *testing.T) {
	f := newCommitFixture(t)
	f.submit = func(context.Context, *v1.Proposal) (*v1.SubmitProposalResponse, error) {
		return nil, errors.New("simulated outage")
	}
	ctx := t.Context()
	_, _ = f.w.Step(ctx)
	f.store.Clock.(*clock.Fake).Advance(f.w.cfg.StepErrorBudget)
	_, _ = f.w.Step(ctx)
	st, err := f.store.Load(ctx, f.sid)
	if err != nil {
		t.Fatal(err)
	}
	if f.w.lease != nil || !f.q.Has(f.sid) || st.Active() == nil || st.Active().StateRev != 0 || f.decisions != 1 {
		t.Fatal("unresolved commit should yield the lease without recording execution failure")
	}
	if _, err := f.q.Claim(ctx, "other", time.Minute, workqueue.Pool{}); !errors.Is(err, workqueue.ErrEmpty) {
		t.Fatalf("outage did not back off: %v", err)
	}
}

func TestCommitRejectionIsNotDeciderFailure(t *testing.T) {
	f := newCommitFixture(t)
	f.submit = func(context.Context, *v1.Proposal) (*v1.SubmitProposalResponse, error) {
		return nil, service.ErrInvalid
	}
	mustStep(t, f.w)
	if got := f.w.st.Executions.Get("r1").FailureCode; got != "proposal_rejected" || f.submits != 1 {
		t.Fatalf("invalid proposal: failure=%q submits=%d", got, f.submits)
	}
}

func TestCommitRetryInvalidatedByNewFacts(t *testing.T) {
	for _, change := range []string{"steer", "interrupt", "lease_lost"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			f := newCommitFixture(t)
			f.submit = func(ctx context.Context, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
				if f.submits == 1 {
					return nil, errors.New("unavailable")
				}
				if p.ProposalId == "p1" {
					t.Fatal("reused stale decision after authority changed")
				}
				return f.accept(ctx, p)
			}
			if _, err := f.w.Step(ctx); err == nil {
				t.Fatal("missing commit failure")
			}
			st, err := f.store.Load(ctx, f.sid)
			if err != nil {
				t.Fatal(err)
			}
			switch change {
			case "steer":
				err = f.store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_InputAccepted{
					InputAccepted: &v1.InputAccepted{ExecId: "r1", Steered: true},
				}})
			case "interrupt":
				err = f.store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_ExecutionInterrupted{
					ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: "r1", By: "user"},
				}})
			case "lease_lost":
				f.store.Clock.(*clock.Fake).Advance(f.w.cfg.LeaseTTL)
				_, err = f.q.Claim(ctx, "new-worker", time.Minute, workqueue.Pool{})
			}
			if err != nil {
				t.Fatal(err)
			}
			mustStep(t, f.w)
			want := 1
			if change == "steer" {
				want = 2
			}
			if f.decisions != want || f.submits != want || f.w.pending != nil {
				t.Fatalf("decisions=%d submits=%d, want %d with no pending retry", f.decisions, f.submits, want)
			}
		})
	}
}

// 发送之前的版本冲突和数据库故障不应触发外部调用，也不应耗尽模型重试预算。
func TestDecisionBuildFailureDoesNotSpendModelBudget(t *testing.T) {
	for _, cause := range []error{eventlog.ErrConflict, errors.New("storage offline")} {
		t.Run(cause.Error(), func(t *testing.T) {
			f := newCommitFixture(t)
			original := f.w.cfg.ExecutionService
			f.w.cfg.ExecutionService = fakeExecService{build: func(context.Context, *session.State, string) (*v1.DecideRequest, error) { return nil, cause }}
			_, err := f.w.Step(t.Context())
			if errors.Is(cause, eventlog.ErrConflict) {
				if err != nil || f.w.st != nil {
					t.Fatalf("stale projection not discarded: %v", err)
				}
			} else if !errors.Is(err, cause) {
				t.Fatalf("lost storage error: %v", err)
			}
			if f.decisions != 0 || f.submits != 0 || f.w.deciderErrors != 0 {
				t.Fatal("failed preparation reached decider or spent model budget")
			}
			f.submit = f.accept
			f.w.cfg.ExecutionService = original
			mustStep(t, f.w)
			if f.decisions != 1 || f.submits != 1 {
				t.Fatalf("recovery decisions=%d submits=%d", f.decisions, f.submits)
			}
		})
	}
}

// 删除可能发生在执行已加载、策略钩子等待结果期间。之后的拒绝不能生成新的失败事件。
func TestDisclosureDenialAfterDeletionStopsWorker(t *testing.T) {
	for _, scope := range []string{"session", "account"} {
		t.Run(scope, func(t *testing.T) {
			f := newCommitFixture(t)
			h := f.w.st.Seq
			d := memstore.New(memstore.Options{}).CoreStores().Deletions
			f.store.Deletions = d
			f.w.cfg.ExecutionService = fakeExecService{build: func(ctx context.Context, st *session.State, _ string) (*v1.DecideRequest, error) {
				var err error
				if scope == "session" {
					_, err = d.Mark(ctx, &lifecycle.Tombstone{SessionID: st.SessionID, BusinessLine: "bl", Reason: "end_user", RequestedAt: f.w.now()})
				} else {
					_, err = d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "erase", RequestedAt: f.w.now()})
				}
				if err != nil {
					return nil, err
				}
				return nil, policy.ErrDenied
			}}
			mustStep(t, f.w)
			if err := eventlog.CheckHead(t.Context(), f.store.Log, f.sid, h); err != nil || f.w.lease != nil || f.w.st != nil || f.decisions != 0 {
				t.Fatalf("failure after deletion: log=%v lease=%v decisions=%d", err, f.w.lease != nil, f.decisions)
			}
		})
	}
}
