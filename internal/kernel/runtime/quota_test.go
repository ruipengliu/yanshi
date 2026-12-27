package runtime

import (
	"context"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestQuotaSuspendsRechecksQuietlyAndResumes(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 3, 1, 2, 0, 0, 0, time.UTC))
	q := memqueue.New(clk)
	store := &session.Store{Log: memlog.New(), IDs: ids.Sequential("id"), Clock: clk}
	uses := usage.NewMem()
	limits := usage.Limits{EndUserDaily: 0.001}
	if err := limits.Prepare(); err != nil {
		t.Fatal(err)
	}
	quotas := &usage.Quotas{Store: uses, Limits: map[string]usage.Limits{"bl": limits}}
	execSvc := fakeExecService{
		submit: func(ctx context.Context, sid string, p *v2.Proposal) (*v2.SubmitProposalResponse, error) {
			st, err := store.Load(ctx, sid)
			if err != nil {
				return nil, err
			}
			exec := st.Executions.Get(p.GetExecId())
			err = store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: p.GetExecId(), ExecEpoch: p.GetExecEpoch(), ProposalId: p.GetProposalId(),
				StateRev: exec.StateRev + 1, ConsumedSeq: st.Seq,
				ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}}})
			return &v2.SubmitProposalResponse{Status: v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, err
		},
	}
	doneLoop := fakeLoop{decide: func(_ context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
		return &v2.Proposal{
			ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ConsumedSeq: req.GetFactsThrough(),
			Control:     &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	}}
	w := New(Config{
		ID: "w", Store: store, Queue: q, Targets: testTargetRegistry(t),
		ExecutionLoops: fakeLoops{loop: doneLoop}, ExecutionService: execSvc,
		Meter: &usage.Meter{Store: uses}, Quotas: quotas, QuotaRecheck: time.Minute, MaxTakeovers: 1,
	})

	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	if err := store.Commit(ctx, st, sessionCreated(), &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r1"}}}); err != nil {
		t.Fatal(err)
	}
	_ = q.Enqueue(ctx, st.SessionID, workqueue.Class{})
	_ = uses.Record(ctx, &usage.Entry{ID: "u1", BusinessLine: "bl", EndUser: "u", Kind: usage.Model, Cost: usage.Yuan(0.001), At: clk.Now()})

	step := func() bool {
		t.Helper()
		did, err := w.Step(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return did
	}
	load := func() *session.State {
		t.Helper()
		s, err := store.Load(ctx, st.SessionID)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	step() // start epoch
	step() // over quota -> park
	seq := load().Seq
	if step() {
		t.Fatal("claimed before quota recheck interval")
	}
	clk.Advance(time.Minute)
	if !step() {
		t.Fatal("not claimed for quota recheck")
	}
	if !step() {
		t.Fatal("did not recheck quota after epoch start")
	}
	if step() {
		t.Fatal("not parked again after over-quota recheck")
	}
	rechecked := load()
	if got := rechecked.Active(); rechecked.Seq != seq+2 || got == nil || got.ExecEpoch != 2 ||
		got.SuspendReason != "backoff" || !got.SuspendedUntil.Equal(clk.Now().Add(time.Minute)) {
		t.Fatalf("expected epoch start and planned backoff: seq=%d exec=%+v", rechecked.Seq, got)
	}

	quotas.Limits = nil
	clk.Advance(time.Minute)
	for range 4 {
		step()
	}
	if exec := load().Executions.Get("r1"); exec == nil || exec.Status != session.ExecutionDone {
		t.Fatalf("execution after quota lifted = %+v, want ExecutionDone", exec)
	}
}
