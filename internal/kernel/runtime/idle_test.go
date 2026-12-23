package runtime

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

type countingQueue struct {
	*memqueue.Queue
	claims atomic.Int64
}

func (q *countingQueue) Claim(ctx context.Context, holder string, ttl time.Duration, pool workqueue.Pool) (*workqueue.Lease, error) {
	q.claims.Add(1)
	return q.Queue.Claim(ctx, holder, ttl, pool)
}

type fakeLoop struct {
	decide       func(context.Context, *v2.DecideRequest) (*v2.Proposal, error)
	decideStream func(context.Context, *v2.DecideRequest, func(text, reasoning string)) (*v2.Proposal, error)
	timeout      time.Duration
	debounce     time.Duration
	maxRetries   int
}

func (f fakeLoop) Decide(ctx context.Context, req *v2.DecideRequest) (*v2.Proposal, error) {
	return f.decide(ctx, req)
}
func (f fakeLoop) Timeout() time.Duration  { return f.timeout }
func (f fakeLoop) MaxBarrierRetries() int  { return f.maxRetries }
func (f fakeLoop) Debounce() time.Duration { return f.debounce }

type fakeLoops struct{ loop ExecutionLoop }

func (l fakeLoops) ExecutionLoop(string, string, string) (ExecutionLoop, bool, error) {
	return l.loop, l.loop != nil, nil
}

type fakeExecService struct {
	build    func(context.Context, *session.State, string) (*v2.DecideRequest, error)
	submit   func(context.Context, string, *v2.Proposal) (*v2.SubmitProposalResponse, error)
	dispatch func(context.Context, *session.State, string) (bool, error)
}

func (s fakeExecService) ExecutionRoot(_ context.Context, _ *session.State, execID string) (string, *v2.ExecutionCallBudget, error) {
	return execID, nil, nil
}

func (s fakeExecService) BuildDecideRequest(ctx context.Context, st *session.State, execID string) (*v2.DecideRequest, error) {
	if s.build != nil {
		return s.build(ctx, st, execID)
	}
	exec := st.Executions[execID]
	return &v2.DecideRequest{
		SessionId: st.SessionID, ExecId: execID, ExecEpoch: exec.ExecEpoch,
		StateRev: exec.StateRev, FactsThrough: st.Seq,
	}, nil
}

func (s fakeExecService) SubmitProposal(ctx context.Context, sid string, p *v2.Proposal) (*v2.SubmitProposalResponse, error) {
	if s.submit != nil {
		return s.submit(ctx, sid, p)
	}
	return &v2.SubmitProposalResponse{Status: v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, nil
}

func (s fakeExecService) DispatchPendingEffect(ctx context.Context, st *session.State, execID string) (bool, error) {
	if s.dispatch != nil {
		return s.dispatch(ctx, st, execID)
	}
	return false, nil
}

func sessionCreated() *v2.Event {
	return &v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
		BusinessLine: "bl", EndUser: "u", Target: &v2.TargetRef{TargetId: "t", Version: "1"},
	}}}
}

func testTargetRegistry(t *testing.T, caps ...string) target.Registry {
	t.Helper()
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "t", Version: "1", Default: true,
		Decider:      target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
		Capabilities: caps,
	})
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func TestIdleGateBoundsPollingAndWakesOnEnqueue(t *testing.T) {
	clk := clock.Real{}
	q := &countingQueue{Queue: memqueue.New(clk)}
	store := &session.Store{Log: memlog.New(), IDs: ids.Random(), Clock: clk}
	gate := &workqueue.IdleGate{Ready: q.Ready(), Min: 20 * time.Millisecond, Max: 300 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := range 20 {
		w := New(Config{ID: string(rune('a' + i)), Store: store, Queue: q, Idle: gate, IdleWait: 10 * time.Millisecond})
		go w.Run(ctx)
	}
	time.Sleep(500 * time.Millisecond)
	if n := q.claims.Load(); n > 15 {
		t.Fatalf("%d claims while idle; the gate should allow about one poller", n)
	}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	if err := store.Commit(ctx, st, sessionCreated()); err != nil {
		t.Fatal(err)
	}
	before := q.claims.Load()
	start := time.Now()
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	for q.claims.Load() == before {
		if time.Since(start) > 80*time.Millisecond {
			t.Fatal("enqueue did not wake the idle poller")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPoisonStepFailsExecutionAfterMaxModelErrors(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := &session.Store{Log: memlog.New(), IDs: ids.Sequential("e"), Clock: clk}
	q := memqueue.New(clk)
	boom := errors.New("decider unavailable")
	w := New(Config{
		ID: "w", Store: store, Queue: q, Targets: testTargetRegistry(t),
		ExecutionLoops:   fakeLoops{loop: fakeLoop{decide: func(context.Context, *v2.DecideRequest) (*v2.Proposal, error) { return nil, boom }}},
		ExecutionService: fakeExecService{},
		MaxModelErrors:   2,
	})
	st := &session.State{SessionID: "ses_v1_000_000_s"}
	if err := store.Commit(ctx, st, sessionCreated(), &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec1"}}}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		_, _ = w.Step(ctx)
	}
	loaded, err := store.Load(ctx, st.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	exec := loaded.Executions["exec1"]
	if exec == nil || exec.Status != session.ExecutionFailed || exec.FailureCode != "decider_failed" {
		t.Fatalf("exec = %+v, want ExecutionFailed(decider_failed)", exec)
	}
}
