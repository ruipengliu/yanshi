package runtime

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type countingQueue struct {
	workqueue.Queue
	claims atomic.Int64
}

func (q *countingQueue) Claim(ctx context.Context, holder string, ttl time.Duration, pool workqueue.Pool) (*workqueue.Lease, error) {
	q.claims.Add(1)
	return q.Queue.Claim(ctx, holder, ttl, pool)
}

type fakeLoop struct {
	decide       func(context.Context, *v1.DecideRequest) (*v1.Proposal, error)
	decideStream func(context.Context, *v1.DecideRequest, func(text, reasoning string)) (*v1.Proposal, error)
	timeout      time.Duration
	debounce     time.Duration
	maxRetries   int
}

func (f fakeLoop) Decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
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
	build    func(context.Context, *session.State, string) (*v1.DecideRequest, error)
	submit   func(context.Context, string, *v1.Proposal) (*v1.SubmitProposalResponse, error)
	dispatch func(context.Context, *session.State, string) (bool, error)
}

func (s fakeExecService) ExecutionRoot(_ context.Context, _ *session.State, execID string) (string, *v1.ExecutionCallBudget, error) {
	return execID, nil, nil
}

func (s fakeExecService) BuildDecideRequest(ctx context.Context, st *session.State, execID string, check func(*v1.DecideRequest) error) (*v1.DecideRequest, error) {
	if s.build != nil {
		req, err := s.build(ctx, st, execID)
		if err != nil {
			return nil, err
		}
		return req, check(req)
	}
	exec := st.Executions.Get(execID)
	req := &v1.DecideRequest{
		SessionId: st.SessionID, ExecId: execID, ExecEpoch: exec.ExecEpoch,
		StateRev: exec.StateRev, FactsThrough: st.Seq,
	}
	return req, check(req)
}

func (s fakeExecService) SubmitProposalWithState(ctx context.Context, st *session.State, p *v1.Proposal) (*session.State, *v1.SubmitProposalResponse, *service.CommittedProposal, error) {
	if s.submit != nil {
		res, err := s.submit(ctx, st.SessionID, p)
		return st, res, nil, err
	}
	return st, &v1.SubmitProposalResponse{Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, nil, nil
}

func (s fakeExecService) DispatchPendingEffectWithEvents(ctx context.Context, st *session.State, execID string, fresh *service.CommittedProposal) (*session.State, bool, []*v1.Event, error) {
	if s.dispatch != nil {
		ok, err := s.dispatch(ctx, st, execID)
		return st, ok, nil, err
	}
	return st, false, nil, nil
}

func sessionCreated() *v1.Event {
	return &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "t", Version: "1"},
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
	q := &countingQueue{Queue: memstore.New(memstore.Options{Now: (clk).Now}).CoreStores().Queue}
	store := &session.Store{Log: memstore.New(memstore.Options{}).CoreStores().Log, IDs: ids.Random(), Clock: clk}
	gate := &workqueue.IdleGate{Ready: q.Queue.(interface{ Ready() <-chan struct{} }).Ready(), Min: 20 * time.Millisecond, Max: 300 * time.Millisecond}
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
	store := &session.Store{Log: memstore.New(memstore.Options{}).CoreStores().Log, IDs: ids.Sequential("e"), Clock: clk}
	q := memstore.New(memstore.Options{Now: (clk).Now}).CoreStores().Queue
	boom := errors.New("decider unavailable")
	w := New(Config{
		ID: "w", Store: store, Queue: q, Targets: testTargetRegistry(t),
		ExecutionLoops:   fakeLoops{loop: fakeLoop{decide: func(context.Context, *v1.DecideRequest) (*v1.Proposal, error) { return nil, boom }}},
		ExecutionService: fakeExecService{},
		MaxModelErrors:   2,
	})
	st := &session.State{SessionID: "ses_v1_000_000_s"}
	if err := store.Commit(ctx, st, sessionCreated(), &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec1"}}}); err != nil {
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
	exec := loaded.Executions.Get("exec1")
	if exec == nil || exec.Status != session.ExecutionFailed || exec.FailureCode != "decider_failed" {
		t.Fatalf("exec = %+v, want ExecutionFailed(decider_failed)", exec)
	}
}

func gatherRunTerminalMetrics(t *testing.T, status, agent string) (float64, uint64) {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var finished float64
	var durationCount uint64
	for _, fam := range families {
		for _, m := range fam.GetMetric() {
			var gotStatus, gotAgent string
			for _, lp := range m.GetLabel() {
				switch lp.GetName() {
				case "status":
					gotStatus = lp.GetValue()
				case "target":
					gotAgent = lp.GetValue()
				}
			}
			if gotStatus != status || gotAgent != agent {
				continue
			}
			switch fam.GetName() {
			case "yanshi_executions_finished_total":
				finished = m.GetCounter().GetValue()
			case "yanshi_execution_duration_seconds":
				durationCount = m.GetHistogram().GetSampleCount()
			}
		}
	}
	return finished, durationCount
}

func TestTerminalMetricsRecordedWithoutTracing(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	store := &session.Store{Log: memstore.New(memstore.Options{}).CoreStores().Log, IDs: ids.Sequential("m"), Clock: clk}
	q := memstore.New(memstore.Options{Now: (clk).Now}).CoreStores().Queue
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "metrics-target", Version: "v1", Default: true,
		Decider: target.DeciderEndpoint{URL: "http://127.0.0.1:1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	agent := "metrics-target@v1"
	beforeDone, beforeDoneDur := gatherRunTerminalMetrics(t, "done", agent)
	beforeFail, beforeFailDur := gatherRunTerminalMetrics(t, "failed", agent)

	created := &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: "bl", EndUser: "u", Target: &v1.TargetRef{TargetId: "metrics-target", Version: "v1"},
	}}}

	// 1. 验证 ExecutionDone 在 Tracer == nil 时记录且不重复计数。
	doneSID := "ses_v1_000_000_done"
	stDone := &session.State{SessionID: doneSID}
	if err := store.Commit(ctx, stDone, created, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec_done"}}}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, doneSID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	wDone := New(Config{
		ID: "w-done", Store: store, Queue: q, Targets: reg,
		ExecutionLoops: fakeLoops{loop: fakeLoop{decide: func(_ context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
			clk.Advance(2 * time.Second)
			return &v1.Proposal{
				ProposalId: "p-done", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(), ExpectedStateRev: req.GetStateRev(),
				ConsumedSeq: req.GetFactsThrough(), Barrier: v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
				Control: &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}, nil
		}}},
		ExecutionService: fakeExecService{
			submit: func(ctx context.Context, sid string, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
				st, err := store.Load(ctx, sid)
				if err != nil {
					return nil, err
				}
				ev := &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
					ExecId: p.GetExecId(), ExecEpoch: p.GetExecEpoch(), ProposalId: p.GetProposalId(),
					StateRev: p.GetExpectedStateRev() + 1, ConsumedSeq: p.GetConsumedSeq(),
					ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
				}}}
				if err := store.Commit(ctx, st, ev); err != nil {
					return nil, err
				}
				return &v1.SubmitProposalResponse{Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, nil
			},
		},
	})
	for range 3 {
		if _, err := wDone.Step(ctx); err != nil {
			t.Fatal(err)
		}
	}
	wDone.observeAttempt()
	afterDone, afterDoneDur := gatherRunTerminalMetrics(t, "done", agent)
	if afterDone-beforeDone != 1 || afterDoneDur-beforeDoneDur != 1 {
		t.Fatalf("done metrics delta = (%v, %d), want (1, 1)", afterDone-beforeDone, afterDoneDur-beforeDoneDur)
	}

	// 2. 验证 ExecutionFailed 在 Tracer == nil 时记录且不重复计数。
	failSID := "ses_v1_000_000_fail"
	stFail := &session.State{SessionID: failSID}
	if err := store.Commit(ctx, stFail, created, &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec_fail"}}}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, failSID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	wFail := New(Config{
		ID: "w-fail", Store: store, Queue: q, Targets: reg,
		ExecutionLoops: fakeLoops{loop: fakeLoop{decide: func(context.Context, *v1.DecideRequest) (*v1.Proposal, error) {
			clk.Advance(time.Second)
			return nil, errors.New("boom")
		}}},
		ExecutionService: fakeExecService{},
		MaxModelErrors:   1,
	})
	for range 3 {
		_, _ = wFail.Step(ctx)
	}
	wFail.observeAttempt()
	afterFail, afterFailDur := gatherRunTerminalMetrics(t, "failed", agent)
	if afterFail-beforeFail != 1 || afterFailDur-beforeFailDur != 1 {
		t.Fatalf("failed metrics delta = (%v, %d), want (1, 1)", afterFail-beforeFail, afterFailDur-beforeFailDur)
	}
}
