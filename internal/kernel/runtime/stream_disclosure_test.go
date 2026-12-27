package runtime

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

type countingRevocations struct {
	checks  atomic.Int32
	revoked atomic.Bool
}

func (r *countingRevocations) CheckAuthoritative(context.Context, string, string, []summary.SourceVersion) (bool, string, error) {
	r.checks.Add(1)
	if r.revoked.Load() {
		return true, "revoked", nil
	}
	return false, "", nil
}

func TestStreamDisclosureWatchCachesWithinLeaseAndAbortsOnPush(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	q := memqueue.New(clk)
	store := &session.Store{Log: memlog.New(), IDs: ids.Sequential("id"), Clock: clk}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	// 使用可边流式输出但仍属受限（Restricted=true）的来源标签，触发非缓冲权威检查路径。
	taint := policy.TaintContext{
		Provenance: v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED,
		Labels:     []string{policy.UntrustedExternal},
		Sources:    []policy.SourceRef{{Kind: "doc", ID: "d1", BusinessLine: "bl", Epoch: 1}},
	}
	if err := store.Commit(ctx, st, sessionCreated(), &v2.Event{
		Envelope: session.TaintEnvelope(st, taint),
		Payload:  &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec1", InputId: "in1"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}

	revs := &countingRevocations{}
	changed := make(chan struct{}, 1)
	eval := &policy.Evaluator{
		Revocations: revs,
		Clock:       clk,
		WatchAuthority: func(_ context.Context, _, _ string) policy.AuthorityWatch {
			return policy.AuthorityWatch{
				Poll: func() bool {
					select {
					case <-changed:
						return true
					default:
						return false
					}
				},
				Stop:    func() {},
				Trusted: true,
			}
		},
	}

	var sentChunks int
	loop := streamingFakeLoop{fn: func(callCtx context.Context, req *v2.DecideRequest, onDelta func(decider.DraftDelta)) (*v2.Proposal, error) {
		for i := range 200 {
			if callCtx.Err() != nil {
				return nil, callCtx.Err()
			}
			onDelta(decider.DraftDelta{Text: "x"})
			sentChunks = i + 1
		}
		return &v2.Proposal{
			ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ConsumedSeq: req.GetFactsThrough(),
			Control:     &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	}}
	execSvc := fakeExecService{
		submit: func(ctx context.Context, sid string, p *v2.Proposal) (*v2.SubmitProposalResponse, error) {
			cur, err := store.Load(ctx, sid)
			if err != nil {
				return nil, err
			}
			exec := cur.Executions.Get(p.GetExecId())
			err = store.Commit(ctx, cur, &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
				ExecId: p.GetExecId(), ExecEpoch: p.GetExecEpoch(), ProposalId: p.GetProposalId(),
				StateRev: exec.StateRev + 1, ConsumedSeq: cur.Seq,
				ControlKind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}}})
			return &v2.SubmitProposalResponse{Status: v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, err
		},
	}
	bus := live.NewMemBus()
	deltas, stop := bus.Subscribe(st.SessionID)
	defer stop()
	w := New(Config{
		ID: "worker", Store: store, Queue: q, Targets: testTargetRegistry(t),
		ExecutionLoops: fakeLoops{loop: loop}, ExecutionService: execSvc, Live: bus, Policy: eval,
		AcceptRelay: func(string, string) bool { return true },
	})
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if got := revs.checks.Load(); got != 2 {
		t.Fatalf("authority revocation checks during 200-chunk stream = %d, want 2", got)
	}
	if sentChunks != 200 {
		t.Fatalf("sentChunks = %d, want 200", sentChunks)
	}

	// 验证推送失效能在流中途立即熔断，且不发出第 6 块内容。
	st, err := store.Load(ctx, st.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(ctx, st, &v2.Event{
		Envelope: session.TaintEnvelope(st, taint),
		Payload:  &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "exec2", InputId: "in2"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	for len(deltas) > 0 {
		<-deltas
	}
	var publishedAfterRevoke atomic.Bool
	var dataChunks int
	abortLoop := streamingFakeLoop{fn: func(callCtx context.Context, _ *v2.DecideRequest, onDelta func(decider.DraftDelta)) (*v2.Proposal, error) {
		for i := range 20 {
			if callCtx.Err() != nil {
				return nil, callCtx.Err()
			}
			if i == 5 {
				for len(deltas) > 0 {
					if d := <-deltas; d.CancelID == "" && !d.End {
						dataChunks++
					}
				}
				revs.revoked.Store(true)
				changed <- struct{}{}
			}
			onDelta(decider.DraftDelta{Text: "ok"})
			if i >= 5 && callCtx.Err() == nil {
				publishedAfterRevoke.Store(true)
			}
		}
		return nil, errors.New("stream should have aborted")
	}}
	w.cfg.ExecutionLoops = fakeLoops{loop: abortLoop}
	// 新执行必须重新排队，再取得自己的代次。下面仍验证第六块之前收到撤回。
	mustStep(t, w)
	if w.lease != nil {
		t.Fatal("expected previous lease to be released")
	}
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if publishedAfterRevoke.Load() {
		t.Fatal("stream continued past revocation signal")
	}
	var sawCancel bool
	var trailingData int
	for len(deltas) > 0 {
		d := <-deltas
		if d.CancelID != "" && d.CancelReason == "disclosure" {
			sawCancel = true
			continue
		}
		if !d.End {
			trailingData++
		}
	}
	if !sawCancel {
		t.Fatal("expected disclosure cancel frame")
	}
	if dataChunks != 5 || trailingData != 0 {
		t.Fatalf("published dataChunks = %d (trailing = %d), want 5 (trailing = 0)", dataChunks, trailingData)
	}
	st, err = store.Load(ctx, st.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if st.Executions.Get("exec2").FailureCode != "disclosure_denied" {
		t.Fatalf("failure code = %q, want disclosure_denied", st.Executions.Get("exec2").FailureCode)
	}
}
