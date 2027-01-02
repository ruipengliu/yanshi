package runtime

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

func restrictedStream(t *testing.T) (*clock.Fake, workqueue.Queue, *session.Store, *session.State) {
	t.Helper()
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	q := memstore.New(memstore.Options{Now: (clk).Now}).CoreStores().Queue
	store := &session.Store{Log: memstore.New(memstore.Options{}).CoreStores().Log, IDs: ids.Sequential("id"), Clock: clk}
	st := &session.State{SessionID: "ses_v1_s1"}
	if err := store.Commit(ctx, st, sessionCreated(), &v1.Event{
		Envelope: &v1.EventEnvelope{ArtifactRefs: []string{"artifact://art_v1_1"}},
		Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: "exec1", InputId: "in1",
			Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Media{Media: &v1.Media{Uri: "artifact://art_v1_1", MimeType: "text/plain"}}}},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	return clk, q, store, st
}

func TestStreamDisclosureWatchCachesWithinLeaseAndAbortsOnPush(t *testing.T) {
	ctx := t.Context()
	clk, q, store, st := restrictedStream(t)
	var checks atomic.Int32
	var blocked atomic.Bool
	changed := make(chan struct{}, 1)
	eval := &policy.Evaluator{
		Clock: clk,
		ArtifactBlocked: func(_ context.Context, sid, id string) (*artifact.Meta, error) {
			checks.Add(1)
			m := &artifact.Meta{SessionID: sid, ID: id}
			if blocked.Load() {
				m.PurgeState = artifact.PurgeBlocked
			}
			return m, nil
		},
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
	loop := streamingFakeLoop{fn: func(callCtx context.Context, req *v1.DecideRequest, onDelta func(decider.DraftDelta)) (*v1.Proposal, error) {
		for i := range 200 {
			if callCtx.Err() != nil {
				return nil, callCtx.Err()
			}
			onDelta(decider.DraftDelta{Text: "x"})
			sentChunks = i + 1
		}
		return &v1.Proposal{
			ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
			ConsumedSeq: req.GetFactsThrough(),
			Control:     &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}, nil
	}}
	execSvc := fakeExecService{
		submit: func(ctx context.Context, sid string, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
			cur, err := store.Load(ctx, sid)
			if err != nil {
				return nil, err
			}
			exec := cur.Executions.Get(p.GetExecId())
			err = store.Commit(ctx, cur, &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId: p.GetExecId(), ExecEpoch: p.GetExecEpoch(), ProposalId: p.GetProposalId(),
				StateRev: exec.StateRev + 1, ConsumedSeq: cur.Seq,
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
			}}})
			return &v1.SubmitProposalResponse{Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED}, err
		},
	}
	bus := live.NewMemBus()
	deltas, stop := bus.Subscribe(st.SessionID)
	defer stop()
	w := New(Config{
		ID: "worker", Store: store, Queue: q, Targets: testTargetRegistry(t),
		ExecutionLoops: fakeLoops{loop: loop}, ExecutionService: execSvc, Live: bus, Policy: eval,
	})
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if got := checks.Load(); got != 2 {
		t.Fatalf("authority artifact checks during 200-chunk stream = %d, want 2", got)
	}
	if sentChunks != 200 {
		t.Fatalf("sentChunks = %d, want 200", sentChunks)
	}

	// 验证推送失效能在流中途立即熔断，且不发出第 6 块内容。
	st, err := store.Load(ctx, st.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Commit(ctx, st, &v1.Event{
		Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec2", InputId: "in2"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	for len(deltas) > 0 {
		<-deltas
	}
	var publishedAfterBlock atomic.Bool
	var dataChunks int
	abortLoop := streamingFakeLoop{fn: func(callCtx context.Context, _ *v1.DecideRequest, onDelta func(decider.DraftDelta)) (*v1.Proposal, error) {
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
				blocked.Store(true)
				changed <- struct{}{}
			}
			onDelta(decider.DraftDelta{Text: "ok"})
			if i >= 5 && callCtx.Err() == nil {
				publishedAfterBlock.Store(true)
			}
		}
		return nil, errors.New("stream should have aborted")
	}}
	w.cfg.ExecutionLoops = fakeLoops{loop: abortLoop}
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
	if publishedAfterBlock.Load() {
		t.Fatal("stream continued past block signal")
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
	if !sawCancel || dataChunks != 5 || trailingData != 0 {
		t.Fatalf("sawCancel=%t dataChunks=%d trailing=%d", sawCancel, dataChunks, trailingData)
	}
	st, err = store.Load(ctx, st.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if st.Executions.Get("exec2").FailureCode != "disclosure_denied" {
		t.Fatalf("failure code = %q, want disclosure_denied", st.Executions.Get("exec2").FailureCode)
	}
}

type observedStream struct {
	live.Discard
	data, cancels atomic.Int32
}

func (b *observedStream) Publish(d live.Delta) {
	if d.Text != "" || d.Reasoning != "" {
		b.data.Add(1)
	}
	if d.CancelReason == "disclosure" {
		b.cancels.Add(1)
	}
}

type streamExtPolicy func(spipolicy.Request, spipolicy.Decision) (spipolicy.Decision, error)

func (f streamExtPolicy) Evaluate(_ context.Context, req spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	return f(req, base)
}

func TestStreamFirstFrameWithPlainInput(t *testing.T) {
	for _, mode := range []string{"deny", "erase", "unavailable"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(100, 0))
			q := memstore.New(memstore.Options{Now: (clk).Now}).CoreStores().Queue
			deletions := memstore.New(memstore.Options{}).CoreStores().Deletions
			store := &session.Store{Log: memstore.New(memstore.Options{}).CoreStores().Log, Deletions: deletions, Clock: clk, IDs: ids.Sequential("id")}
			st := &session.State{SessionID: "ses_v1_stream"}
			if err := store.Commit(ctx, st, sessionCreated(), &v1.Event{Payload: &v1.Event_InputAccepted{
				InputAccepted: &v1.InputAccepted{ExecId: "exec", Input: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "plain"}}}}},
			}}); err != nil {
				t.Fatal(err)
			}
			if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
				t.Fatal(err)
			}
			bus := &observedStream{}
			var checked int
			gate := streamExtPolicy(func(r spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
				if r.Stage == spipolicy.StageOutput {
					checked++
					switch mode {
					case "deny":
						return spipolicy.Decision{Allow: false, Reason: "blocked"}, nil
					case "erase":
						if _, err := deletions.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "erase", RequestedAt: clk.Now()}); err != nil {
							t.Fatal(err)
						}
					case "unavailable":
						return spipolicy.Decision{}, policy.ErrCheckUnavailable
					}
				}
				return base, nil
			})
			loop := streamingFakeLoop{fn: func(call context.Context, _ *v1.DecideRequest, emit func(decider.DraftDelta)) (*v1.Proposal, error) {
				emit(decider.DraftDelta{Text: "private"})
				return nil, call.Err()
			}}
			w := New(Config{ID: "w", Store: store, Queue: q, Targets: testTargetRegistry(t), Live: bus,
				Policy: &policy.Evaluator{Clock: clk, External: gate}, ExecutionLoops: fakeLoops{loop: loop}, ExecutionService: fakeExecService{}, MaxDeciderErrors: 1})
			mustStep(t, w)
			_, err := w.Step(ctx)
			if checked != 1 || bus.data.Load() != 0 || bus.cancels.Load() != 1 {
				t.Fatalf("checks=%d published=%d cancelled=%d err=%v", checked, bus.data.Load(), bus.cancels.Load(), err)
			}
			if mode == "unavailable" && !errors.Is(err, policy.ErrCheckUnavailable) || mode != "unavailable" && err != nil {
				t.Fatal(err)
			}
		})
	}
}
