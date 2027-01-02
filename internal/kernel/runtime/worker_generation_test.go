package runtime

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type streamingFakeLoop struct {
	fn func(context.Context, *v1.DecideRequest, func(decider.DraftDelta)) (*v1.Proposal, error)
}

func (l streamingFakeLoop) Decide(ctx context.Context, req *v1.DecideRequest) (*v1.Proposal, error) {
	return l.fn(ctx, req, func(decider.DraftDelta) {})
}
func (l streamingFakeLoop) DecideStream(ctx context.Context, req *v1.DecideRequest, onDelta func(decider.DraftDelta)) (*v1.Proposal, error) {
	return l.fn(ctx, req, onDelta)
}
func (streamingFakeLoop) Timeout() time.Duration  { return 0 }
func (streamingFakeLoop) MaxBarrierRetries() int  { return 0 }
func (streamingFakeLoop) Debounce() time.Duration { return 0 }

func TestWorkerGenerationMonotonicityAndNonEmptyEnd(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(100, 0))
	cores := memstore.New(memstore.Options{Now: clk.Now}).CoreStores()
	q := cores.Queue
	store := &session.Store{Log: cores.Log, SessionTx: cores.SessionTx, IDs: ids.Sequential("id"), Clock: clk}
	st := &session.State{SessionID: "ses_v1_000_000_s1"}
	if err := store.Commit(ctx, st, sessionCreated(), &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec1"}}}); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, st.SessionID, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	var calls int
	transient := errors.New("temporary failure")
	loop := streamingFakeLoop{fn: func(_ context.Context, req *v1.DecideRequest, onDelta func(decider.DraftDelta)) (*v1.Proposal, error) {
		calls++
		switch calls {
		case 1:
			onDelta(decider.DraftDelta{Text: "partial"})
			return nil, transient
		case 2:
			// 空流不应发出 End 帧。
			return nil, nil
		default:
			onDelta(decider.DraftDelta{Text: "hello "})
			onDelta(decider.DraftDelta{Text: "world"})
			return &v1.Proposal{
				ProposalId: "p1", ExecId: req.GetExecId(), ExecEpoch: req.GetExecEpoch(),
				ConsumedSeq: req.GetFactsThrough(),
				Control:     &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
			}, nil
		}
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
		ExecutionLoops: fakeLoops{loop: loop}, ExecutionService: execSvc, Live: bus,
	})
	var seenGens []uint64
	var ends []uint64
	drainDeltas := func() {
		for len(deltas) > 0 {
			d := <-deltas
			if d.StreamID != "exec1" || d.ExecEpoch != 1 || d.Generation>>32 != 1 {
				t.Fatalf("unexpected delta header: %+v", d)
			}
			if d.End {
				ends = append(ends, d.Generation)
				continue
			}
			if d.ChunkSeq == 1 {
				seenGens = append(seenGens, d.Generation)
			}
		}
	}
	for range 4 {
		if _, err := w.Step(ctx); err != nil && !errors.Is(err, ErrExternalExecutionFailed) {
			t.Fatal(err)
		}
		drainDeltas()
	}
	wantGens := []uint64{1<<32 | 1, 1<<32 | 3}
	if !slices.Equal(seenGens, wantGens) {
		t.Fatalf("generations = %v, want %v", seenGens, wantGens)
	}
	if !slices.Equal(ends, wantGens) {
		t.Fatalf("end frames = %v, want %v (empty stream must not publish End)", ends, wantGens)
	}
}
