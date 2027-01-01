package runtime

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func mustStep(t *testing.T, w *Worker) {
	t.Helper()
	if did, err := w.Step(t.Context()); !did || err != nil {
		t.Fatalf("Step = %v, %v", did, err)
	}
}

func TestStalledTakeoversAcrossWorkersAndSnapshots(t *testing.T) {
	ctx := t.Context()
	d := newDrainSetup(t, 0)
	d.store.Snapshots, d.store.SnapshotEvery = memstore.New(memstore.Options{}).CoreStores().Snapshots, 1
	clk := d.store.Clock.(*clock.Fake)
	cfg := d.w.cfg
	cfg.MaxTakeovers = 2
	for i := 0; i <= cfg.MaxTakeovers; i++ {
		cfg.ID = fmt.Sprintf("worker-%d", i)
		w := New(cfg)
		mustStep(t, w)
		if exec := w.st.Active(); exec == nil || exec.ExecEpoch != uint64(i+1) || exec.StateRev != 0 {
			t.Fatalf("attempt %d: %+v", i, exec)
		}
		if i == 1 {
			// 跨过一页的无关事件不代表执行进展。
			var filler []*v1.Event
			for j := range 40 {
				filler = append(filler, &v1.Event{Payload: &v1.Event_ArtifactCopied{ArtifactCopied: &v1.ArtifactCopied{
					EffectId: "other", SourceSessionId: "ses_v1_src", SourceArtifactId: fmt.Sprintf("art_v1_s%d", j), ArtifactId: fmt.Sprintf("art_v1_d%d", j),
				}}})
			}
			if err := d.store.Commit(ctx, w.st, filler...); err != nil {
				t.Fatal(err)
			}
		}
		// 进程丢失，既不 Stop 也不归还租约。
		clk.Advance(cfg.LeaseTTL)
	}
	w := New(cfg)
	mustStep(t, w)
	st, err := d.store.Load(ctx, d.sid)
	if err != nil {
		t.Fatal(err)
	}
	if exec := st.Executions.Get("r1"); exec.Status != session.ExecutionFailed || exec.FailureCode != "max_takeovers_exceeded" || exec.StateRev != 1 {
		t.Fatalf("poison execution = %+v", exec)
	}
	mustStep(t, w)
	if d.q.Has(d.sid) {
		t.Fatal("failed execution left in queue")
	}
}

func TestTakeoverFailureCannotOverwriteConcurrentProgress(t *testing.T) {
	ctx := t.Context()
	d := newDrainSetup(t, 0)
	cfg := d.w.cfg
	cfg.MaxTakeovers = 1
	clk := d.store.Clock.(*clock.Fake)
	for range 2 {
		mustStep(t, New(cfg))
		clk.Advance(cfg.LeaseTTL)
	}
	w := New(cfg)
	var err error
	w.lease, err = d.q.Claim(ctx, w.ID(), cfg.LeaseTTL, workqueue.Pool{})
	if err != nil {
		t.Fatal(err)
	}
	w.st, err = d.store.Load(ctx, d.sid)
	if err != nil {
		t.Fatal(err)
	}
	// 读取时预算已耗尽，提交前另一个写入者追加了新输入。
	if err := d.store.Commit(ctx, w.st.Clone(), &v1.Event{Payload: &v1.Event_InputAccepted{
		InputAccepted: &v1.InputAccepted{ExecId: "r1", Steered: true},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := w.startExecutionEpoch(ctx, w.st.Active()); err != nil {
		t.Fatal(err)
	}
	mustStep(t, w)
	if exec := w.st.Active(); exec == nil || exec.ExecEpoch != 3 || !w.owns(exec) {
		t.Fatalf("lost concurrent progress: %+v", exec)
	}
}

func TestWaitingExecutionTakeovers(t *testing.T) {
	for _, phase := range []string{"timer", "receipt", "dispatch", "approval timeout"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			d := newDrainSetup(t, 0)
			clk := d.store.Clock.(*clock.Fake)
			w := d.w
			w.cfg.MaxTakeovers = 1
			mustStep(t, w)
			st := w.st
			deadline := clk.Now().Add(time.Minute)
			p := &v1.ProposalAccepted{
				ExecId: "r1", ExecEpoch: 1, ProposalId: "wait", StateRev: 1, ConsumedSeq: st.Seq,
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS,
				EffectIds:   []string{"e1"}, WaitEffectIds: []string{"e1"},
			}
			events := []*v1.Event{{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: p}}}
			switch phase {
			case "timer":
				p.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER
				p.EffectIds, p.WaitEffectIds = nil, nil
				p.ResumeAt = timestamppb.New(deadline)
			case "receipt":
				events = append(events, &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
					EffectId: "e1", AdapterId: "node", CapabilityVersion: "1",
				}}})
			case "approval timeout":
				events = append(events, &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
					ExecId: "r1", ExecEpoch: 1, EffectId: "e1", Deadline: timestamppb.New(deadline),
				}}})
			}
			if err := d.store.Commit(ctx, st, events...); err != nil {
				t.Fatal(err)
			}
			if err := w.release(ctx, false); err != nil {
				t.Fatal(err)
			}
			if phase != "dispatch" {
				for i := range 8 {
					if err := d.q.Enqueue(ctx, d.sid, session.WorkClass(st)); err != nil {
						t.Fatal(err)
					}
					mustStep(t, w)
					if w.lease != nil {
						t.Fatalf("spurious wake %d held lease", i)
					}
				}
				if got, err := d.store.Load(ctx, d.sid); err != nil || got.Seq != st.Seq {
					t.Fatalf("spurious wakes changed log: state=%+v err=%v", got, err)
				}
				if phase == "receipt" {
					if err := d.store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
						EffectId: "e1", FactId: "f1", OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
					}}}); err != nil {
						t.Fatal(err)
					}
					if err := d.q.Enqueue(ctx, d.sid, session.WorkClass(st)); err != nil {
						t.Fatal(err)
					}
				} else {
					clk.Advance(time.Minute)
				}
			}

			// 恢复后主动移交仍不消耗预算。
			for range 3 {
				mustStep(t, w)
				if exec := w.st.Active(); exec == nil || !w.owns(exec) || exec.Status != session.ExecutionWaiting {
					t.Fatalf("planned recovery: %+v", exec)
				}
				if err := w.Stop(ctx); err != nil {
					t.Fatal(err)
				}
			}
			decisions, dispatches := 0, 0
			w.cfg.ExecutionLoops = fakeLoops{loop: fakeLoop{decide: func(context.Context, *v1.DecideRequest) (*v1.Proposal, error) {
				decisions++
				return nil, nil
			}}}
			w.cfg.ExecutionService = fakeExecService{dispatch: func(context.Context, *session.State, string) (bool, error) {
				dispatches++
				return true, nil
			}}
			for range 2 {
				mustStep(t, w)
				if exec := w.st.Active(); exec == nil || exec.StateRev != 1 {
					t.Fatalf("failed too early: %+v", exec)
				}
				mustStep(t, w)
				// 模拟进程崩溃：直接丢弃租约而不移交。
				w.drop()
				clk.Advance(w.cfg.LeaseTTL)
			}
			mustStep(t, w)
			if got := w.st.Executions.Get("r1"); got.Status != session.ExecutionFailed || got.FailureCode != "max_takeovers_exceeded" {
				t.Fatalf("unbounded recovery: %+v", got)
			}
			wantDispatch := phase == "dispatch" || phase == "approval timeout"
			if decisions+dispatches != 2 || (dispatches == 2) != wantDispatch {
				t.Fatalf("decisions=%d dispatches=%d", decisions, dispatches)
			}
		})
	}
}

func TestTakeoverBudgetResets(t *testing.T) {
	for _, kind := range []string{"proposal", "suspend", "handoff", "steer"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			d := newDrainSetup(t, 0)
			clk := d.store.Clock.(*clock.Fake)
			w := d.w
			w.cfg.MaxTakeovers = 1
			mustStep(t, w)
			for i := range 24 {
				exec := w.st.Active()
				var ev *v1.Event
				switch kind {
				case "proposal":
					ev = &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
						ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, StateRev: exec.StateRev + 1, ConsumedSeq: w.st.Seq,
						ProposalId: fmt.Sprintf("p-%d", i), ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE,
					}}}
				case "suspend":
					ev = &v1.Event{Payload: &v1.Event_ExecutionSuspended{ExecutionSuspended: &v1.ExecutionSuspended{
						ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, Reason: "backoff",
					}}}
				case "steer":
					ev = &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: exec.ExecID, Steered: true}}}
				case "handoff":
					if err := w.Stop(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if ev != nil {
					if err := d.store.Commit(ctx, w.st, ev); err != nil {
						t.Fatal(err)
					}
					clk.Advance(w.cfg.LeaseTTL)
				}
				w = New(w.cfg)
				mustStep(t, w)
				if got := w.st.Active(); got == nil || got.ExecEpoch != exec.ExecEpoch+1 || got.Status != session.ExecutionRunning {
					t.Fatalf("round %d: %+v", i, got)
				}
			}
			if kind == "proposal" && w.st.Active().StateRev != 24 {
				t.Fatalf("state rev = %d", w.st.Active().StateRev)
			}
		})
	}
}

type failingReadLog struct {
	eventlog.Log
	sid string
	err error
}

func (l *failingReadLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	if sid == l.sid {
		return nil, l.err
	}
	return l.Log.Read(ctx, sid, after, limit)
}

func TestSessionReadFailureIsolation(t *testing.T) {
	for _, phase := range []string{"load", "sync"} {
		for _, gone := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/gone=%t", phase, gone), func(t *testing.T) {
				ctx := t.Context()
				d := newDrainSetup(t, 0)
				w := d.w
				clk := d.store.Clock.(*clock.Fake)
				w.cfg.StepErrorBudget = 12 * time.Second
				if phase == "sync" {
					mustStep(t, w)
				}
				bad := errors.New("invalid log")
				if gone {
					bad = fmt.Errorf("read: %w", session.ErrGone)
				}
				d.store.Log = &failingReadLog{Log: d.store.Log, sid: d.sid, err: bad}
				good := &session.State{SessionID: "ses_v1_000_000_s2"}
				if err := d.store.Commit(ctx, good, sessionCreated(), &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r2"}}}); err != nil {
					t.Fatal(err)
				}
				if err := d.q.Enqueue(ctx, good.SessionID, session.WorkClass(good)); err != nil {
					t.Fatal(err)
				}
				if !gone {
					for _, delta := range []time.Duration{0, w.cfg.StepErrorBudget - time.Nanosecond} {
						clk.Advance(delta)
						if _, err := w.Step(ctx); !errors.Is(err, bad) || w.lease == nil {
							t.Fatalf("before budget: lease=%v err=%v", w.lease, err)
						}
					}
					clk.Advance(time.Nanosecond)
				}
				_, err := w.Step(ctx)
				wantErr := bad
				if gone {
					wantErr = nil
				}
				if !errors.Is(err, wantErr) || w.lease != nil || w.st != nil {
					t.Fatalf("isolation: lease=%v err=%v", w.lease, err)
				}
				if d.q.Has(d.sid) == gone {
					t.Fatalf("unexpected queue membership for gone=%t", gone)
				}
				mustStep(t, w)
				if w.execID != "r2" {
					t.Fatalf("next execution = %q", w.execID)
				}
				if _, err := d.q.Claim(ctx, "other", time.Minute, workqueue.Pool{}); !errors.Is(err, workqueue.ErrEmpty) {
					t.Fatalf("bad session immediately reclaimable: %v", err)
				}
				if !gone {
					clk.Advance(w.cfg.StepErrorBudget)
					if l, err := d.q.Claim(ctx, "retry", time.Minute, workqueue.Pool{SessionID: d.sid}); err != nil || l.SessionID != d.sid {
						t.Fatalf("not reclaimable after backoff: lease=%v err=%v", l, err)
					}
				}
			})
		}
	}
}

func TestDuringHeartbeat(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost=%t", lost), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newDrainSetup(t, 0)
				w := d.w
				mustStep(t, w)
				clk := d.store.Clock.(*clock.Fake)
				ticks := make(chan time.Time)
				stopped := false
				w.cfg.Heartbeat = time.Second
				w.cfg.HeartbeatTicker = func(interval time.Duration) (<-chan time.Time, func()) {
					if interval != time.Second {
						t.Errorf("unexpected heartbeat interval %v", interval)
					}
					return ticks, func() { stopped = true }
				}
				want := w.lease.Expires
				var wantErr error
				if lost {
					clk.Advance(w.cfg.LeaseTTL)
					wantErr = errSuperseded
				} else {
					clk.Advance(w.cfg.Heartbeat)
					want = clk.Now().Add(w.cfg.LeaseTTL)
				}
				err := w.during(t.Context(), w.st.Active(), func(ctx context.Context) error {
					ticks <- clk.Now()
					synctest.Wait()
					if !errors.Is(context.Cause(ctx), wantErr) {
						t.Errorf("operation cancellation cause = %v", context.Cause(ctx))
					}
					return ctx.Err()
				})
				if !stopped || !w.lease.Expires.Equal(want) || !errors.Is(err, wantErr) {
					t.Fatalf("stopped=%v expires=%v want=%v err=%v", stopped, w.lease.Expires, want, err)
				}
			})
		})
	}
}

// 终态一可见，客户端可能立即发下一条输入。不能用同一份租约插队，跳过已经排队的其他会话。
func TestWorkerYieldsBetweenExecutions(t *testing.T) {
	ctx := t.Context()
	d := newDrainSetup(t, 0)
	mustStep(t, d.w)
	st := d.w.st.Clone()
	const other = "ses_v1_000_000_s2"
	if err := d.q.Enqueue(ctx, other, session.WorkClass(st)); err != nil {
		t.Fatal(err)
	}
	done := &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
		ExecId: "r1", ExecEpoch: 1, ProposalId: "finished", StateRev: 1, ConsumedSeq: st.Seq, ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
	}}}
	next := &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r2"}}}
	if err := d.store.Commit(ctx, st, done, next); err != nil {
		t.Fatal(err)
	}
	if err := d.q.Enqueue(ctx, d.sid, session.WorkClass(st)); err != nil {
		t.Fatal(err)
	}
	mustStep(t, d.w)
	if d.w.lease != nil {
		t.Fatal("worker reused previous execution lease")
	}
	for _, want := range []string{other, d.sid} {
		lease, err := d.q.Claim(ctx, "next", time.Minute, workqueue.Pool{})
		if err != nil || lease.SessionID != want {
			t.Fatalf("queue order: got %+v %v, want %s", lease, err, want)
		}
	}
}

func TestWorkerFinishesReadyOutputBeforeYield(t *testing.T) {
	ctx := t.Context()
	d := newDrainSetup(t, 0)
	mustStep(t, d.w)
	st := d.w.st.Clone()
	done := &v1.Event{Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
		ExecId: "r1", ExecEpoch: 1, ProposalId: "done", StateRev: 1, ConsumedSeq: st.Seq, EffectIds: []string{"answer"},
		ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE,
	}}}
	next := &v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "r2"}}}
	if err := d.store.Commit(ctx, st, done, next); err != nil {
		t.Fatal(err)
	}
	dispatched := 0
	d.w.cfg.ExecutionService = fakeExecService{dispatch: func(ctx context.Context, st *session.State, id string) (bool, error) {
		if id != "r1" {
			t.Fatalf("unexpected execution %s", id)
		}
		dispatched++
		return true, d.store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
			EffectId: "answer", AdapterId: "output", CapabilityVersion: "1",
		}}})
	}}
	mustStep(t, d.w)
	if dispatched != 1 || d.w.lease == nil {
		t.Fatalf("dispatch count %d", dispatched)
	}
	mustStep(t, d.w)
	if dispatched != 1 || d.w.lease != nil || !d.q.Has(d.sid) {
		t.Fatal("expected next execution to be queued once")
	}
}
