package feed

import (
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

type draftFrame struct {
	text, cancelID string
}

type draftFrames []draftFrame

func (r *draftFrames) record(d live.Delta) error {
	*r = append(*r, draftFrame{text: d.Text, cancelID: d.CancelID})
	return nil
}

type draftBoundarySink struct {
	traceSink
	ready func()
}

func (s draftBoundarySink) Flush() error {
	s.ready()
	return nil
}

func TestStreamKeepsDraftFencesAfterClearingProjection(t *testing.T) {
	const sid = "ses_v1_000_000_stream"
	st := &session.State{SessionID: sid, Seq: 18, Executions: session.NewExecutionIndex(
		session.Execution{ExecID: "running", ExecEpoch: 3, Active: true, Status: session.ExecutionRunning},
		session.Execution{ExecID: "waiting", ExecEpoch: 2, Status: session.ExecutionWaiting},
		session.Execution{ExecID: "done", ExecEpoch: 1, Status: session.ExecutionDone},
		session.Execution{ExecID: "failed", ExecEpoch: 1, Status: session.ExecutionFailed},
		session.Execution{ExecID: "interrupted", ExecEpoch: 1, Status: session.ExecutionInterrupted},
		session.Execution{ExecID: "closed", ExecEpoch: 1, Status: session.ExecutionClosed},
	)}
	bus := bufferedLive{deltas: make(chan live.Delta, 12)}
	for _, id := range []string{"waiting", "done", "failed", "interrupted", "closed", "running"} {
		bus.deltas <- live.Delta{SessionID: sid, ExecID: id, ExecEpoch: 2, Generation: 1, ChunkSeq: 1, Text: "stale"}
	}
	cancel := live.Delta{SessionID: sid, ExecID: "done", ExecEpoch: 1, Generation: 2, CancelID: "cancel"}
	bus.deltas <- cancel
	bus.deltas <- cancel
	bus.deltas <- live.Delta{SessionID: sid, ExecID: "running", ExecEpoch: 3, Generation: 2, ChunkSeq: 1, Text: "current"}
	bus.deltas <- live.Delta{SessionID: sid, ExecID: "new", ExecEpoch: 1, Generation: 1, ChunkSeq: 1, Text: "new"}
	close(bus.deltas)
	var got draftFrames
	sink := draftBoundarySink{
		// 在写口的第一次刷新时清空原投影，之后不能再从中读取代次和终态。
		ready:     sync.OnceFunc(func() { *st = session.State{} }),
		traceSink: traceSink{delta: got.record},
	}
	err := (Source{Log: memstore.New(memstore.Options{}).CoreStores().Log, Live: bus}).Stream(t.Context(), st, st.Seq, sink)
	want := draftFrames{{cancelID: "cancel"}, {text: "current"}, {text: "new"}}
	if !errors.Is(err, ErrLiveDisconnected) || !slices.Equal(got, want) {
		t.Fatalf("drafts %v, err %v", got, err)
	}
}

func TestDraftsReplayThenResume(t *testing.T) {
	const run = "waiting"
	st := &session.State{Seq: 10, Executions: session.NewExecutionIndex(
		session.Execution{ExecID: run, ExecEpoch: 3, Status: session.ExecutionWaiting},
	)}
	ds := newDrafts(st, nil)
	var got draftFrames
	ds.emit = got.record
	before := func(e *v1.Event) {
		t.Helper()
		if err := ds.before(e); err != nil {
			t.Fatal(err)
		}
	}
	write := func(d live.Delta) {
		t.Helper()
		if err := ds.write(d); err != nil {
			t.Fatal(err)
		}
	}
	start := func(seq, epoch uint64) {
		before(&v1.Event{Seq: seq, Payload: &v1.Event_ExecutionStarted{
			ExecutionStarted: &v1.ExecutionStarted{ExecId: run, ExecEpoch: epoch},
		}})
	}

	// 游标落后于投影。重放的启动不能解除暂停，只有新启动才能恢复输出。
	*st = session.State{}
	start(10, 3)
	d := live.Delta{ExecID: run, Generation: 1, ChunkSeq: 1, AfterSeq: 10, ExecEpoch: 3, Text: "waiting"}
	write(d)
	start(11, 4)
	d.Text, d.ChunkSeq = "old", 2
	write(d)
	d.Text, d.Generation, d.AfterSeq, d.ExecEpoch = "resumed", 2, 11, 4
	write(d)

	before(&v1.Event{Seq: 12, Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
		Kind:       v1.EffectKind_EFFECT_KIND_OUTPUT,
		Disclosure: &v1.EffectDispatched_Output{Output: &v1.OutputDisclosure{ExecId: run}},
	}}})
	d.Text, d.Generation = "settled", 3
	write(d)
	d.Text, d.AfterSeq = "next", 12
	write(d)
	before(&v1.Event{Seq: 13, Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: run}}})
	write(d.Cancel("interrupted"))
	d.Text, d.Generation, d.AfterSeq = "interrupted", 4, 13
	write(d)
	want := draftFrames{{text: "resumed"}, {text: "next"}, {cancelID: "waiting/3"}}
	if !slices.Equal(got, want) {
		t.Fatalf("drafts %v, want %v", got, want)
	}
}

func TestDraftCancellationSkipsEndedAndLegacyFrames(t *testing.T) {
	for _, d := range []live.Delta{
		{ExecID: "legacy", Text: "legacy"},
		{ExecID: "ended", Generation: 1, End: true},
	} {
		t.Run(d.ExecID, func(t *testing.T) {
			ds := newDrafts(&session.State{}, nil)
			ds.emit = func(d live.Delta) error {
				if d.CancelID != "" {
					t.Errorf("unexpected cancellation %s", d.CancelID)
				}
				return nil
			}
			if d.End {
				if err := ds.write(live.Delta{ExecID: d.ExecID, Generation: d.Generation, ChunkSeq: 1, Text: "partial"}); err != nil {
					t.Fatal(err)
				}
			}
			if err := ds.write(d); err != nil {
				t.Fatal(err)
			}
			if err := ds.before(&v1.Event{Seq: 1, Payload: &v1.Event_ExecutionInterrupted{
				ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: d.ExecID},
			}}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func BenchmarkDraftSubscription(b *testing.B) {
	for _, n := range []int{0, 118, 670, 10000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			runs := make([]session.Execution, n+1)
			for i := range n {
				runs[i] = session.Execution{ExecID: "exec_" + strconv.Itoa(i), ExecEpoch: 1, Status: session.ExecutionDone}
			}
			runs[n] = session.Execution{ExecID: "running", ExecEpoch: 2, Status: session.ExecutionRunning, Active: true}
			st := &session.State{Executions: session.NewExecutionIndex(runs...)}
			b.ReportAllocs()
			for b.Loop() {
				ds := newDrafts(st, nil)
				ds.lookup("running")
				ds.lookup("new")
			}
		})
	}
}
