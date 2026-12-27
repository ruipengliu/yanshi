package feed

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// flakyWait 的前 n 次 Wait 立即失败（数据库短暂不可用）。
type flakyWait struct {
	*memlog.Log
	mu sync.Mutex
	n  int
}

func (l *flakyWait) Wait(ctx context.Context, sid string, after uint64) (uint64, error) {
	l.mu.Lock()
	fail := l.n > 0
	l.n--
	l.mu.Unlock()
	if fail {
		return 0, errors.New("database unavailable")
	}
	return l.Log.Wait(ctx, sid, after)
}

type chanSink struct{ events chan *v2.Event }

func (s chanSink) Event(e *v2.Event) error { s.events <- e; return nil }
func (chanSink) Delta(live.Delta) error    { return nil }
func (chanSink) Ping() error               { return nil }
func (chanSink) Flush() error              { return nil }

// 等待日志前进的出错是暂时的：恢复后流继续推送新事件，而不是停在那里只保活。
func TestStreamRecoversFromWaitErrors(t *testing.T) {
	waitRetryMin, waitRetryMax = time.Millisecond, 5*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := &flakyWait{Log: memlog.New(), n: 3}
	ev := func(i int) *v2.Event {
		return &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r" + string(rune('0'+i))}}}
	}
	if _, err := log.Append(ctx, lifecycle.SessionOnly("ses_v1_000_000_s1"), 0, nil, ev(1)); err != nil {
		t.Fatal(err)
	}
	sink := chanSink{events: make(chan *v2.Event, 8)}
	stopped := make(chan struct{})
	go func() {
		_ = Source{Log: log, Live: live.Discard{}}.Stream(ctx, &session.State{SessionID: "ses_v1_000_000_s1"}, 0, sink)
		close(stopped)
	}()
	defer func() { cancel(); <-stopped }() // 先于下一个用例修改退避参数结束
	for i := 1; i <= 3; i++ {
		if i > 1 {
			if _, err := log.Append(ctx, lifecycle.SessionOnly("ses_v1_000_000_s1"), uint64(i-1), nil, ev(i)); err != nil {
				t.Fatal(err)
			}
		}
		select {
		case e := <-sink.events:
			if e.GetSeq() != uint64(i) {
				t.Fatalf("got seq %d, want %d", e.GetSeq(), i)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("event %d never delivered", i)
		}
	}
}

// 一批日志以隐藏事件收尾时，下一次读取仍从该事件之后开始。
func TestStreamAdvancesPastHiddenEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const sid = "ses_v1_000_000_s1"
	log := &streamCursorLog{Log: memlog.New(), reads: make(chan uint64, 4)}
	visible := func() *v2.Event {
		return &v2.Event{Payload: &v2.Event_InputAccepted{InputAccepted: &v2.InputAccepted{ExecId: "r"}}}
	}
	hidden := func() *v2.Event {
		return &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ProposalId: "p", ExactSnapshot: []byte("private snapshot"),
		}}}
	}
	if _, err := log.Append(ctx, lifecycle.SessionOnly(sid), 0, nil, visible(), hidden()); err != nil {
		t.Fatal(err)
	}
	sink := chanSink{events: make(chan *v2.Event, 8)}
	done := make(chan struct{})
	var streamErr error
	go func() {
		src := Source{Log: log, Live: live.Discard{}}
		streamErr = src.Stream(ctx, &session.State{SessionID: sid}, 0, sink)
		close(done)
	}()
	defer func() { cancel(); <-done }()
	for _, want := range []uint64{0, 2} {
		select {
		case after := <-log.reads:
			if after != want {
				t.Fatalf("read after %d, want %d", after, want)
			}
		case <-ctx.Done():
			t.Fatalf("no log read after %d: %v", want, ctx.Err())
		}
	}
	if _, err := log.Append(ctx, lifecycle.SessionOnly(sid), 2, nil, hidden(), visible()); err != nil {
		t.Fatal(err)
	}
	for _, want := range []uint64{1, 4} {
		select {
		case e := <-sink.events:
			if e.GetSeq() != want || e.GetInputAccepted() == nil {
				t.Fatalf("delivered event %v, want InputAccepted at seq %d", e, want)
			}
		case <-ctx.Done():
			t.Fatalf("event %d never delivered: %v", want, ctx.Err())
		}
	}
	cancel()
	<-done
	if !errors.Is(streamErr, context.Canceled) || len(sink.events) != 0 {
		t.Fatalf("stream ended with %v and %d extra events", streamErr, len(sink.events))
	}
}

type streamCursorLog struct {
	*memlog.Log
	reads chan uint64
}

func (l *streamCursorLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v2.Event, error) {
	events, err := l.Log.Read(ctx, sid, after, limit)
	select {
	case l.reads <- after:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return events, err
}

func TestSharedStreamAdvancesPastHiddenEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const sid, run, endpoint = "ses_v1_000_000_s1", "r", "http://worker"
	log := &streamCursorLog{Log: memlog.New(), reads: make(chan uint64, 8)}
	tracer, recorder := tracing.NewRecorder()
	hub := &Hub{Log: sharedGapLog{Log: log.Log, skip: 3}, Tracer: tracer}
	bus := followingLive{bufferedLive: bufferedLive{deltas: make(chan live.Delta, 2)}, endpoints: make(chan string, 8)}
	received := chanSink{events: make(chan *v2.Event, 8)}
	deltas := make(chan live.Delta, 2)
	sink := traceSink{event: received.Event, delta: func(d live.Delta) error {
		deltas <- d
		return nil
	}}
	src := Source{Log: log, Live: bus, Hub: hub}
	done := make(chan struct{})
	var streamErr error
	go func() {
		streamErr = src.Stream(ctx, &session.State{SessionID: sid}, 0, sink)
		close(done)
	}()
	defer func() { cancel(); <-done }()

	checkEndpoint := func(want string) {
		t.Helper()
		if got := receiveStreamValue(ctx, t, bus.endpoints); got != want {
			t.Fatalf("follow endpoint %q, want %q", got, want)
		}
	}
	checkEndpoint("")
	if got := receiveStreamValue(ctx, t, log.reads); got != 0 {
		t.Fatalf("initial read after %d, want 0", got)
	}

	hidden := func() *v2.Event {
		return &v2.Event{Payload: &v2.Event_ProposalAccepted{ProposalAccepted: &v2.ProposalAccepted{
			ExactSnapshot: []byte("private snapshot"),
		}}}
	}
	started := &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: &v2.ExecutionStarted{
		ExecId: run, BizVersion: "v1", ExecEpoch: 1, LiveEndpoint: endpoint,
	}}}
	if _, err := log.Append(ctx, lifecycle.SessionOnly(sid), 0, nil, started, hidden()); err != nil {
		t.Fatal(err)
	}
	checkEndpoint(endpoint)
	if got := receiveStreamValue(ctx, t, received.events); got.GetSeq() != 1 ||
		got.GetExecutionStarted().GetExecEpoch() != 1 || got.GetExecutionStarted().GetLiveEndpoint() != "" {
		t.Fatalf("unexpected public ExecutionStarted: %v", got)
	}

	// Hub 只发来 seq 4，订阅者须从已读的隐藏事件 seq 2 之后补读。
	if _, err := log.Append(ctx, lifecycle.SessionOnly(sid), 2, nil, hidden(), hidden()); err != nil {
		t.Fatal(err)
	}
	if got := receiveStreamValue(ctx, t, log.reads); got != 2 {
		t.Fatalf("gap read after %d, want 2", got)
	}
	checkEndpoint(endpoint) // 仅含隐藏事件的补读也推进跟随。

	// 若追踪未推进到 seq 4，补读期间滞留的另一 ExecEpoch 的增量会错误开启 span。
	bus.deltas <- live.Delta{SessionID: sid, ExecID: run, ExecEpoch: 2, AfterSeq: 3}
	bus.deltas <- live.Delta{SessionID: sid, ExecID: run, ExecEpoch: 1, AfterSeq: 4}
	for _, want := range []uint64{3, 4} {
		if d := receiveStreamValue(ctx, t, deltas); d.AfterSeq != want {
			t.Fatalf("delta after %d, want %d", d.AfterSeq, want)
		}
	}

	completed := &v2.Event{Payload: &v2.Event_SessionClosed{SessionClosed: &v2.SessionClosed{}}}
	if _, err := log.Append(ctx, lifecycle.SessionOnly(sid), 4, nil, completed); err != nil {
		t.Fatal(err)
	}
	checkEndpoint("")
	if got := receiveStreamValue(ctx, t, received.events); got.GetSeq() != 5 || got.GetSessionClosed() == nil {
		t.Fatalf("unexpected public SessionClosed: %v", got)
	}
	cancel()
	<-done
	if !errors.Is(streamErr, context.Canceled) || len(received.events) != 0 || len(log.reads) != 0 {
		t.Fatalf("stream ended with %v, %d extra events and %d extra reads", streamErr, len(received.events), len(log.reads))
	}

	spans := recorder.Records()
	if len(spans) != 1 {
		t.Fatalf("expected only the current Attempt span, got %v", spans)
	}
	fields := make(map[string]slog.Value)
	spans[0].Attrs(func(a slog.Attr) bool { fields[a.Key] = a.Value; return true })
	if fields[tracing.FieldName].String() != "live.stream" || fields[tracing.FieldExec].String() != run ||
		fields[tracing.FieldExecEpoch].Uint64() != 1 || fields[tracing.FieldOutcome].String() != "done" ||
		fields[tracing.FieldDeltas].Int64() != 1 || fields[tracing.FieldFirstDelta].Kind() != slog.KindFloat64 {
		t.Fatalf("live stream span = %v", fields)
	}
}

// sharedGapLog 仅在共享读者的批次中制造缺口，订阅者补读时仍能读取完整日志。
type sharedGapLog struct {
	*memlog.Log
	skip uint64
}

func (l sharedGapLog) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v2.Event, error) {
	events, err := l.Log.Read(ctx, sid, after, limit)
	if len(events) > 0 && events[0].GetSeq() == l.skip {
		events = events[1:]
	}
	return events, err
}

type followingLive struct {
	bufferedLive
	endpoints chan string
}

func (b followingLive) SubscribeFollowing(sid string) (<-chan live.Delta, func(string), func()) {
	deltas, cancel := b.Subscribe(sid)
	return deltas, func(endpoint string) { b.endpoints <- endpoint }, cancel
}

func receiveStreamValue[T any](ctx context.Context, t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

// TestStreamEndsWhenSessionDeleted：删除记录写入后流立即结束（ErrDeleted），不等保活周期的复查。
func TestStreamEndsWhenSessionDeleted(t *testing.T) {
	ctx := context.Background()
	dels := lifecycle.NewMemDeletions()
	done := make(chan error, 1)
	go func() {
		src := Source{Log: memlog.New(), Live: live.Discard{}, Deletions: dels, PingInterval: time.Hour}
		done <- src.Stream(ctx, &session.State{SessionID: "ses_v1_000_000_s1"}, 0, chanSink{events: make(chan *v2.Event, 8)})
	}()
	time.Sleep(20 * time.Millisecond)
	if _, err := dels.Mark(ctx, &lifecycle.Tombstone{SessionID: "ses_v1_000_000_s1", BusinessLine: "bl", Reason: "user", RequestedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrDeleted) {
			t.Fatalf("stream ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stream still open after the session was deleted")
	}
}

func TestLiveStreamTrace(t *testing.T) {
	for _, outcome := range []string{"done", "canceled", "error"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			tracer, recorder := tracing.NewRecorder()
			const sid, run = "ses_v1_000_000_s1", "run_1"
			log := memlog.New()
			bus := bufferedLive{deltas: make(chan live.Delta, 3)}
			bus.deltas <- live.Delta{SessionID: sid, ExecID: run, ExecEpoch: 2, Text: "private"}
			bus.deltas <- live.Delta{SessionID: sid, ExecID: run, ExecEpoch: 2, End: true}
			bus.deltas <- live.Delta{SessionID: sid, ExecID: run, ExecEpoch: 2, Reasoning: "private"}
			failed := errors.New("sink write failed")
			frames := 0
			sink := traceSink{
				delta: func(live.Delta) error {
					frames++
					if frames < 3 {
						return nil
					}
					switch outcome {
					case "error":
						return failed
					case "canceled":
						cancel()
					case "done":
						_, err := log.Append(ctx, lifecycle.SessionOnly(sid), 0, nil, &v2.Event{Payload: &v2.Event_SessionClosed{
							SessionClosed: &v2.SessionClosed{},
						}})
						return err
					}
					return nil
				},
				event: func(*v2.Event) error { cancel(); return nil },
			}
			src := Source{Log: log, Live: bus, Tracer: tracer}
			st := &session.State{SessionID: sid, Executions: session.NewExecutionIndex(session.Execution{ExecID: run, ExecEpoch: 2, Active: true, Status: session.ExecutionRunning})}
			err := src.Stream(ctx, st, 0, sink)
			wantErr, wantCount := context.Canceled, int64(2)
			if outcome == "error" {
				wantErr, wantCount = failed, 1
			}
			if !errors.Is(err, wantErr) || frames != 3 {
				t.Fatalf("Stream = %v, sent %d frames", err, frames)
			}
			recs := recorder.Records()
			if len(recs) != 1 {
				t.Fatalf("expected a single Attempt stream span, got %v", recs)
			}
			f := make(map[string]slog.Value)
			recs[0].Attrs(func(a slog.Attr) bool { f[a.Key] = a.Value; return true })
			first := f[tracing.FieldFirstDelta]
			if f[tracing.FieldName].String() != "live.stream" || f[tracing.FieldOutcome].String() != outcome ||
				f[tracing.FieldTraceID].String() != tracing.TraceID(run) || f[tracing.FieldExec].String() != run ||
				f[tracing.FieldSession].String() != sid || f[tracing.FieldExecEpoch].Uint64() != 2 ||
				f[tracing.FieldDeltas].Int64() != wantCount || first.Kind() != slog.KindFloat64 ||
				first.Float64() < 0 || first.Float64() > f[tracing.FieldDuration].Float64() {
				t.Errorf("live stream span = %v", f)
			}
		})
	}
}

type bufferedLive struct{ deltas chan live.Delta }

func (bufferedLive) Publish(live.Delta) {}
func (b bufferedLive) Subscribe(string) (<-chan live.Delta, func()) {
	return b.deltas, func() {}
}

type traceSink struct {
	chanSink
	delta func(live.Delta) error
	event func(*v2.Event) error
}

func (s traceSink) Delta(d live.Delta) error { return s.delta(d) }
func (s traceSink) Event(e *v2.Event) error  { return s.event(e) }
