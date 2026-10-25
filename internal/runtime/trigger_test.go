package runtime_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog"
	"yanshi/internal/ids"
	"yanshi/internal/model"
	"yanshi/internal/model/echo"
	"yanshi/internal/model/script"
	"yanshi/internal/node"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

type triggerEnv struct {
	t    *testing.T
	clk  *clock.Fake
	core *app.Core
	sid  string
}

func newTriggerEnv(t *testing.T) *triggerEnv {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 10, 25, 1, 0, 0, 0, time.UTC))
	defs, err := agentdef.NewRegistry(&agentdef.Def{Name: "day", Version: "1", Model: "echo/m", Streams: []agentdef.Stream{{Name: session.StreamTranscript, ExchangeGap: time.Minute, Trigger: &agentdef.Trigger{Quiet: time.Minute, Input: "整理交谈"}}}})
	if err != nil {
		t.Fatal(err)
	}
	gw := model.NewGateway()
	gw.Register("echo", echo.Provider{})
	core := app.NewCore(app.Memory(clk), app.Options{Clock: clk, IDs: func(string) ids.Generator { return ids.Sequential("id") }, Agents: defs, Model: gw, Blobs: artifact.NewMemBlobs(), NodeAuth: node.InsecureDevAuth{}})
	sid, err := core.Service.Create(context.Background(), service.CreateRequest{BusinessLine: "bl", EndUser: "u", Agent: "day"})
	if err != nil {
		t.Fatal(err)
	}
	return &triggerEnv{t, clk, core, sid}
}
func (e *triggerEnv) capture(id string) {
	e.t.Helper()
	_, err := e.core.Service.SubmitCaptures(context.Background(), e.sid, session.StreamTranscript, id, []*v1.CaptureSegment{{Speaker: v1.Speaker_SPEAKER_WEARER, Text: "明天发报价", SpokenAt: timestamppb.New(e.clk.Now()), TimeZone: "Asia/Shanghai"}})
	if err != nil {
		e.t.Fatal(err)
	}
}
func (e *triggerEnv) load() *session.State {
	e.t.Helper()
	st, err := e.core.Store.Load(context.Background(), e.sid)
	if err != nil {
		e.t.Fatal(err)
	}
	return st
}
func (e *triggerEnv) worker(id string) *runtime.Worker {
	cfg := e.core.WorkerConfig(id, workqueue.Pool{}, nil)
	cfg.Heartbeat = 0
	return runtime.New(cfg)
}
func (e *triggerEnv) steps(w *runtime.Worker, n int) {
	e.t.Helper()
	for range n {
		if _, err := w.Step(context.Background()); err != nil {
			e.t.Fatal(err)
		}
	}
}

// 连续批次不再唤醒停放的 Session；到期后重新检查最后写入时间，推迟截止时间。触发始终属于后台池。
func TestTriggerQuietCoalescingAndBackground(t *testing.T) {
	e := newTriggerEnv(t)
	e.capture("c1")
	interactive := runtime.New(e.core.WorkerConfig("interactive", workqueue.Pool{MinPriority: workqueue.Interactive}, nil))
	if did, err := interactive.Step(context.Background()); did || err != nil {
		t.Fatalf("interactive claimed capture: %v %v", did, err)
	}
	w := e.worker("w")
	e.steps(w, 1)
	e.clk.Advance(40 * time.Second)
	e.capture("c2")
	if did, err := w.Step(context.Background()); did || err != nil {
		t.Fatalf("new batch woke parked trigger: %v %v", did, err)
	}
	e.clk.Advance(20 * time.Second)
	e.steps(w, 1)
	if len(e.load().Summaries()) != 0 {
		t.Fatal("triggered before quiet since last write")
	}
	e.clk.Advance(40 * time.Second)
	e.steps(w, 1)
	st := e.load()
	r := st.Active()
	if r == nil || r.Trigger.GetCaptureSeq() != st.Captures.LastSeq || st.WorkClass().Priority != workqueue.Background {
		t.Fatalf("trigger=%+v", r)
	}
	e.steps(w, 6)
	e.clk.Advance(time.Hour)
	e.steps(w, 4)
	if len(e.load().Summaries()) != 1 {
		t.Fatal("repeated trigger without new capture")
	}
	e.capture("c3")
	e.steps(w, 1)
	e.clk.Advance(time.Minute)
	e.steps(w, 6)
	if len(e.load().Summaries()) != 2 {
		t.Fatal("new capture did not trigger again")
	}
}

func TestTriggerWaitsForActiveRunAndStopsOnClose(t *testing.T) {
	for _, closeSession := range []bool{false, true} {
		t.Run(map[bool]string{false: "active", true: "closed"}[closeSession], func(t *testing.T) {
			e := newTriggerEnv(t)
			sub, err := e.core.Service.Submit(context.Background(), e.sid, model.TextBlocks("用户输入"))
			if err != nil {
				t.Fatal(err)
			}
			e.capture("c1")
			e.clk.Advance(time.Minute)
			if closeSession {
				if err := e.core.Service.Close(context.Background(), e.sid, "test", ""); err != nil {
					t.Fatal(err)
				}
			}
			w := e.worker("w")
			e.steps(w, 1)
			if len(e.load().Summaries()) != 1 {
				t.Fatal("triggered while active or closed")
			}
			e.steps(w, 10)
			st := e.load()
			if closeSession {
				if len(st.Summaries()) != 1 {
					t.Fatal("triggered after close")
				}
			} else if len(st.Summaries()) != 2 || st.Run(sub.RunID).Status != session.RunCompleted {
				t.Fatal("pending capture was lost after active run completed")
			}
		})
	}
}

type triggerFaultLog struct {
	eventlog.Log
	after  bool
	fired  bool
	before func()
}

func (l *triggerFaultLog) Append(ctx context.Context, sid string, seq uint64, events ...*v1.Event) (uint64, error) {
	for _, e := range events {
		if e.GetRunRequested().GetTrigger() != nil && !l.fired {
			l.fired = true
			if l.before != nil {
				l.before()
				return l.Log.Append(ctx, sid, seq, events...)
			}
			if l.after {
				if _, err := l.Log.Append(ctx, sid, seq, events...); err != nil {
					return 0, err
				}
			}
			return 0, errors.New("injected trigger append failure")
		}
	}
	return l.Log.Append(ctx, sid, seq, events...)
}

// 在写触发前后崩溃，队列中的租约仍能被接管；位置仅在 RunRequested 生效时消费，失败的 Run 不会自行触发第二次。
func TestTriggerCrashBeforeAndAfterAppend(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(map[bool]string{false: "before", true: "after"}[after], func(t *testing.T) {
			e := newTriggerEnv(t)
			e.capture("c1")
			e.clk.Advance(time.Minute)
			cfg := e.core.WorkerConfig("crashing", workqueue.Pool{}, nil)
			store := *cfg.Store
			injected := &triggerFaultLog{Log: store.Log, after: after}
			store.Log = injected
			cfg.Store = &store
			w := runtime.New(cfg)
			if _, err := w.Step(context.Background()); err == nil {
				t.Fatal("did not inject append failure")
			}
			w.Kill()
			e.clk.Advance(time.Minute)
			next := e.worker("next")
			e.steps(next, 8)
			if !injected.fired || len(e.load().Summaries()) != 1 {
				t.Fatal("trigger lost or duplicated after takeover")
			}
			e.clk.Advance(time.Hour)
			e.steps(next, 5)
			if len(e.load().Summaries()) != 1 {
				t.Fatal("trigger repeated after recovery")
			}
		})
	}
}

// 乐观冲突必须重新决定：触发写入前刚补交的新批次重置静默期，不能沿用旧的决定。
func TestTriggerConflictRechecksQuietPeriod(t *testing.T) {
	e := newTriggerEnv(t)
	e.capture("c1")
	e.clk.Advance(time.Minute)
	cfg := e.core.WorkerConfig("w", workqueue.Pool{}, nil)
	store := *cfg.Store
	store.Log = &triggerFaultLog{Log: store.Log, before: func() { e.capture("c2") }}
	cfg.Store = &store
	w := runtime.New(cfg)
	e.steps(w, 2)
	if len(e.load().Summaries()) != 0 {
		t.Fatal("trigger used stale quiet deadline after conflict")
	}
	e.clk.Advance(time.Minute)
	e.steps(w, 6)
	if len(e.load().Summaries()) != 1 {
		t.Fatal("trigger lost after conflict")
	}
}

// 决定之后、追加之前到达的用户输入优先开启 Run，触发冲突后须等它结束，不能再开一个并行 Run。
func TestTriggerConflictWithUserInput(t *testing.T) {
	e := newTriggerEnv(t)
	e.capture("c1")
	e.clk.Advance(time.Minute)
	cfg := e.core.WorkerConfig("w", workqueue.Pool{}, nil)
	store := *cfg.Store
	store.Log = &triggerFaultLog{Log: store.Log, before: func() {
		if _, err := e.core.Service.Submit(context.Background(), e.sid, model.TextBlocks("用户输入")); err != nil {
			t.Fatal(err)
		}
	}}
	cfg.Store = &store
	w := runtime.New(cfg)
	e.steps(w, 1)
	if st := e.load(); len(st.Summaries()) != 1 || st.Active().Trigger != nil {
		t.Fatal("trigger raced ahead of committed user input")
	}
	e.steps(w, 10)
	if len(e.load().Summaries()) != 2 {
		t.Fatal("pending trigger lost after user run")
	}
}

// 租约过期后另一 Worker 先写入同一位置；旧 Worker 的决定必须在冲突后作废。
func TestTriggerConcurrentWorkerAfterLeaseExpiry(t *testing.T) {
	e := newTriggerEnv(t)
	e.capture("c1")
	e.clk.Advance(time.Minute)
	next := e.worker("next")
	cfg := e.core.WorkerConfig("old", workqueue.Pool{}, nil)
	store := *cfg.Store
	store.Log = &triggerFaultLog{Log: store.Log, before: func() { e.clk.Advance(time.Minute); e.steps(next, 1) }}
	cfg.Store = &store
	old := runtime.New(cfg)
	e.steps(old, 2)
	e.steps(next, 6)
	if st := e.load(); len(st.Summaries()) != 1 || st.Summaries()[0].Status != session.RunCompleted {
		t.Fatal("concurrent workers lost or duplicated trigger")
	}
}

func TestClosedTriggerDoesNotRequireAgentDefinition(t *testing.T) {
	e := newTriggerEnv(t)
	e.capture("c1")
	if err := e.core.Service.Close(context.Background(), e.sid, "test", ""); err != nil {
		t.Fatal(err)
	}
	cfg := e.core.WorkerConfig("w", workqueue.Pool{}, nil)
	cfg.Agents, _ = agentdef.NewRegistry()
	e.steps(runtime.New(cfg), 2)
}

// 有未处理旁听时，用户中断等待回答的 Run，必须立即重新安排触发，不能继续停在提问原来的截止时间。
func TestTriggerAfterInterruptingSuspendedRun(t *testing.T) {
	e := newTriggerEnv(t)
	e.capture("c1")
	sub, err := e.core.Service.Submit(context.Background(), e.sid, model.TextBlocks("ask 选哪个？ | 甲 | 乙"))
	if err != nil {
		t.Fatal(err)
	}
	base, _ := e.core.Service.Agents.Default("day")
	def := *base
	def.Capabilities = []string{"ask_user"}
	cfg := e.core.WorkerConfig("w", workqueue.Pool{}, nil)
	cfg.Agents, err = agentdef.NewRegistry(&def)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Model = script.Provider{}
	e.core.Catalog.AskTimeout = time.Hour
	w := runtime.New(cfg)
	e.steps(w, 4)
	if st := e.load(); st.Active() == nil || st.Active().Status != session.RunSuspended {
		t.Fatal("run did not suspend waiting for the user")
	}
	if err := e.core.Service.Interrupt(context.Background(), e.sid, sub.RunID); err != nil {
		t.Fatal(err)
	}
	e.clk.Advance(time.Minute)
	e.steps(w, 6)
	if len(e.load().Summaries()) != 2 {
		t.Fatal("pending trigger stayed parked until the interrupted question's deadline")
	}
}

type triggerAdmissionFunc func(context.Context, string) error

func (f triggerAdmissionFunc) Admit(ctx context.Context, bl string) error { return f(ctx, bl) }
func TestTriggerAdmissionAndQuotaDoNotConsumePosition(t *testing.T) {
	for _, kind := range []string{"admission", "quota"} {
		t.Run(kind, func(t *testing.T) {
			e := newTriggerEnv(t)
			clear := func() {}
			if kind == "admission" {
				e.core.Service.Admission = triggerAdmissionFunc(func(context.Context, string) error {
					return &service.OverloadedError{RetryAt: e.clk.Now().Add(time.Minute)}
				})
				clear = func() { e.core.Service.Admission = nil }
			} else {
				uses := usage.NewMem()
				limits := usage.Limits{EndUserDaily: 0.001}
				if err := limits.Prepare(); err != nil {
					t.Fatal(err)
				}
				quotas := &usage.Quotas{Store: uses, Limits: map[string]usage.Limits{"bl": limits}}
				e.core.Service.Quotas = quotas
				if err := uses.Record(context.Background(), &usage.Entry{ID: "used", BusinessLine: "bl", EndUser: "u", Kind: usage.Model, Cost: usage.Yuan(0.001), At: e.clk.Now()}); err != nil {
					t.Fatal(err)
				}
				clear = func() { quotas.Limits = nil }
			}
			e.capture("c1")
			e.clk.Advance(time.Minute)
			cfg := e.core.WorkerConfig("w", workqueue.Pool{}, nil)
			cfg.QuotaRecheck = time.Minute
			w := runtime.New(cfg)
			e.steps(w, 1)
			if st := e.load(); len(st.Summaries()) != 0 || st.Captures.Streams[session.StreamTranscript].TriggeredSeq != 0 {
				t.Fatal("rejected trigger consumed position")
			}
			if did, err := w.Step(context.Background()); did || err != nil {
				t.Fatal("rejected trigger busy loops")
			}
			clear()
			e.clk.Advance(time.Minute)
			e.steps(w, 6)
			if len(e.load().Summaries()) != 1 {
				t.Fatal("trigger did not resume after admission/quota recovered")
			}
		})
	}
}

func TestTriggerInputIDCannotBePreemptedByClient(t *testing.T) {
	e := newTriggerEnv(t)
	e.capture("c1")
	id := session.TriggerInputID(session.StreamTranscript, e.load().Captures.LastSeq)
	if _, err := e.core.Service.SubmitWithID(context.Background(), e.sid, id, model.TextBlocks("用户输入")); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("reserved trigger input ID: %v", err)
	}
	e.clk.Advance(time.Minute)
	e.steps(e.worker("w"), 6)
	if len(e.load().Summaries()) != 1 {
		t.Fatal("client input blocked platform trigger")
	}
}

type failingTriggerModel struct{}

var errTriggerModelUnavailable = errors.New("model unavailable")

func (failingTriggerModel) Generate(context.Context, *model.Request, func(model.Delta)) (*model.Response, error) {
	return nil, errTriggerModelUnavailable
}
func TestFailedTriggerDoesNotRetryWithoutNewCapture(t *testing.T) {
	e := newTriggerEnv(t)
	e.capture("c1")
	e.clk.Advance(time.Minute)
	cfg := e.core.WorkerConfig("w", workqueue.Pool{}, nil)
	cfg.Model = failingTriggerModel{}
	w := runtime.New(cfg)
	steps := func(n int) {
		for range n {
			if _, err := w.Step(context.Background()); err != nil && !errors.Is(err, errTriggerModelUnavailable) {
				t.Fatal(err)
			}
		}
	}
	steps(8)
	st := e.load()
	if len(st.Summaries()) != 1 || st.Summaries()[0].Status != session.RunFailed {
		t.Fatalf("expected failed trigger: %+v", st.Summaries())
	}
	e.clk.Advance(time.Hour)
	steps(8)
	if len(e.load().Summaries()) != 1 {
		t.Fatal("failed trigger automatically retried same position")
	}
	e.capture("c2")
	steps(1)
	e.clk.Advance(time.Minute)
	steps(8)
	if len(e.load().Summaries()) != 2 {
		t.Fatal("new capture did not enable trigger after failure")
	}
}
