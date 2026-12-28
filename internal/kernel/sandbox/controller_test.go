package sandbox_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/nodetest"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func TestControllerTrace(t *testing.T) {
	for _, fail := range []bool{false, true} {
		name, outcome := "ok", "ok"
		if fail {
			name, outcome = "execution error", "failed"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			tracer, recorder := tracing.NewRecorder()
			clk := clock.Real{}
			const sid, run, call = "ses_v1_000_000_test", "run_1", "call_1"
			store := &session.Store{Log: memlog.New(), Clock: clk, IDs: ids.Sequential("e")}
			if err := store.Commit(ctx, &session.State{SessionID: sid}, &v2.Event{Payload: &v2.Event_SessionCreated{
				SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: "user", Target: &v2.TargetRef{TargetId: "a", Version: "1"}},
			}}); err != nil {
				t.Fatal(err)
			}
			inbox, queue := node.NewMemInbox(), memqueue.New(clk)
			hub := &node.Hub{Inbox: inbox, Store: store, Results: traceResultWriter{}, Tracer: tracer}
			router := &sandbox.Router{Hub: hub, Queue: queue}
			inv := &v2.Invoke{SessionId: sid, ExecId: run, CallId: call, Capability: "run_python", ArgumentsJson: `{"code":"private"}`}
			if err := router.Dispatch(ctx, "user", sandbox.NodeID(sid), inv, workqueue.Class{}); err != nil {
				t.Fatal(err)
			}
			provider := sandbox.NewFake()
			if fail {
				provider.ExecFunc = func(context.Context, string, sandbox.ExecRequest) (*sandbox.ExecResult, error) {
					return nil, errors.New("private failure")
				}
			}
			controller := &sandbox.Controller{ID: "c", Queue: queue, Hub: hub, Provider: provider, Clock: clk,
				Activity: sandbox.NewMemActivity(), Ledger: sandbox.NewMemLedger(), Tracer: tracer}
			if did, err := controller.Step(ctx); !did || err != nil {
				t.Fatalf("controller Step = %v, %v", did, err)
			}
			records := recorder.Records()
			expectedNames := []string{"sandbox.prepare", "sandbox.run", "sandbox.exec", "tool.result"}
			if len(records) != len(expectedNames) {
				t.Fatalf("controller recorded %v", records)
			}
			var fields []map[string]slog.Value
			for i, rec := range records {
				f := make(map[string]slog.Value)
				rec.Attrs(func(a slog.Attr) bool { f[a.Key] = a.Value; return true })
				fields = append(fields, f)
				if f[tracing.FieldName].String() != expectedNames[i] || f[tracing.FieldTraceID].String() != tracing.TraceID(run) ||
					f[tracing.FieldSession].String() != sid || f[tracing.FieldExec].String() != run ||
					f[tracing.FieldCall].String() != call || f[tracing.FieldKind].String() != "sandbox" ||
					f[tracing.FieldOutcome].String() != []string{"ok", outcome, outcome, outcome}[i] {
					t.Errorf("controller span = %v", f)
				}
			}
			for _, child := range fields[:2] {
				if child[tracing.FieldParentSpanID].String() != fields[2][tracing.FieldSpanID].String() {
					t.Errorf("sandbox exec did not parent %v", child)
				}
			}
		})
	}
}

type traceResultWriter struct{}

func (traceResultWriter) NodeResult(context.Context, string, string, string, []*v2.ContentBlock, bool) error {
	return nil
}

// 沙箱只执行本 Session 的调用：工作区按 Node ID 打开，别的 Session 的调用即使进了它的 Inbox 也不执行。
func TestSandboxRunsOnlyItsOwnSessionsCalls(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(1000, 0))
	q := memqueue.New(clk)
	hub := &node.Hub{Dir: node.NewMemDirectory(clk), Inbox: node.NewMemInbox(), Clock: clk}
	hub.Store = &session.Store{Log: memlog.New(), Clock: clk, IDs: ids.Sequential("e")}
	st := &session.State{SessionID: "ses_v1_000_000_s_victim"}
	if err := hub.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_SessionCreated{SessionCreated: &v2.SessionCreated{
		BusinessLine: "bl", EndUser: "victim", Target: &v2.TargetRef{TargetId: "a", Version: "1"},
	}}}); err != nil {
		t.Fatal(err)
	}
	fake := sandbox.NewFake()
	r := &sandbox.Router{Hub: hub, Queue: q}
	victim := sandbox.NodeID("ses_v1_000_000_s_victim")
	inv := &v2.Invoke{SessionId: "ses_v1_000_000_s_mallory", ExecId: "run_1", CallId: "call_1", Capability: "read_file", ArgumentsJson: `{"path":"notes.txt"}`}

	if err := r.Dispatch(ctx, "victim", victim, inv, workqueue.Class{}); err == nil {
		t.Fatal("router dispatched another session's call to a sandbox")
	}
	// 绕过 Router 直接放入（例如来自此前的数据）：控制器丢弃它，不创建、不读取沙箱。
	if err := hub.Inbox.Put(ctx, "victim", victim, inv); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(ctx, victim, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	c := &sandbox.Controller{ID: "c1", Queue: q, Hub: hub, Provider: fake, Activity: sandbox.NewMemActivity(),
		Ledger: sandbox.NewMemLedger(), Clock: clk}
	if _, err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if fake.Exists(victim) {
		t.Fatal("sandbox created for another session's call")
	}
	if items, _, _ := hub.Inbox.Pending(ctx, "victim", victim); len(items) != 0 {
		t.Fatalf("call still pending: %v", items)
	}
}

// stopFailure 模拟 Stop 遇到可重试的错误时保留计算资源。
type stopFailure struct {
	*sandbox.Fake
	id  string
	err error
}

func (p stopFailure) Stop(ctx context.Context, id string) error {
	if id == p.id {
		return p.err
	}
	return p.Fake.Stop(ctx, id)
}

func TestReapRetriesRecoverableStopErrors(t *testing.T) {
	for _, stopErr := range []error{sandbox.ErrWorkspaceTooLarge, sandbox.ErrStopConflict} {
		t.Run(stopErr.Error(), func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1000, 0))
			fake := sandbox.NewFake()
			act := sandbox.NewMemActivity()
			c := &sandbox.Controller{Provider: stopFailure{Fake: fake, id: "sbx_retry", err: stopErr},
				Activity: act, Clock: clk, IdleTTL: time.Minute}
			for _, id := range []string{"sbx_retry", "sbx_small"} {
				if err := fake.Ensure(ctx, id); err != nil {
					t.Fatal(err)
				}
				if err := act.Touch(ctx, id, clk.Now()); err != nil {
					t.Fatal(err)
				}
			}
			clk.Advance(2 * time.Minute)
			if err := c.Reap(ctx); err != nil {
				t.Fatal(err)
			}
			if fake.Running("sbx_small") || !fake.Running("sbx_retry") {
				t.Fatalf("small running %v, retry running %v", fake.Running("sbx_small"), fake.Running("sbx_retry"))
			}
			// 刚重新记了活跃，立即再回收不会认领它。过了空闲期再次认领。
			if ids, _ := act.ClaimIdle(ctx, clk.Now().Add(-time.Minute), 10); len(ids) != 0 {
				t.Fatalf("claimed again immediately: %v", ids)
			}
			clk.Advance(2 * time.Minute)
			if ids, _ := act.ClaimIdle(ctx, clk.Now().Add(-time.Minute), 10); len(ids) != 1 || ids[0] != "sbx_retry" {
				t.Fatalf("not retried after idle period: %v", ids)
			}
		})
	}
}

type inspectStopProvider struct {
	*sandbox.Fake
	onStop func(ctx context.Context, id string) error
}

func (p inspectStopProvider) Stop(ctx context.Context, id string) error {
	if p.onStop != nil {
		if err := p.onStop(ctx, id); err != nil {
			return err
		}
	}
	return p.Fake.Stop(ctx, id)
}

func TestReapWritesRetryLeaseBeforeStop(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1000, 0))
	fake := sandbox.NewFake()
	act := sandbox.NewMemActivity()
	var sawLeaseDuringStop bool
	c := &sandbox.Controller{
		Provider: inspectStopProvider{
			Fake: fake,
			onStop: func(ctx context.Context, id string) error {
				has, err := act.Contains(ctx, id)
				if err != nil {
					return err
				}
				sawLeaseDuringStop = has
				if id == "sbx_fail" {
					return errors.New("boom")
				}
				return nil
			},
		},
		Activity: act,
		Clock:    clk,
		IdleTTL:  10 * time.Minute,
	}
	for _, id := range []string{"sbx_ok", "sbx_fail"} {
		if err := fake.Ensure(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := act.Touch(ctx, id, clk.Now()); err != nil {
			t.Fatal(err)
		}
	}
	clk.Advance(15 * time.Minute)
	err := c.Reap(ctx)
	if err == nil {
		t.Fatal("expected reap error for sbx_fail")
	}
	if !sawLeaseDuringStop {
		t.Fatal("expected retry lease activity row to exist before Provider.Stop")
	}
	if has, _ := act.Contains(ctx, "sbx_ok"); has {
		t.Fatal("expected activity row deleted after successful Stop")
	}
	if has, _ := act.Contains(ctx, "sbx_fail"); !has {
		t.Fatal("expected activity row retained after failed Stop")
	}
}

func TestWithdrawnStepClearsLateActivity(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const sid, eu = "ses_v1_000_000_withdrawn", "user"
	id := sandbox.NodeID(sid)
	clk := clock.NewFake(time.Unix(1000, 0))
	stores := wiring.Memory(clk)
	core := wiring.New(stores, wiring.Options{Clock: clk})
	if err := core.Store.Commit(ctx, &session.State{SessionID: sid}, &v2.Event{Payload: &v2.Event_SessionCreated{
		SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: eu, Target: &v2.TargetRef{TargetId: "a", Version: "1"}},
	}}); err != nil {
		t.Fatal(err)
	}
	inv := &v2.Invoke{SessionId: sid, ExecId: "r", CallId: "c", Capability: "run_python", ArgumentsJson: `{"code":"pass"}`}
	router := &sandbox.Router{Hub: core.Hub, Queue: stores.SandboxQueue}
	if err := router.Dispatch(ctx, eu, id, inv, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	provider := sandbox.NewFake()
	j := core.Janitor("j", provider, nil, 0)
	provider.ExecFunc = func(opCtx context.Context, _ string, _ sandbox.ExecRequest) (*sandbox.ExecResult, error) {
		if _, err := stores.Deletions.Mark(ctx, &lifecycle.Tombstone{SessionID: sid, BusinessLine: "bl", RequestedAt: clk.Now()}); err != nil {
			t.Fatal(err)
		}
		if err := stores.JanitorQueue.Enqueue(ctx, sid, workqueue.Class{}); err != nil {
			t.Fatal(err)
		}
		if did, err := j.Step(ctx); !did || err != nil {
			t.Fatalf("Janitor Step = %v, %v", did, err)
		}
		// 已在途的活跃写入落盘，随后执行方观察到 Inbox 已被撤回。
		if err := stores.Activity.Touch(ctx, id, clk.Now()); err != nil {
			t.Fatal(err)
		}
		<-opCtx.Done()
		if ctx.Err() != nil {
			t.Fatal("execution did not observe Inbox withdrawal")
		}
		return nil, opCtx.Err()
	}
	c := &sandbox.Controller{ID: "c", Hub: core.Hub, Provider: provider, Queue: stores.SandboxQueue,
		Activity: stores.Activity, Ledger: stores.Ledger, Clock: clk}
	if did, err := c.Step(ctx); !did || err != nil {
		t.Fatalf("controller Step = %v, %v", did, err)
	}
	if has, err := stores.Activity.(*sandbox.MemActivity).Contains(ctx, id); has || err != nil {
		t.Fatalf("withdrawn step left sandbox activity: %v, %v", has, err)
	}
}

func TestControlledSandboxRejectsLegacyAndWrongScope(t *testing.T) {
	ctx := t.Context()
	const sid = "ses_v1_000_000_test"
	id := sandbox.NodeID(sid)
	clk := clock.Real{}
	hub := &node.Hub{Inbox: node.NewMemInbox(), Store: &session.Store{Log: memlog.New(), Clock: clk, IDs: ids.Sequential("e")}}
	if err := hub.Store.Commit(ctx, &session.State{SessionID: sid}, &v2.Event{Payload: &v2.Event_SessionCreated{
		SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: "u", Target: &v2.TargetRef{TargetId: "dev", Version: "1"}},
	}}); err != nil {
		t.Fatal(err)
	}
	q := memqueue.New(clk)
	router := sandbox.Router{Hub: hub, Queue: q}
	provider := sandbox.NewFake()
	c := sandbox.Controller{ID: "c", Queue: q, Hub: hub, Clock: clk, Provider: provider, Activity: sandbox.NewMemActivity(), Ledger: sandbox.NewMemLedger(), RequireControlled: true}
	if err := router.Dispatch(ctx, "u", id, &v2.Invoke{SessionId: sid, CallId: "legacy", Capability: "exec"}, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	ci := nodetest.ControlledCall(1)
	cmd := ci.Dispatch.Command
	cmd.SessionId, cmd.AdapterId, cmd.Operation = sid, "sandbox", "exec"
	if err := router.DispatchControlled(ctx, "u", id, ci, workqueue.Class{}); err == nil {
		t.Fatal("wrong receiver accepted")
	}
	cmd.ReceiverId, cmd.Recipient, cmd.BusinessLine = id, id, "other"
	if err := router.DispatchControlled(ctx, "u", id, ci, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if did, err := c.Step(ctx); err != nil || !did {
			t.Fatal(did, err)
		}
	}
	items, _, err := hub.Inbox.PendingItems(ctx, "u", id)
	if err != nil || len(items) != 0 || provider.Exists(id) {
		t.Fatal("rejected call opened workspace or remained pending", err)
	}
}

func TestReapDoesNotKillActiveStepOrEraseNewerTouch(t *testing.T) {
	ctx := t.Context()
	const sid, eu = "ses_v1_000_000_race", "user"
	id := sandbox.NodeID(sid)
	clk := clock.NewFake(time.Unix(1000, 0))
	stores := wiring.Memory(clk)
	core := wiring.New(stores, wiring.Options{Clock: clk})
	if err := core.Store.Commit(ctx, &session.State{SessionID: sid}, &v2.Event{Payload: &v2.Event_SessionCreated{
		SessionCreated: &v2.SessionCreated{BusinessLine: "bl", EndUser: eu, Target: &v2.TargetRef{TargetId: "a", Version: "1"}},
	}}); err != nil {
		t.Fatal(err)
	}
	router := &sandbox.Router{Hub: core.Hub, Queue: stores.SandboxQueue}
	inv := &v2.Invoke{SessionId: sid, ExecId: "r", CallId: "c1", Capability: "run_python", ArgumentsJson: `{"code":"pass"}`}
	if err := router.Dispatch(ctx, eu, id, inv, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	execStarted := make(chan struct{})
	releaseExec := make(chan struct{})
	provider := sandbox.NewFake()
	provider.ExecFunc = func(context.Context, string, sandbox.ExecRequest) (*sandbox.ExecResult, error) {
		close(execStarted)
		<-releaseExec
		return &sandbox.ExecResult{Stdout: []byte("done")}, nil
	}
	c := &sandbox.Controller{
		ID: "c", Hub: core.Hub, Provider: provider, Queue: stores.SandboxQueue,
		Activity: stores.Activity, Ledger: stores.Ledger, Clock: clk, IdleTTL: time.Minute,
	}
	stepDone := make(chan error, 1)
	go func() {
		_, err := c.Step(ctx)
		stepDone <- err
	}()
	<-execStarted
	// 执行耗时超过 IdleTTL 时触发 Reap，不能杀掉运行中的沙箱。
	clk.Advance(5 * time.Minute)
	if err := c.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	if !provider.Running(id) {
		t.Fatal("Reap stopped an actively executing sandbox")
	}
	close(releaseExec)
	if err := <-stepDone; err != nil {
		t.Fatal(err)
	}

	// 验证 Stop 期间若其他节点写入更新的 Touch，DeleteIfIdle 不会抹掉新活跃记录。
	act := sandbox.NewMemActivity()
	_ = act.Touch(ctx, "sbx_touched", clk.Now())
	c2 := &sandbox.Controller{
		Provider: inspectStopProvider{
			Fake: provider,
			onStop: func(ctx context.Context, target string) error {
				return act.Touch(ctx, target, clk.Now().Add(time.Minute))
			},
		},
		Activity: act, Clock: clk, IdleTTL: time.Minute,
	}
	_ = provider.Ensure(ctx, "sbx_touched")
	clk.Advance(2 * time.Minute)
	if err := c2.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	if has, err := act.Contains(ctx, "sbx_touched"); err != nil || !has {
		t.Fatalf("concurrent Touch was erased by Reap: has=%v err=%v", has, err)
	}
}
