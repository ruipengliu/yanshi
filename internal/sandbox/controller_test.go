package sandbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/node"
	"yanshi/internal/sandbox"
	"yanshi/internal/session"
	"yanshi/internal/tracing"
	"yanshi/internal/workqueue"
	"yanshi/internal/workqueue/memqueue"
	"yanshi/sdk/nodesdk"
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
			if err := store.Commit(ctx, &session.State{SessionID: sid}, &v1.Event{Payload: &v1.Event_SessionCreated{
				SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "user", Agent: &v1.AgentRef{Name: "a", Version: "1"}},
			}}); err != nil {
				t.Fatal(err)
			}
			inbox, queue := node.NewMemInbox(), memqueue.New(clk)
			hub := &node.Hub{Inbox: inbox, Store: store, Results: traceResultWriter{}, Tracer: tracer}
			router := &sandbox.Router{Hub: hub, Queue: queue}
			inv := &v1.Invoke{SessionId: sid, RunId: run, CallId: call, Capability: "run_python", ArgumentsJson: `{"code":"private"}`}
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
					f[tracing.FieldSession].String() != sid || f[tracing.FieldRun].String() != run ||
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

func (traceResultWriter) NodeResult(context.Context, string, string, string, []*v1.ContentBlock, bool) error {
	return nil
}

// 沙箱只执行本 Session 的调用：工作区按 Node ID 打开，别的 Session 的调用即使进了它的 Inbox 也不执行。
func TestSandboxRunsOnlyItsOwnSessionsCalls(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(1000, 0))
	q := memqueue.New(clk)
	dir, inbox := node.NewMemStores(clk)
	hub := &node.Hub{Dir: dir, Inbox: inbox, Clock: clk}
	hub.Store = &session.Store{Log: memlog.New(), Clock: clk, IDs: ids.Sequential("e")}
	st := &session.State{SessionID: "ses_v1_000_000_s_victim"}
	if err := hub.Store.Commit(ctx, st, &v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
		BusinessLine: "bl", EndUser: "victim", Agent: &v1.AgentRef{Name: "a", Version: "1"},
	}}}); err != nil {
		t.Fatal(err)
	}
	fake := sandbox.NewFake()
	r := &sandbox.Router{Hub: hub, Queue: q}
	victim := sandbox.NodeID("ses_v1_000_000_s_victim")
	inv := &v1.Invoke{SessionId: "ses_v1_000_000_s_mallory", RunId: "run_1", CallId: "call_1", Capability: "read_file", ArgumentsJson: `{"path":"notes.txt"}`}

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

// tooLarge 是 Stop 时报告工作区超过上限的 Provider（K8s Provider 的行为）：计算资源不释放。
type tooLarge struct {
	*sandbox.Fake
	big string
}

func (p tooLarge) Stop(ctx context.Context, id string) error {
	if id == p.big {
		return sandbox.ErrWorkspaceTooLarge
	}
	return p.Fake.Stop(ctx, id)
}

// 工作区过大无法保存时，空闲回收不中断：其余沙箱照常停止，过大的沙箱重新记一次活跃，一个空闲周期后再试。
func TestReapRetriesWorkspaceTooLarge(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Unix(1000, 0))
	fake := sandbox.NewFake()
	act := sandbox.NewMemActivity()
	c := &sandbox.Controller{Provider: tooLarge{Fake: fake, big: "sbx_big"}, Activity: act, Clock: clk, IdleTTL: time.Minute}
	for _, id := range []string{"sbx_big", "sbx_small"} {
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
	if fake.Running("sbx_small") || !fake.Running("sbx_big") {
		t.Fatalf("small running %v, big running %v", fake.Running("sbx_small"), fake.Running("sbx_big"))
	}
	// 刚重新记了活跃：立即再回收不会认领它；过了空闲期再次认领。
	if ids, _ := act.ClaimIdle(ctx, clk.Now().Add(-time.Minute), 10); len(ids) != 0 {
		t.Fatalf("claimed again immediately: %v", ids)
	}
	clk.Advance(2 * time.Minute)
	if ids, _ := act.ClaimIdle(ctx, clk.Now().Add(-time.Minute), 10); len(ids) != 1 || ids[0] != "sbx_big" {
		t.Fatalf("not retried after idle period: %v", ids)
	}
}

const deletionSessionID = "ses_v1_000_000_delete_sandbox"

func TestRouterWithdrawsInboxAfterLateDispatch(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1000, 0))
	q, in := memqueue.New(clk), node.NewMemInbox()
	dels := lifecycle.NewMemDeletions()
	router := &sandbox.Router{Hub: &node.Hub{Inbox: in, Deletions: dels}, Queue: q}
	id := sandbox.NodeID(deletionSessionID)
	if _, err := dels.Mark(ctx, &lifecycle.Tombstone{SessionID: deletionSessionID, BusinessLine: "bl", RequestedAt: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := dels.Complete(ctx, deletionSessionID, clk.Now()); err != nil {
		t.Fatal(err)
	}
	if err := in.Put(ctx, "user", "device", &v1.Invoke{SessionId: deletionSessionID, CallId: "stale"}); err != nil {
		t.Fatal(err)
	}
	if err := in.Put(ctx, "user", "device", &v1.Invoke{SessionId: "ses_v1_000_000_other", CallId: "keep"}); err != nil {
		t.Fatal(err)
	}
	if err := router.Dispatch(ctx, "user", id, &v1.Invoke{SessionId: deletionSessionID, CallId: "late"}, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	if in.HasBox("user", id) {
		t.Fatal("late dispatch left the deleted Session's sandbox Inbox")
	}
	if calls, version, err := in.Pending(ctx, "user", "device"); err != nil || len(calls) != 1 || calls[0].GetCallId() != "keep" || version != 3 {
		t.Fatalf("device Inbox = %v, version %d, %v", calls, version, err)
	}
	if queued, err := q.Contains(ctx, id); err != nil || queued {
		t.Fatalf("sandbox queue contains late dispatch: %v, %v", queued, err)
	}
}

func TestStepWithdrawsInboxWhenEnsureFindsEndedSession(t *testing.T) {
	for _, state := range []string{"deleted", "closed"} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1000, 0))
			id := sandbox.NodeID(deletionSessionID)
			store := &session.Store{Log: memlog.New(), Clock: clk, IDs: ids.Sequential("e")}
			if err := store.Commit(ctx, &session.State{SessionID: deletionSessionID}, &v1.Event{Payload: &v1.Event_SessionCreated{
				SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "user", Agent: &v1.AgentRef{Name: "a", Version: "1"}},
			}}); err != nil {
				t.Fatal(err)
			}
			in, index := node.NewMemInbox(), lifecycle.NewMemIndex()
			hub := &node.Hub{Store: store, Inbox: in, Deletions: lifecycle.NewMemDeletions()}
			c := &sandbox.Controller{ID: "c", Clock: clk, Hub: hub, Queue: memqueue.New(clk), Activity: sandbox.NewMemActivity(),
				Lifecycle: &lifecycle.Guard{Index: index}}
			if err := index.Put(ctx, &lifecycle.Session{ID: deletionSessionID, EndUser: "user", BusinessLine: "bl"}); err != nil {
				t.Fatal(err)
			}
			p := archivingProvider{Fake: sandbox.NewFake(), blobs: artifact.NewMemBlobs()}
			p.ensure = func(ctx context.Context, id string) error {
				if err := p.Fake.Ensure(ctx, id); err != nil {
					return err
				}
				if state == "closed" {
					return index.MarkClosed(ctx, "user", deletionSessionID, clk.Now())
				}
				markWorkspaceDeleted(t, ctx, c)
				return nil
			}
			c.Provider = p
			for _, call := range []string{"first", "second"} {
				if err := in.Put(ctx, "user", id, &v1.Invoke{SessionId: deletionSessionID, CallId: call}); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Queue.Enqueue(ctx, id, workqueue.Class{}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Step(ctx); err != nil {
				t.Fatal(err)
			}
			if state == "deleted" {
				if in.HasBox("user", id) {
					t.Fatal("deleted Session retained its sandbox Inbox")
				}
			} else if calls, version, err := in.Pending(ctx, "user", id); err != nil || len(calls) != 1 || calls[0].GetCallId() != "second" || version != 3 {
				t.Fatalf("closed Session Inbox = %v, version %d, %v", calls, version, err)
			}
		})
	}
}

type archivingProvider struct {
	*sandbox.Fake
	blobs   artifact.BlobStore
	ensure  func(context.Context, string) error
	stop    func(context.Context, string) error
	destroy func(context.Context, string) error
}

func (p archivingProvider) Ensure(ctx context.Context, id string) error {
	if p.ensure != nil {
		return p.ensure(ctx, id)
	}
	return p.Fake.Ensure(ctx, id)
}

func (p archivingProvider) Stop(ctx context.Context, id string) error { return p.stop(ctx, id) }

func (p archivingProvider) Destroy(ctx context.Context, id string) error {
	if p.destroy != nil {
		return p.destroy(ctx, id)
	}
	return errors.Join(p.Fake.Destroy(ctx, id), p.blobs.Delete(ctx, id))
}

var errPutResponseLost = errors.New("archive PUT response lost")

type lostPutResponse struct{ artifact.BlobStore }

func (b lostPutResponse) Put(ctx context.Context, key string, r io.Reader) error {
	if err := b.BlobStore.Put(ctx, key, r); err != nil {
		return err
	}
	return errPutResponseLost
}

func deleteWorkspace(t *testing.T, ctx context.Context, c *sandbox.Controller) {
	t.Helper()
	markWorkspaceDeleted(t, ctx, c)
	w := sandbox.Workspaces{Queue: c.Queue, Provider: c.Provider, Activity: c.Activity}
	if err := w.DeleteSession(ctx, deletionSessionID); err != nil {
		t.Fatal(err)
	}
}

func markWorkspaceDeleted(t *testing.T, ctx context.Context, c *sandbox.Controller) {
	t.Helper()
	if _, err := c.Hub.Deletions.Mark(ctx, &lifecycle.Tombstone{
		SessionID: deletionSessionID, BusinessLine: "bl", Reason: "end_user", RequestedAt: c.Clock.Now(),
	}); err != nil {
		t.Fatal(err)
	}
}

func TestReapWithdrawsArchiveAfterSessionDeletion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		putErr error
	}{
		{name: "stop_succeeded"},
		{name: "put_response_lost", putErr: errPutResponseLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1000, 0))
			id := sandbox.NodeID(deletionSessionID)
			activity := sandbox.NewMemActivity()
			c := &sandbox.Controller{Clock: clk, IdleTTL: time.Minute, Activity: activity, Queue: memqueue.New(clk),
				Hub: &node.Hub{Deletions: lifecycle.NewMemDeletions()}}
			p := archivingProvider{Fake: sandbox.NewFake(), blobs: artifact.NewMemBlobs()}
			if tc.putErr != nil {
				p.blobs = lostPutResponse{p.blobs}
			}
			other := sandbox.NodeID(deletionSessionID + "_other")
			p.stop = func(ctx context.Context, id string) error {
				if id == other {
					return p.Fake.Stop(ctx, id)
				}
				// 模拟打包完成但尚未发布，Janitor 先执行销毁，随后对象才落盘。
				deleteWorkspace(t, ctx, c)
				return p.blobs.Put(ctx, id, strings.NewReader("archive"))
			}
			c.Provider = p
			for _, box := range []string{id, other} {
				if err := p.Ensure(ctx, box); err != nil {
					t.Fatal(err)
				}
				if err := activity.Touch(ctx, box, clk.Now()); err != nil {
					t.Fatal(err)
				}
			}
			clk.Advance(2 * time.Minute)
			if err := c.Reap(ctx); err != nil {
				t.Errorf("Reap = %v", err)
			}
			assertSandboxDeleted(t, ctx, id, p, activity)
			if p.Running(other) || !p.Exists(other) {
				t.Error("next sandbox was not stopped with its workspace retained")
			}
		})
	}
}

func TestStepWithdrawsWorkspaceAfterSessionDeletion(t *testing.T) {
	for _, stage := range []string{"execution_completed", "inbox_withdrawn", "ensure_error", "ledger_error"} {
		t.Run(stage, func(t *testing.T) { checkStepDeletion(t, stage) })
	}
}

func checkStepDeletion(t *testing.T, stage string) {
	t.Helper()
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1000, 0))
	id := sandbox.NodeID(deletionSessionID)
	store := &session.Store{Log: memlog.New(), Clock: clk, IDs: ids.Sequential("e")}
	if err := store.Commit(ctx, &session.State{SessionID: deletionSessionID}, &v1.Event{Payload: &v1.Event_SessionCreated{
		SessionCreated: &v1.SessionCreated{BusinessLine: "bl", EndUser: "user", Agent: &v1.AgentRef{Name: "a", Version: "1"}},
	}}); err != nil {
		t.Fatal(err)
	}
	hub := &node.Hub{Store: store, Inbox: node.NewMemInbox(), Deletions: lifecycle.NewMemDeletions(), Results: traceResultWriter{}}
	activity := sandbox.NewMemActivity()
	ledger := sandbox.NewMemLedger()
	p := archivingProvider{Fake: sandbox.NewFake(), blobs: artifact.NewMemBlobs()}
	c := &sandbox.Controller{ID: "c", Clock: clk, Hub: hub, Queue: memqueue.New(clk), Provider: p, Activity: activity, Ledger: ledger}
	recreateAfterDeletion := func(ctx context.Context, id string) {
		deleteWorkspace(t, ctx, c)
		// 模拟销毁时已经在途的归档与恢复，验证撤回不依赖仍在运行的 Janitor。
		if err := p.blobs.Put(ctx, id, strings.NewReader("archive")); err != nil {
			t.Fatal(err)
		}
		if err := p.Fake.Ensure(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := activity.Touch(ctx, id, clk.Now()); err != nil {
			t.Fatal(err)
		}
	}
	var wantErr error
	switch stage {
	case "ensure_error":
		wantErr = errors.New("ensure response lost")
		p.ensure = func(ctx context.Context, id string) error {
			recreateAfterDeletion(ctx, id)
			return wantErr
		}
		c.Provider = p
	case "ledger_error":
		wantErr = errors.New("ledger response lost")
		c.Ledger = ledgerPutError{Ledger: ledger, putError: func() error {
			recreateAfterDeletion(ctx, id)
			return wantErr
		}}
	default:
		p.ExecFunc = func(execCtx context.Context, id string, _ sandbox.ExecRequest) (*sandbox.ExecResult, error) {
			if stage == "inbox_withdrawn" {
				markWorkspaceDeleted(t, ctx, c)
				if err := hub.Inbox.RemoveSession(ctx, "user", deletionSessionID); err != nil {
					t.Fatal(err)
				}
				select {
				case <-execCtx.Done():
				case <-time.After(5 * time.Second):
					t.Fatal("Inbox removal did not cancel the running invocation")
				}
				recreateAfterDeletion(ctx, id)
				// Janitor 清过账本，但取消前发出的 started 写入仍可能晚于清扫提交。
				if err := ledger.Forget(deletionSessionID); err != nil {
					t.Fatal(err)
				}
				if err := ledger.Put(deletionSessionID, "call_1", &nodesdk.Record{
					State: nodesdk.StateStarted, SessionID: deletionSessionID,
				}); err != nil {
					t.Fatal(err)
				}
				return nil, execCtx.Err()
			}
			recreateAfterDeletion(ctx, id)
			return &sandbox.ExecResult{}, nil
		}
	}
	router := &sandbox.Router{Hub: hub, Queue: c.Queue}
	if err := router.Dispatch(ctx, "user", id, &v1.Invoke{SessionId: deletionSessionID, RunId: "run_1", CallId: "call_1",
		Capability: "run_python", ArgumentsJson: `{"code":"print(1)"}`}, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Step(ctx); !errors.Is(err, wantErr) {
		t.Errorf("Step = %v, want %v", err, wantErr)
	}
	assertSandboxDeleted(t, ctx, id, p, activity)
	if has, err := ledger.HasSession(deletionSessionID); err != nil || has {
		t.Errorf("ledger HasSession = %v, %v", has, err)
	}
}

type ledgerPutError struct {
	sandbox.Ledger
	putError func() error
}

func (l ledgerPutError) Put(sessionID, callID string, record *nodesdk.Record) error {
	if err := l.Ledger.Put(sessionID, callID, record); err != nil {
		return err
	}
	return l.putError()
}

type deletionGetHook struct {
	lifecycle.Deletions
	get func(context.Context) error
}

func (d deletionGetHook) Get(ctx context.Context, id string) (*lifecycle.Tombstone, error) {
	if err := d.get(ctx); err != nil {
		return nil, err
	}
	return d.Deletions.Get(ctx, id)
}

func TestReapRetriesFailedDeletionRecheck(t *testing.T) {
	for _, stage := range []string{"query_timeout", "destroy_timeout"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { checkReapRetry(t, stage) })
		})
	}
}

func checkReapRetry(t *testing.T, stage string) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clk := clock.NewFake(time.Unix(1000, 0))
	id := sandbox.NodeID(deletionSessionID)
	other := sandbox.NodeID(deletionSessionID + "_other")
	activity := sandbox.NewMemActivity()
	fail := false
	stall := func(ctx context.Context) error {
		if _, ok := ctx.Deadline(); !ok {
			return errors.New("recheck has no deadline")
		}
		<-ctx.Done()
		return ctx.Err()
	}
	d := deletionGetHook{Deletions: lifecycle.NewMemDeletions(), get: func(ctx context.Context) error {
		if fail && stage == "query_timeout" {
			return stall(ctx)
		}
		return nil
	}}
	c := &sandbox.Controller{Clock: clk, IdleTTL: time.Minute, Activity: activity, Queue: memqueue.New(clk),
		Hub: &node.Hub{Deletions: d}}
	p := archivingProvider{Fake: sandbox.NewFake(), blobs: artifact.NewMemBlobs()}
	destroy := p.Destroy
	p.destroy = func(ctx context.Context, id string) error {
		if fail && stage == "destroy_timeout" {
			return stall(ctx)
		}
		return destroy(ctx, id)
	}
	stops := 0
	p.stop = func(ctx context.Context, id string) error {
		if id == other {
			return p.Fake.Stop(ctx, id)
		}
		stops++
		deleteWorkspace(t, ctx, c)
		fail = true
		cancel()
		return p.blobs.Put(ctx, id, strings.NewReader("archive"))
	}
	c.Provider = p
	if err := activity.Touch(ctx, id, clk.Now()); err != nil {
		t.Fatal(err)
	}
	if err := p.Fake.Ensure(ctx, other); err != nil {
		t.Fatal(err)
	}
	if err := activity.Touch(ctx, other, clk.Now()); err != nil {
		t.Fatal(err)
	}
	clk.Advance(2 * time.Minute)
	if err := c.Reap(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("first Reap = %v, want DeadlineExceeded", err)
	}
	if has, err := activity.Contains(t.Context(), id); err != nil || !has {
		t.Errorf("retry activity Contains = %v, %v", has, err)
	}
	if !p.Running(other) {
		t.Error("Reap stopped another sandbox after cancellation")
	}
	fail = false
	clk.Advance(2 * time.Minute)
	if err := c.Reap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if stops != 1 {
		t.Errorf("Stop called %d times for deleted session", stops)
	}
	if p.Running(other) || !p.Exists(other) {
		t.Error("unprocessed sandbox was not reclaimed on the next cycle")
	}
	assertSandboxDeleted(t, t.Context(), id, p, activity)
}

type touchHook struct {
	*sandbox.MemActivity
	beforeTouch func() error
}

func (a *touchHook) Touch(ctx context.Context, id string, at time.Time) error {
	var err error
	if a.beforeTouch != nil {
		err = a.beforeTouch()
	}
	return errors.Join(a.MemActivity.Touch(ctx, id, at), err)
}

func TestReapOversizeDoesNotReviveDeletedSession(t *testing.T) {
	for _, name := range []string{"during_stop", "during_touch", "during_touch_with_error"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			clk := clock.NewFake(time.Unix(1000, 0))
			id := sandbox.NodeID(deletionSessionID)
			activity := &touchHook{MemActivity: sandbox.NewMemActivity()}
			c := &sandbox.Controller{Clock: clk, IdleTTL: time.Minute, Activity: activity, Queue: memqueue.New(clk),
				Hub: &node.Hub{Deletions: lifecycle.NewMemDeletions()}}
			p := archivingProvider{Fake: sandbox.NewFake(), blobs: artifact.NewMemBlobs()}
			other := sandbox.NodeID(deletionSessionID + "_other")
			p.stop = func(ctx context.Context, id string) error {
				if id == other {
					return p.Fake.Stop(ctx, id)
				}
				if name == "during_stop" {
					deleteWorkspace(t, ctx, c)
				}
				return sandbox.ErrWorkspaceTooLarge
			}
			c.Provider = p
			for _, box := range []string{id, other} {
				if err := p.Ensure(ctx, box); err != nil {
					t.Fatal(err)
				}
				if err := activity.Touch(ctx, box, clk.Now()); err != nil {
					t.Fatal(err)
				}
			}
			activity.beforeTouch = func() error {
				if name == "during_stop" {
					t.Error("Touch called after Session deletion")
					return nil
				}
				deleteWorkspace(t, ctx, c)
				if name == "during_touch_with_error" {
					return errors.New("activity Touch response lost")
				}
				return nil
			}
			clk.Advance(2 * time.Minute)
			if err := c.Reap(ctx); err != nil {
				t.Fatal(err)
			}
			assertSandboxDeleted(t, ctx, id, p, activity.MemActivity)
			if p.Running(other) || !p.Exists(other) {
				t.Error("next sandbox was not stopped with its workspace retained")
			}
		})
	}
}

func assertSandboxDeleted(t *testing.T, ctx context.Context, id string, p archivingProvider, activity *sandbox.MemActivity) {
	t.Helper()
	if p.Running(id) || p.Exists(id) {
		t.Error("sandbox or workspace still exists")
	}
	if r, err := p.blobs.Get(ctx, id); !errors.Is(err, artifact.ErrNotFound) {
		if r != nil {
			r.Close()
		}
		t.Errorf("archive Get = %v, want ErrNotFound", err)
	}
	if has, err := activity.Contains(ctx, id); err != nil || has {
		t.Errorf("activity Contains = %v, %v", has, err)
	}
}
