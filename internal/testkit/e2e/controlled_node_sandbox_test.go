package e2e

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/sdk/go/adapter"
	"github.com/ruipengliu/yanshi/sdk/nodesdk"
)

// 使用内存 HTTP 传输，逐步推进 Worker，能在回执上传前精确断开 WS。
func controlledKernel(t *testing.T) (*wiring.Kernel, *httptest.Server) {
	t.Helper()
	clk := clock.NewFake(time.Now())
	st := wiring.Memory(clk)
	dec := newScriptedV2Decider(st.Log, nil)
	k := wiring.New(st, wiring.Options{
		Clock: clk, Targets: e2eTargets(t), Blobs: artifact.NewMemBlobs(), HTTPClient: &http.Client{Transport: dec},
		Security: wiring.SecurityOptions{
			KernelKeys: deploymentKeys(clk), Auth: verifier, NodeAuth: node.TokenAuth{Verifier: verifier},
			OutboxTokens: testOutboxCodec(t), SessionKeySecret: []byte("yanshi-e2e-session-key-secret-v1"),
		},
		Limits: wiring.LimitOptions{SandboxTools: true, DefaultTimeout: time.Minute},
	})
	dec.kernel = k
	srv := httptest.NewTestServer(t, gateway.New(k, gateway.Options{}).Handler())
	srv.Client()
	return k, srv
}

func controlledProposal(t *testing.T, k *wiring.Kernel, text string) (effect.Key, *runtime.Worker, error) {
	t.Helper()
	ctx := t.Context()
	sid, err := k.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := k.Service.Submit(ctx, sid, model.TextBlocks(text)); err != nil {
		t.Fatal(err)
	}
	w := runtime.New(k.WorkerConfig("worker", workqueue.Pool{}, nil))
	for range 10 {
		_, stepErr := w.Step(ctx)
		st, err := k.Service.Load(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		for id := range st.EffectStates.All {
			return effect.Key{SessionID: sid, EffectID: id}, w, stepErr
		}
		if stepErr != nil {
			t.Fatal(stepErr)
		}
	}
	t.Fatal("worker did not propose effect")
	return effect.Key{}, nil, nil
}

type nodeCheck struct {
	t      *testing.T
	conn   *websocket.Conn
	checks int
}

func (c *nodeCheck) CheckExecution(ctx context.Context, req *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
	c.checks++
	writeTraceNode(ctx, c.t, c.conn, &v2.NodeMessage{Msg: &v2.NodeMessage_ExecutionCheck{ExecutionCheck: req}})
	return readTraceNode(ctx, c.t, c.conn).GetExecutionChecked(), nil
}

func TestControlledNode(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		approve, modern, retire bool
	}{
		{"denied", false, true, false},
		{"legacy", true, false, false},
		{"missing-signer", true, true, true},
		{"approved", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			k, srv := controlledKernel(t)
			spec := &v2.CapabilitySpec{Name: "write_file", Risk: v2.Risk_RISK_HIGH}
			connect := func() *websocket.Conn {
				t.Helper()
				conn, _, err := websocket.Dial(ctx, "ws://gateway/v2/connect", &websocket.DialOptions{HTTPClient: srv.Client()})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = conn.CloseNow() })
				tok, err := userToken(ctx)
				if err != nil {
					t.Fatal(err)
				}
				hello := &v2.Hello{NodeId: "node-1", Label: "MacBook", Kind: "desktop", Token: tok, Capabilities: []*v2.CapabilitySpec{spec}}
				if tc.modern {
					hello.DispatchFeatures = &v2.DispatchFeatures{SupportedVersions: []uint32{1}, ApprovalProof: true, ExecutionProof: true, OnlineExecutionCheck: true}
				}
				writeTraceNode(ctx, t, conn, &v2.NodeMessage{Msg: &v2.NodeMessage_Hello{Hello: hello}})
				welcome := readTraceNode(ctx, t, conn).GetWelcome()
				if welcome == nil || (welcome.DispatchSelection.GetVersion() == 1) != tc.modern {
					t.Fatal("wrong negotiation")
				}
				return conn
			}
			conn := connect()
			key, w, err := controlledProposal(t, k, "call macbook__write_file")
			if err != nil {
				t.Fatal(err)
			}
			if err := k.Service.Decide(ctx, key.SessionID, key.EffectID, tc.approve, "u"); err != nil {
				t.Fatal(err)
			}
			if tc.retire {
				if err := k.Service.KernelKeys.RetireKey(auth.PurposeExecutionProof, "bl", "bl-exec"); err != nil {
					t.Fatal(err)
				}
			}
			_, err = w.Step(ctx)
			if !tc.modern || !tc.approve || tc.retire {
				if tc.approve && !errors.Is(err, service.ErrExecutionConfiguration) {
					t.Fatalf("unsafe dispatch: %v", err)
				}
				if !tc.approve && err != nil {
					t.Fatal(err)
				}
				items, _, err := k.Stores.Inbox.PendingItems(ctx, "u", "node-1")
				if err != nil || len(items) != 0 {
					t.Fatal("unexpected invocation", len(items), err)
				}
				row, err := k.Stores.Effects.Get(ctx, key)
				if err != nil || row.ConsumedDeliveryNo != 0 || (!tc.approve && row.DeliveryNo != 0) {
					t.Fatal("unexpected delivery", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			call := readTraceNode(ctx, t, conn).GetControlledInvoke()
			if call.GetDispatch().GetAuthorization().GetApproved() == nil {
				t.Fatal("missing controlled approval")
			}
			var writes int
			ledger := nodesdk.NewMemLedger()
			check := &nodeCheck{t: t, conn: conn}
			newExec := func() *nodesdk.Executor {
				e := nodesdk.NewExecutor(ledger, nodesdk.Capability{Spec: spec, Handler: func(context.Context, string) ([]*v2.ContentBlock, error) {
					writes++
					return model.TextBlocks("written"), nil
				}})
				cfg := (&env{srv: srv}).controlledNode("node-1")
				cfg.Checker = check
				e.SetControlled(*cfg)
				return e
			}
			exec := newExec()
			for _, name := range []string{"tamper", "expired", "skip-approval"} {
				bad := proto.CloneOf(call)
				switch name {
				case "tamper":
					bad.Dispatch.Command.GetJson().ParamsJson = []byte(`{"path":"other"}`)
				case "expired":
					exec.Now = func() time.Time { return time.Now().Add(2 * time.Minute) }
				case "skip-approval":
					bad.Dispatch.Authorization.Approval = &v2.Authorization_Exempt{Exempt: &v2.ExemptExecution{}}
				}
				if res, err := exec.ExecuteControlled(ctx, bad); !errors.Is(err, nodesdk.ErrControlledRejected) || res != nil || writes != 0 || check.checks != 0 {
					t.Fatal(name, err, writes, check.checks)
				}
				exec.Now = nil
			}
			res, err := exec.ExecuteControlled(ctx, call)
			if err != nil || writes != 1 || check.checks != 1 || res.GetDispatchBinding().GetExecutionJti() == "" {
				t.Fatal("execution", err, writes, check.checks)
			}
			_ = conn.CloseNow()
			conn = connect()
			again := readTraceNode(ctx, t, conn).GetControlledInvoke()
			if !proto.Equal(again, call) {
				t.Fatal("changed pending command")
			}
			replay, err := newExec().ExecuteControlled(ctx, again)
			if err != nil || !proto.Equal(replay, res) || writes != 1 || check.checks != 1 {
				t.Fatal("receipt replay", err, writes, check.checks)
			}
			writeTraceNode(ctx, t, conn, &v2.NodeMessage{Msg: &v2.NodeMessage_Result{Result: replay}})
			if readTraceNode(ctx, t, conn).GetResultAck().GetCallId() != call.CallId {
				t.Fatal("missing ack")
			}
			row, err := k.Stores.Effects.Get(ctx, key)
			if err != nil || row.OutcomeKnowledge != effect.Succeeded || row.ConsumedDeliveryNo != 1 || row.ExecutionProofID != res.DispatchBinding.ExecutionJti {
				t.Fatal("receipt not committed", err)
			}
		})
	}
}

func TestControlledSandbox(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	k, _ := controlledKernel(t)
	key, _, err := controlledProposal(t, k, `call sandbox__exec {"command":"echo ok"}`)
	if err != nil {
		t.Fatal(err)
	}
	id := sandbox.NodeID(key.SessionID)
	items, _, err := k.Stores.Inbox.PendingItems(ctx, "u", id)
	if err != nil || len(items) != 1 || items[0].GetControlledInvoke() == nil {
		t.Fatal("missing controlled call", err)
	}
	ci := items[0].GetControlledInvoke()
	var calls atomic.Int32
	provider := sandbox.NewFake()
	provider.ExecFunc = func(ctx context.Context, id string, req sandbox.ExecRequest) (*sandbox.ExecResult, error) {
		calls.Add(1)
		rec, err := k.Stores.Ledger.Get(key.SessionID, sandbox.CallID(ctx))
		if err != nil || rec.State != nodesdk.StateStarted || rec.ExecutionJTI == "" {
			t.Error("started not durable", err)
		}
		return &sandbox.ExecResult{Stdout: []byte("ok")}, nil
	}
	a, b := k.ControllerConfig("a", provider, nil), k.ControllerConfig("b", provider, nil)
	if _, ok := a.Verifier.(*adapter.StaticVerifier); !ok || !a.RequireControlled {
		t.Fatal("missing public verifier")
	}
	// 独立队列模拟租约交接。注入复核答复重复交付，确保两个控制器都到达本地 CAS。
	b.Queue = memqueue.New(clock.Real{})
	if err := b.Queue.Enqueue(ctx, id, workqueue.Class{}); err != nil {
		t.Fatal(err)
	}
	check := a.CheckExecution
	var once sync.Once
	var response *v2.ExecutionCheckResponse
	var checkErr error
	var checked atomic.Int32
	ready := make(chan struct{})
	both := func(ctx context.Context, r *v2.ExecutionCheckRequest) (*v2.ExecutionCheckResponse, error) {
		once.Do(func() { response, checkErr = check(ctx, r) })
		if checked.Add(1) == 2 {
			close(ready)
		}
		select {
		case <-ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if checkErr != nil {
			return nil, checkErr
		}
		resp := proto.CloneOf(response)
		resp.RequestId = r.RequestId
		return resp, nil
	}
	a.CheckExecution, b.CheckExecution = both, both
	results := make(chan error, 2)
	for _, c := range []*sandbox.Controller{a, b} {
		go func() { _, err := c.Step(ctx); results <- err }()
	}
	for range 2 {
		if err := <-results; err != nil && !errors.Is(err, nodesdk.ErrControlledRejected) {
			t.Fatal(err)
		}
	}
	rec, err := k.Stores.Ledger.Get(key.SessionID, ci.CallId)
	if err != nil || checked.Load() != 2 || calls.Load() != 1 || rec.State != nodesdk.StateDone || rec.Result.GetDispatchBinding().GetExecutionJti() == "" {
		t.Fatal("sandbox execution", calls.Load(), checked.Load(), err)
	}
	row, err := k.Stores.Effects.Get(ctx, key)
	if err != nil || row.OutcomeKnowledge != effect.Succeeded || row.ConsumedDeliveryNo != 1 || row.ExecutionProofID != rec.ExecutionJTI {
		t.Fatal("sandbox receipt not committed", err)
	}
}

func TestControlledRetry(t *testing.T) {
	for _, kind := range []string{effect.NodeAdapterID, effect.SandboxAdapterID} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			k, _ := controlledKernel(t)
			// 只有受信策略能指定 KEYED_RETRY，设备的幂等声明本身不扩大权限。
			resolve := k.Service.ResolveEffect
			k.Service.ResolveEffect = func(ctx context.Context, st *session.State, in *v2.EffectIntent) (service.EffectPolicy, error) {
				policy, err := resolve(ctx, st, in)
				if err == nil && policy.AdapterID == kind {
					policy.Capability.IdempotencyMode = v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY
					policy.Capability.IdempotencyWindowSeconds = 30
				}
				return policy, err
			}
			text := "call sandbox__read_file " + `{"path":"notes"}`
			if kind == effect.NodeAdapterID {
				text = "call macbook__read_file"
				token, err := userToken(ctx)
				if err != nil {
					t.Fatal(err)
				}
				_, err = k.Hub.Connect(ctx, &v2.Hello{Token: token, NodeId: "node-1", Label: "MacBook",
					Capabilities:     []*v2.CapabilitySpec{{Name: "read_file", Idempotent: true, Risk: v2.Risk_RISK_LOW}},
					DispatchFeatures: &v2.DispatchFeatures{SupportedVersions: []uint32{1}, ApprovalProof: true, ExecutionProof: true, OnlineExecutionCheck: true}})
				if err != nil {
					t.Fatal(err)
				}
			}
			key, _, err := controlledProposal(t, k, text)
			if err != nil {
				t.Fatal(err)
			}
			row, err := k.Stores.Effects.Get(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			pending := func() *v2.ControlledInvoke {
				t.Helper()
				items, _, err := k.Stores.Inbox.PendingItems(ctx, "u", row.Recipient)
				if err != nil || len(items) != 1 || items[0].GetControlledInvoke() == nil {
					t.Fatal("missing controlled delivery", err)
				}
				return items[0].GetControlledInvoke()
			}
			first := pending()
			k.Store.Clock.(*clock.Fake).Advance(6 * time.Second)
			if err := k.Reconciler(nil).Step(ctx, 1); err != nil {
				t.Fatal(err)
			}
			retry := pending()
			if first.CallId != retry.CallId || first.Dispatch.Request.DeliveryNo != 1 || retry.Dispatch.Request.DeliveryNo != 2 ||
				retry.Dispatch.Authorization.ExecutionProof == first.Dispatch.Authorization.ExecutionProof || !proto.Equal(retry.Dispatch.Command, first.Dispatch.Command) {
				t.Fatal("retry did not preserve command and renew delivery proof")
			}
		})
	}
}

func TestControlledLegacyReadOnly(t *testing.T) {
	for _, tc := range []struct {
		name     string
		readOnly *bool
	}{
		{"explicit", proto.Bool(true)}, {"omitted", nil}, {"writable", proto.Bool(false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			k, _ := controlledKernel(t)
			token, err := userToken(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_, err = k.Hub.Connect(ctx, &v2.Hello{Token: token, NodeId: "node-1", Label: "MacBook",
				Capabilities: []*v2.CapabilitySpec{{Name: "query", ReadOnly: tc.readOnly, Risk: v2.Risk_RISK_LOW}}})
			if err != nil {
				t.Fatal(err)
			}
			_, _, dispatchErr := controlledProposal(t, k, "call macbook__query")
			items, _, err := k.Stores.Inbox.PendingItems(ctx, "u", "node-1")
			if err != nil {
				t.Fatal(err)
			}
			if tc.readOnly != nil && *tc.readOnly {
				if dispatchErr != nil || len(items) != 1 || items[0].GetLegacyInvoke().GetCapability() != "query" {
					t.Fatal("read-only dispatch", dispatchErr)
				}
			} else if !errors.Is(dispatchErr, service.ErrExecutionConfiguration) || len(items) != 0 {
				t.Fatal("unsafe legacy dispatch", dispatchErr)
			}
		})
	}
}
