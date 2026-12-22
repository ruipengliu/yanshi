package app_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/agent/agentdef"
	"yanshi/internal/app"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/capability"
	"yanshi/internal/channel"
	"yanshi/internal/clock"
	"yanshi/internal/extloop"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/live"
	"yanshi/internal/model"
	"yanshi/internal/node"
	"yanshi/internal/node/wsgateway"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

// 只替换外部决策器和接收方。Worker 未收到任何测试预置的执行、审批或唤醒事件。
func TestApprovalAcrossConnections(t *testing.T) {
	for _, pg := range []bool{false, true} {
		for _, approve := range []bool{false, true} {
			t.Run(fmt.Sprintf("pg=%t/approve=%t", pg, approve), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				clk := clock.NewFake(time.Unix(1700000000, 0))
				keys, err := auth.NewKernelKeyring(clk, time.Hour)
				executionMust(t, err)
				executionMust(t, keys.GenerateKey(auth.PurposeApprovalProof, "biz", "approval"))
				executionMust(t, keys.GenerateKey(auth.PurposeStepToken, "biz", "step"))
				agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "assistant", Version: "1", Loop: &agentdef.LoopRef{Server: "main"}, Capabilities: []string{"transfer"}, Context: agentdef.Context{Scope: agentdef.ScopeRun}})
				executionMust(t, err)
				var calls atomic.Int32
				receiver := capability.Func{S: capability.Spec{Name: "transfer", ApprovalParams: []string{"amount"}, ApprovalRecipient: "bank", Risk: v1.Risk_RISK_HIGH}, Fn: func(context.Context, capability.Invocation) ([]*v1.ContentBlock, error) {
					calls.Add(1)
					return model.TextBlocks("ok"), nil
				}}
				mux := v2DecideMux(func(_ context.Context, r *v1.DecideRequest) (*v1.Proposal, error) {
					p := &v1.Proposal{ProposalId: fmt.Sprintf("p%d", r.StateRev), ExecId: r.ExecId, ExecEpoch: r.ExecEpoch, ExpectedStateRev: r.StateRev, ConsumedSeq: r.FactsThrough, Barrier: v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS, Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE}}
					if r.StateRev == 0 {
						p.Control.Kind = v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS
						p.Intents = []*v1.EffectIntent{makeBoundIntent(t, "transfer", v1.EffectKind_EFFECT_KIND_CAPABILITY, "transfer", r.Capabilities[0].CapabilityVersion, "bank", "account", map[string]string{"amount": "100", "private": "omit-this"})}
					}
					return p, nil
				})
				hc := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					w := httptest.NewRecorder()
					mux.ServeHTTP(w, r)
					return w.Result(), nil
				})}
				loops := extloop.NewRegistry([]extloop.Server{{Name: "main", BusinessLine: "biz", Protocol: extloop.ProtocolV2, URL: "http://approval.test"}}, hc)
				stores := app.Memory(clk)
				if pg {
					pool, n := pgtest.FreshDatabase(t)
					stores = app.Postgres(pool, n, clk)
				}
				bus := live.NewMemBus()
				core := app.NewCore(stores, app.Options{Clock: clk, IDs: ids.Sequential, Agents: agents, Loops: loops, KernelKeys: keys, Blobs: artifact.NewMemBlobs(), Local: []capability.Capability{receiver}, Live: bus, NodeAuth: node.TokenAuth{Verifier: approvalUser{}}})
				feeds := core.FeedSource().Hub
				routes := http.NewServeMux()
				routes.Handle("/v1/connect", &wsgateway.Gateway{Hub: core.Hub, Channel: &channel.Handler{Service: core.Service, Live: bus, Feeds: feeds}})
				routes.Handle("/", (&httpapi.Server{Service: core.Service, Auth: approvalUser{}, Live: bus, Feeds: feeds}).Handler())
				srv := httptest.NewServer(routes)
				defer srv.Close()
				sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", Agent: "assistant"})
				executionMust(t, err)
				sub, err := core.Service.Submit(ctx, sid, model.TextBlocks("send"))
				executionMust(t, err)
				worker := runtime.New(core.WorkerConfig("a", workqueue.Pool{}, nil))
				for range 12 {
					did, err := worker.Step(ctx)
					executionMust(t, err)
					if !did {
						break
					}
				}
				ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/connect", nil)
				executionMust(t, err)
				defer ws.CloseNow()
				send := func(m *v1.NodeMessage) {
					data, err := proto.Marshal(m)
					executionMust(t, err)
					executionMust(t, ws.Write(ctx, websocket.MessageBinary, data))
				}
				read := func() *v1.GatewayMessage {
					_, data, err := ws.Read(ctx)
					executionMust(t, err)
					m := new(v1.GatewayMessage)
					executionMust(t, proto.Unmarshal(data, m))
					return m
				}
				send(&v1.NodeMessage{Msg: &v1.NodeMessage_Hello{Hello: &v1.Hello{NodeId: "phone", Token: "test", ClientOnly: true}}})
				if read().GetWelcome() == nil {
					t.Fatal("missing welcome")
				}
				send(&v1.NodeMessage{Msg: &v1.NodeMessage_Subscribe{Subscribe: &v1.Subscribe{SessionId: sid}}})
				var pending *v1.ApprovalRequested
				for pending == nil {
					pending = read().GetEvent().GetApprovalRequested()
				}
				checkHTTP := func(want bool) {
					req := httptest.NewRequest("GET", "/v1/sessions/"+sid, nil)
					req.Header.Set("Authorization", "Bearer test")
					w := httptest.NewRecorder()
					routes.ServeHTTP(w, req)
					if w.Code != 200 || strings.Contains(w.Body.String(), pending.CallId) != want {
						t.Fatal("pending list mismatch", w.Code)
					}
				}
				checkHTTP(true)
				var manifest struct {
					Recipient, Resource, Version string
					Params                       map[string]string
					Deadline                     time.Time
				}
				executionMust(t, json.Unmarshal([]byte(pending.Summary), &manifest))
				if manifest.Recipient != "bank" || manifest.Resource != "account" || manifest.Version == "" ||
					!manifest.Deadline.Equal(pending.Deadline.AsTime()) || len(manifest.Params) != 1 || manifest.Params["amount"] != "100" ||
					strings.Contains(pending.Summary, "omit-this") || calls.Load() != 0 {
					t.Fatal("invalid pending command")
				}
				send(&v1.NodeMessage{Msg: &v1.NodeMessage_Request{Request: &v1.ClientRequest{RequestId: "decision", Op: &v1.ClientRequest_Decide{Decide: &v1.DecideApproval{SessionId: sid, CallId: pending.CallId, Approve: approve}}}}})
				var replied, decided bool
				for !replied || !decided {
					m := read()
					if r := m.GetResponse(); r != nil {
						if r.GetError() != nil || r.RequestId != "decision" {
							t.Fatal("decision rejected")
						}
						replied = true
					}
					if a := m.GetEvent().GetApprovalDecided(); a != nil {
						if a.CallId != pending.CallId || a.Approved != approve || a.By != "end_user:user" {
							t.Fatal("decision mismatch")
						}
						decided = true
					}
				}
				checkHTTP(false)
				worker = runtime.New(core.WorkerConfig("b", workqueue.Pool{}, nil))
				runWorkerSteps(t, worker, 16, func() bool {
					st, err := core.Service.Load(ctx, sid)
					executionMust(t, err)
					return st.Run(sub.RunID).Status == session.RunCompleted
				})
				if approve && calls.Load() != 1 || !approve && calls.Load() != 0 {
					t.Fatal("wrong number of deliveries", calls.Load())
				}
				for read().GetEvent().GetRunCompleted() == nil {
				}
			})
		}
	}
}
