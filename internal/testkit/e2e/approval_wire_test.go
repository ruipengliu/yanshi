package e2e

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

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/capability"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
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
				targets, err := target.NewRegistry(&target.Target{
					BusinessLine: "biz", ID: "assistant", Version: "1",
					Decider:      target.DeciderEndpoint{URL: "http://approval.test", GuaranteeTier: decider.TierL0Mediated},
					Capabilities: []string{"transfer"},
				})
				executionMust(t, err)
				var calls atomic.Int32
				receiver := capability.Func{S: capability.Spec{Name: "transfer", ApprovalParams: []string{"amount"}, ApprovalRecipient: "bank", Risk: v2.Risk_RISK_HIGH}, Fn: func(context.Context, capability.Invocation) ([]*v2.ContentBlock, error) {
					calls.Add(1)
					return model.TextBlocks("ok"), nil
				}}
				mux := v2DecideMux(func(_ context.Context, r *v2.DecideRequest) (*v2.Proposal, error) {
					p := &v2.Proposal{ProposalId: fmt.Sprintf("p%d", r.StateRev), ExecId: r.ExecId, ExecEpoch: r.ExecEpoch, ExpectedStateRev: r.StateRev, ConsumedSeq: r.FactsThrough, Barrier: v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS, Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}
					if r.StateRev == 0 {
						p.Control.Kind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
						p.Intents = []*v2.EffectIntent{makeBoundIntent(t, "transfer", v2.EffectKind_EFFECT_KIND_CAPABILITY, "transfer", r.Capabilities[0].CapabilityVersion, "bank", "account", map[string]string{"amount": "100", "private": "omit-this"})}
					} else {
						p.Intents = []*v2.EffectIntent{makeOutputIntent(t, "done-out", "user", "done")}
					}
					return p, nil
				})
				hc := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					w := httptest.NewRecorder()
					mux.ServeHTTP(w, r)
					return w.Result(), nil
				})}
				stores := wiring.Memory(clk)
				if pg {
					pool, n := pgtest.FreshDatabase(t)
					stores = pgwiring.Postgres(pool, n, clk)
				}
				bus := live.NewMemBus()
				core := wiring.New(stores, wiring.Options{
					Clock: clk, IDs: ids.Sequential, Targets: targets, HTTPClient: hc, Blobs: artifact.NewMemBlobs(),
					Local:         []capability.Capability{receiver},
					Security:      wiring.SecurityOptions{KernelKeys: keys, Auth: approvalUser{}, NodeAuth: node.TokenAuth{Verifier: approvalUser{}}},
					Observability: wiring.ObservabilityOptions{Live: bus},
				})
				routes := gateway.New(core, gateway.Options{}).Handler()
				srv := httptest.NewServer(routes)
				defer srv.Close()
				sid, err := core.Service.Create(ctx, service.CreateRequest{BusinessLine: "biz", EndUser: "user", TargetID: "assistant"})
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
				ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/v2/connect", nil)
				executionMust(t, err)
				defer ws.CloseNow()
				send := func(m *v2.NodeMessage) {
					data, err := proto.Marshal(m)
					executionMust(t, err)
					executionMust(t, ws.Write(ctx, websocket.MessageBinary, data))
				}
				read := func() *v2.GatewayMessage {
					_, data, err := ws.Read(ctx)
					executionMust(t, err)
					m := new(v2.GatewayMessage)
					executionMust(t, proto.Unmarshal(data, m))
					return m
				}
				send(&v2.NodeMessage{Msg: &v2.NodeMessage_Hello{Hello: &v2.Hello{NodeId: "phone", Token: "test", ClientOnly: true}}})
				if read().GetWelcome() == nil {
					t.Fatal("missing welcome")
				}
				send(&v2.NodeMessage{Msg: &v2.NodeMessage_Subscribe{Subscribe: &v2.Subscribe{SessionId: sid}}})
				var pending *v2.ApprovalRequested
				for pending == nil {
					pending = read().GetEvent().GetApprovalRequested()
				}
				checkHTTP := func(want bool) {
					req := httptest.NewRequest("GET", "/v2/sessions/"+sid, nil)
					req.Header.Set("Authorization", "Bearer test")
					w := httptest.NewRecorder()
					routes.ServeHTTP(w, req)
					if w.Code != 200 || strings.Contains(w.Body.String(), pending.EffectId) != want {
						t.Fatal("pending list mismatch", w.Code, w.Body.String())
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
				send(&v2.NodeMessage{Msg: &v2.NodeMessage_Request{Request: &v2.ClientRequest{RequestId: "decision", Op: &v2.ClientRequest_Decide{Decide: &v2.DecideApproval{SessionId: sid, EffectId: pending.EffectId, Approve: approve}}}}})
				var replied, decided bool
				for !replied || !decided {
					m := read()
					if r := m.GetResponse(); r != nil {
						if r.GetError() != nil || r.RequestId != "decision" {
							t.Fatal("decision rejected", r)
						}
						replied = true
					}
					if a := m.GetEvent().GetApprovalDecided(); a != nil {
						if a.EffectId != pending.EffectId || a.Approved != approve || a.By != "end_user:user" {
							t.Fatal("decision mismatch", a)
						}
						decided = true
					}
				}
				checkHTTP(false)
				worker = runtime.New(core.WorkerConfig("b", workqueue.Pool{}, nil))
				runWorkerSteps(t, worker, 16, func() bool {
					st, err := core.Service.Load(ctx, sid)
					executionMust(t, err)
					ex := st.Executions.Get(sub.ExecID)
					return ex != nil && ex.Status == session.ExecutionDone && len(ex.PendingEffectIDs(st)) == 0
				})
				if approve && calls.Load() != 1 || !approve && calls.Load() != 0 {
					t.Fatal("wrong number of deliveries", calls.Load())
				}
				for read().GetEvent().GetOutputDelivered() == nil {
				}
			})
		}
	}
}
