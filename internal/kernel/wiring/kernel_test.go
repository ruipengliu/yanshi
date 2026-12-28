package wiring_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/decider"
	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/live"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/runtime"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
)

func TestExecutionLoopRejectsMissingVersion(t *testing.T) {
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "assistant", Version: "v2", Default: true,
		Decider: target.DeciderEndpoint{URL: "https://v2.invalid"},
	})
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clock.Real{}), wiring.Options{Targets: reg})
	loops := k.WorkerConfig("worker", workqueue.Pool{}, nil).ExecutionLoops
	if loop, ok, err := loops.ExecutionLoop("bl", "assistant", ""); loop != nil || ok || !errors.Is(err, target.ErrInvalid) {
		t.Fatalf("missing version: loop=%T ok=%t err=%v", loop, ok, err)
	}
}

// 只计算真正领到的工作，轮询空队列不计数。此测试在同一协程手动步进。
type countedSessionQueue struct {
	workqueue.Queue
	claims int
}

func (q *countedSessionQueue) Claim(ctx context.Context, holder string, ttl time.Duration, pool workqueue.Pool) (*workqueue.Lease, error) {
	l, err := q.Queue.Claim(ctx, holder, ttl, pool)
	if err == nil {
		q.claims++
	}
	return l, err
}

type deciderTransport struct{ handler http.Handler }

func (tr deciderTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	w := httptest.NewRecorder()
	tr.handler.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestExecutionLoopMandatoryValidator(t *testing.T) {
	profile := decider.StandardProfile(decider.TierL0Mediated)
	profile.Mandatory = []string{"custom.x"}
	reg, err := target.NewRegistry(&target.Target{
		BusinessLine: "bl", ID: "assistant", Version: "v2", Default: true,
		Decider:                target.DeciderEndpoint{URL: "https://v2.invalid"},
		RequiredMandatoryKinds: profile.Mandatory,
	})
	if err != nil {
		t.Fatal(err)
	}
	opts := wiring.Options{Targets: reg}
	k := wiring.New(wiring.Memory(clock.Real{}), opts)
	loops := k.WorkerConfig("worker", workqueue.Pool{}, nil).ExecutionLoops
	if loop, ok, err := loops.ExecutionLoop("bl", "assistant", "v2"); loop != nil || ok || !errors.Is(err, target.ErrInvalid) {
		t.Fatalf("missing validator: loop=%T ok=%t err=%v", loop, ok, err)
	}

	mux := http.NewServeMux()
	mux.Handle("/negotiate", profile.HTTPHandler())
	mux.HandleFunc("/decide", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", decider.ContentTypeNDJSON)
		_, _ = w.Write([]byte(`{"proposal":{"proposalId":"p","execId":"e","execEpoch":"1","barrier":"COMMIT_BARRIER_STATE_ONLY","control":{"kind":"EXECUTION_CONTROL_KIND_CONTINUE"},"mandatory":[{"kind":"custom.x","version":1}]}}`))
	})
	opts.HTTPClient = &http.Client{Transport: deciderTransport{mux}}
	opts.ExecutionMandatory = func(c *v2.MandatoryConstraint) bool {
		return c.GetKind() == "custom.x" && c.GetVersion() == 1 && len(c.GetValue()) == 0
	}
	k = wiring.New(wiring.Memory(clock.Real{}), opts)
	cfg := k.WorkerConfig("worker", workqueue.Pool{}, nil)
	loop, ok, err := cfg.ExecutionLoops.ExecutionLoop("bl", "assistant", "v2")
	if err != nil || !ok {
		t.Fatalf("configured validator: ok=%t err=%v", ok, err)
	}
	ctx := t.Context()
	sid, err := k.Service.Create(ctx, service.CreateRequest{BusinessLine: "bl", EndUser: "u", TargetID: "assistant"})
	if err != nil {
		t.Fatal(err)
	}
	st, err := k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	started := &v2.ExecutionStarted{ExecId: "e", ExecEpoch: 1, BizVersion: "v2"}
	if err := k.Store.Commit(ctx, st, &v2.Event{Payload: &v2.Event_ExecutionStarted{ExecutionStarted: started}}); err != nil {
		t.Fatal(err)
	}
	p, err := loop.Decide(ctx, &v2.DecideRequest{SessionId: sid, ExecId: "e", ExecEpoch: 1, BizVersion: "v2"})
	if err != nil {
		t.Fatal(err)
	}
	before := st.Seq
	result, write, err := cfg.ExecutionService.SubmitProposalWithState(ctx, st, p)
	events := write.Events()
	if err != nil || result.GetStatus() != v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED || len(events) == 0 || st.Seq != before+uint64(len(events)) || events[len(events)-1].GetSeq() != st.Seq {
		t.Fatalf("submit: result=%v, events=%d, seq=%d, error=%v", result.GetStatus(), len(events), st.Seq, err)
	}
	committed := st.Seq
	replay, write, err := cfg.ExecutionService.SubmitProposalWithState(ctx, st, p)
	events = write.Events()
	if err != nil || replay.GetStatus() != result.GetStatus() || write != nil || len(events) != 0 || st.Seq != committed {
		t.Fatalf("replay: result=%v, events=%d, seq=%d, error=%v", replay.GetStatus(), len(events), st.Seq, err)
	}
}

// TestPureKernelEndToEndRemoteDeciderStreamingAndGovernance 验证纯 L0 wiring.Kernel 在零 L2/L3 依赖下，
// 能完整驱动远端 v2 Decider（含 NDJSON DraftDelta 流式推送）、OutputDelivered 写前校验、
// 声明式 Consent 以及 EndUser 注销级联清除 Grant。
func TestPureKernelEndToEndRemoteDeciderStreamingAndGovernance(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))

	// 启动一个独立的远端业务 v2 Decider（支持 /negotiate 与 NDJSON 流式 /decide）。
	profile := decider.StandardProfile(decider.TierL0Mediated)
	mux := http.NewServeMux()
	mux.Handle("/negotiate", profile.HTTPHandler())
	mux.HandleFunc("/decide", func(w http.ResponseWriter, r *http.Request) {
		var req v2.DecideRequest
		dec := protojson.UnmarshalOptions{}
		buf := make([]byte, 0, 4096)
		tmp := make([]byte, 1024)
		for {
			n, err := r.Body.Read(tmp)
			buf = append(buf, tmp[:n]...)
			if err != nil {
				break
			}
		}
		if err := dec.Unmarshal(buf, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		params := []byte(`{"text":"Order #42 is shipped.","speech_text":"Order forty two is shipped."}`)
		sha, err := jcs.ParamsSHA256(params)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		prop := &v2.Proposal{
			ProposalId:       "prop_1",
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v2.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Intents: []*v2.EffectIntent{{
				IntentId:          "out_1",
				Kind:              v2.EffectKind_EFFECT_KIND_OUTPUT,
				CapabilityId:      "output",
				CapabilityVersion: "v1",
				Recipient:         "end_user",
				Resource:          "output://end_user/out_1",
				ParamsJson:        params,
				SafetyProjection: &v2.SafetyProjection{
					Recipient:     "end_user",
					PayloadSha256: sha,
					Texts:         []string{"Order #42 is shipped.", "Order forty two is shipped."},
				},
			}},
			Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE},
		}
		propJSON, err := protojson.Marshal(prop)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", decider.ContentTypeNDJSON)
		_, _ = w.Write([]byte(`{"delta":{"text":"Order #42 "}}` + "\n"))
		_, _ = w.Write([]byte(`{"delta":{"text":"is shipped."}}` + "\n"))
		_, _ = w.Write([]byte(`{"proposal":` + string(propJSON) + `}` + "\n"))
	})
	deciderSrv := httptest.NewServer(mux)
	defer deciderSrv.Close()

	targets, err := target.NewRegistry(&target.Target{
		BusinessLine: "commerce",
		ID:           "order_bot",
		Version:      "2",
		Default:      true,
		Decider: target.DeciderEndpoint{
			URL:       deciderSrv.URL,
			Streaming: true,
		},
		AllowedModels: []string{"mock/m1"},
	})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	bus := live.NewMemBus()
	stores := wiring.Memory(clk)
	k := wiring.New(stores, wiring.Options{
		Clock:      clk,
		IDs:        func(prefix string) ids.Generator { return ids.Sequential(prefix) },
		Targets:    targets,
		HTTPClient: deciderSrv.Client(),
		Blobs:      artifact.NewMemBlobs(),
		Security: wiring.SecurityOptions{
			NodeAuth: node.InsecureDevAuth{},
			ConsentEnabled: func(bl string, kind consent.Kind) bool {
				return bl == "commerce" && kind == "order_updates"
			},
			IdentityDomain: func(bl string) (string, bool) {
				if bl == "commerce" || bl == "logistics" {
					return "corp_id", true
				}
				return "", false
			},
		},
		Observability: wiring.ObservabilityOptions{
			Live: bus,
		},
	})

	// 1. 创建 Session 并订阅 live.Bus 以观测远端 Decider 的 NDJSON DraftDelta 推流。
	sid, err := k.Service.Create(ctx, service.CreateRequest{
		BusinessLine: "commerce",
		EndUser:      "u1",
		TargetID:     "order_bot",
	})
	if err != nil {
		t.Fatalf("Create session: %v", err)
	}
	sub, unsub := bus.Subscribe(sid)
	defer unsub()

	subRes, err := k.Service.Submit(ctx, sid, []*v2.ContentBlock{{
		Kind: &v2.ContentBlock_Text{Text: &v2.Text{Text: "Where is order 42?"}},
	}})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}

	// 2. 用纯 L0 Worker 步进推进执行直到完成。
	cfg := k.WorkerConfig("w1", workqueue.Pool{MinPriority: workqueue.Interactive}, nil)
	queue := &countedSessionQueue{Queue: cfg.Queue}
	cfg.Queue = queue
	w := runtime.New(cfg)
	idle := false
	for range 12 {
		worked, err := w.Step(ctx)
		if err != nil {
			t.Fatalf("Worker.Step: %v", err)
		}
		if !worked {
			idle = true
			break
		}
	}

	if !idle || queue.claims != 1 {
		t.Fatalf("single output: claims=%d idle=%v, want one claim followed by idle", queue.claims, idle)
	}

	st, err := k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	exec := st.Executions.Get(subRes.ExecID)
	if exec == nil || exec.Status != session.ExecutionDone {
		t.Fatalf("expected ExecutionDone, got %+v", exec)
	}

	// 3. 核对 live.Bus 收到了 Worker 分配 generation 的 NDJSON DraftDelta。
	var streamed strings.Builder
	var sawEnd bool
	for {
		select {
		case d := <-sub:
			if d.Generation == 0 {
				t.Fatalf("expected Worker-owned non-zero generation on live delta: %+v", d)
			}
			streamed.WriteString(d.Text)
			if d.End {
				sawEnd = true
			}
		default:
			goto doneDrain
		}
	}
doneDrain:
	if streamed.String() != "Order #42 is shipped." || !sawEnd {
		t.Fatalf("unexpected live stream: text=%q sawEnd=%v", streamed.String(), sawEnd)
	}

	// 4. 核对声明式 Consent（非业务硬编码常量）。
	if _, err := k.Service.PutConsent(ctx, "commerce", "u1", "order_updates"); err != nil {
		t.Fatalf("PutConsent custom kind failed: %v", err)
	}
	if _, err := k.Service.PutConsent(ctx, "commerce", "u1", "undeclared_kind"); err == nil {
		t.Fatal("expected undeclared consent kind to be rejected")
	}

	// 5. 核对 EndUser 注销级联清除 Grant（HTTP /v2/targets、/v2/grants 与 Speech.Speak 在 gateway/assembly_test.go 验证）。
	if _, err := k.Grants.Create(ctx, "u1", "commerce", "logistics", []grant.Scope{"orders.read"}, time.Time{}); err != nil {
		t.Fatalf("Grants.Create: %v", err)
	}
	if _, err := k.Service.DeleteEndUser(ctx, "commerce", "u1"); err != nil {
		t.Fatalf("DeleteEndUser: %v", err)
	}
	remaining, err := k.Grants.List(ctx, "commerce", "u1")
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected grants deleted on EndUser erasure, got %+v err=%v", remaining, err)
	}
}

func TestConsentEnabledNilFailsClosed(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	k := wiring.New(wiring.Memory(clk), wiring.Options{Clock: clk})
	if _, err := k.Service.PutConsent(ctx, "biz", "u1", "health"); err == nil {
		t.Fatal("expected PutConsent to fail closed when ConsentEnabled is nil")
	}
	at, err := k.Service.GetAuthoritativeConsent(ctx, "biz", "u1", "health")
	if err != nil || !at.IsZero() {
		t.Fatalf("expected zero consent when ConsentEnabled is nil, got %v, %v", at, err)
	}
}

func TestMemoryGrantSourceRevocationEnforcement(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1700000000, 0))
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock: clk,
		Security: wiring.SecurityOptions{
			IdentityDomain: func(bl string) (string, bool) {
				return "shared-domain", bl == "owner" || bl == "reader"
			},
		},
	})
	req := policy.DisclosureRequest{
		Exit: policy.ExitReplyArtifact, Local: true,
		BusinessLine: "reader", EndUser: "u1", Destination: "u1",
		TaintContext: policy.TaintContext{
			Labels:  []string{"origin:bl:owner"},
			Sources: []policy.SourceRef{{BusinessLine: "owner", Kind: "memory", ID: "m1", VersionRef: "reader"}},
		},
	}
	if _, err := k.Service.Policy.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrWithdrawn) {
		t.Fatalf("expected ErrWithdrawn without grant, got %v", err)
	}
	g, err := k.Grants.Create(ctx, "u1", "owner", "reader", []grant.Scope{"memory"}, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if d, err := k.Service.Policy.AuthorizeDisclosure(ctx, req); err != nil || d.Decision != policy.Allow {
		t.Fatalf("expected Allow with active grant, got %+v, %v", d, err)
	}
	if err := k.Grants.Revoke(ctx, "owner", "u1", g.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Service.Policy.AuthorizeDisclosure(ctx, req); !errors.Is(err, policy.ErrWithdrawn) {
		t.Fatalf("expected ErrWithdrawn after grant revoke, got %v", err)
	}
}
