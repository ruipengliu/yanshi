package kernel_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/ruipengliu/yanshi/api/jcs"
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/decider"
	"yanshi/internal/ids"
	"yanshi/internal/kernel"
	"yanshi/internal/live"
	"yanshi/internal/node"
	"yanshi/internal/runtime"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/target"
	"yanshi/internal/workqueue"
)

type fakeSpeechProvider struct {
	lastText string
}

func (f *fakeSpeechProvider) Recognize(context.Context, []byte) (string, time.Duration, error) {
	return "hello", time.Second, nil
}

func (f *fakeSpeechProvider) Synthesize(_ context.Context, text string) ([]byte, int, error) {
	f.lastText = text
	return []byte{0, 1, 2, 3}, 16000, nil
}

// TestPureKernelEndToEndRemoteDeciderStreamingAndGovernance 验证纯 L0 Kernel 在零 internal/agent 与零
// internal/adapter 依赖下，能完整驱动远端 v2 Decider（含 NDJSON DraftDelta 流式推送）、OutputDelivered 写前校验、
// 领域中性 Speech 默认播报、声明式 Consent、跨业务线 Grant 以及 /v2/targets + /v2/grants HTTP 接口。
func TestPureKernelEndToEndRemoteDeciderStreamingAndGovernance(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))

	// 启动一个独立的远端业务 v2 Decider（支持 /negotiate 与 NDJSON 流式 /decide）。
	profile := decider.StandardProfile(decider.TierL0Mediated)
	mux := http.NewServeMux()
	mux.Handle("/negotiate", profile.HTTPHandler())
	mux.HandleFunc("/decide", func(w http.ResponseWriter, r *http.Request) {
		var req v1.DecideRequest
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
		prop := &v1.Proposal{
			ProposalId:       "prop_1",
			ExecId:           req.GetExecId(),
			ExecEpoch:        req.GetExecEpoch(),
			ExpectedStateRev: req.GetStateRev(),
			ConsumedSeq:      req.GetFactsThrough(),
			Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
			Intents: []*v1.EffectIntent{{
				IntentId:          "out_1",
				Kind:              v1.EffectKind_EFFECT_KIND_OUTPUT,
				CapabilityId:      "output",
				CapabilityVersion: "v1",
				Recipient:         "end_user",
				Resource:          "output://end_user/out_1",
				ParamsJson:        params,
				SafetyProjection: &v1.SafetyProjection{
					Recipient:     "end_user",
					PayloadSha256: sha,
					Texts:         []string{"Order #42 is shipped.", "Order forty two is shipped."},
				},
			}},
			Control: &v1.WaitOrDone{Kind: v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE},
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
	sp := &fakeSpeechProvider{}
	stores := kernel.Memory(clk)
	k := kernel.New(stores, kernel.Options{
		Clock:      clk,
		IDs:        func(prefix string) ids.Generator { return ids.Sequential(prefix) },
		Targets:    targets,
		HTTPClient: deciderSrv.Client(),
		Blobs:      artifact.NewMemBlobs(),
		NodeAuth:   node.InsecureDevAuth{},
		Speech:     sp,
		TTSModel:   "mock/tts",
		Live:       bus,
		ConsentEnabled: func(bl string, kind consent.Kind) bool {
			return bl == "commerce" && kind == "order_updates"
		},
		IdentityDomain: func(bl string) (string, bool) {
			if bl == "commerce" || bl == "logistics" {
				return "corp_id", true
			}
			return "", false
		},
	})

	// 1. 创建 Session 并订阅 live.Bus 以观测远端 Decider 的 NDJSON DraftDelta 推流。
	sid, err := k.Service.Create(ctx, service.CreateRequest{
		BusinessLine: "commerce",
		EndUser:      "u1",
		Agent:        "order_bot",
	})
	if err != nil {
		t.Fatalf("Create session: %v", err)
	}
	sub, unsub := bus.Subscribe(sid)
	defer unsub()

	subRes, err := k.Service.Submit(ctx, sid, []*v1.ContentBlock{{
		Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "Where is order 42?"}},
	}})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}

	// 2. 用纯 L0 Worker 步进推进执行直到完成。
	w := runtime.New(k.WorkerConfig("w1", workqueue.Pool{MinPriority: workqueue.Interactive}, nil))
	for range 12 {
		worked, err := w.Step(ctx)
		if err != nil {
			t.Fatalf("Worker.Step: %v", err)
		}
		if !worked {
			break
		}
	}

	st, err := k.Service.Load(ctx, sid)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	run := st.Run(subRes.RunID)
	if run == nil || run.Status != session.RunCompleted {
		t.Fatalf("expected RunCompleted, got %+v", run)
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

	// 4. 核对纯 L0 Speech 服务无需 stdloop/readaloud 即可朗读 speech_text。
	wav, err := k.Speech.Speak(ctx, st, subRes.RunID)
	if err != nil || len(wav) <= 44 {
		t.Fatalf("Speech.Speak failed: len=%d err=%v", len(wav), err)
	}
	if sp.lastText != "Order forty two is shipped." {
		t.Fatalf("expected speech_text to be synthesized, got %q", sp.lastText)
	}

	// 5. 核对声明式 Consent（非 health 业务常量）和领域中立 Grant HTTP 接口。
	if _, err := k.Service.PutConsent(ctx, "commerce", "u1", "order_updates"); err != nil {
		t.Fatalf("PutConsent custom kind failed: %v", err)
	}
	if _, err := k.Service.PutConsent(ctx, "commerce", "u1", "undeclared_kind"); err == nil {
		t.Fatal("expected undeclared consent kind to be rejected")
	}

	apiSrv := httptest.NewServer(k.HTTPServer().Handler())
	defer apiSrv.Close()

	// GET /v2/targets
	resp, err := http.Get(apiSrv.URL + "/v2/targets?business_line=commerce")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v2/targets: resp=%v err=%v", resp, err)
	}
	var tgtBody struct {
		Targets []struct {
			ID      string `json:"id"`
			Version string `json:"version"`
		} `json:"targets"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tgtBody); err != nil {
		t.Fatalf("decode targets: %v", err)
	}
	_ = resp.Body.Close()
	if len(tgtBody.Targets) != 1 || tgtBody.Targets[0].ID != "order_bot" || tgtBody.Targets[0].Version != "2" {
		t.Fatalf("unexpected /v2/targets response: %+v", tgtBody)
	}

	// POST /v2/grants
	grantReq := strings.NewReader(`{"business_line":"commerce","end_user":"u1","to_line":"logistics","scopes":["orders.read"]}`)
	gResp, err := http.Post(apiSrv.URL+"/v2/grants", "application/json", grantReq)
	if err != nil || gResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v2/grants: resp=%v err=%v", gResp, err)
	}
	var createdGrant struct {
		ID     string   `json:"id"`
		Scopes []string `json:"scopes"`
	}
	if err := json.NewDecoder(gResp.Body).Decode(&createdGrant); err != nil {
		t.Fatalf("decode grant: %v", err)
	}
	_ = gResp.Body.Close()
	if createdGrant.ID == "" || len(createdGrant.Scopes) != 1 || createdGrant.Scopes[0] != "orders.read" {
		t.Fatalf("unexpected created grant: %+v", createdGrant)
	}

	// EndUser 注销级联清除 Grant。
	if _, err := k.Service.DeleteEndUser(ctx, "commerce", "u1"); err != nil {
		t.Fatalf("DeleteEndUser: %v", err)
	}
	remaining, err := k.Grants.List(ctx, "commerce", "u1")
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected grants deleted on EndUser erasure, got %+v err=%v", remaining, err)
	}
}
