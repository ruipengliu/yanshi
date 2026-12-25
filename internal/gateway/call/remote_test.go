package call

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	yanshiv2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func TestRemoteOrchestratorPrepareAndBounds(t *testing.T) {
	var seenReq yanshiv2.PrepareCallRequest
	var seenTrace string
	var returnModel = "volc/seed-rt"
	var extraField bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Test-Key") != "secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		seenTrace = r.Header.Get(tracing.HeaderTraceparent)
		if err := protojson.Unmarshal(readAllForTest(t, r), &seenReq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if extraField {
			_, _ = w.Write([]byte(`{"model":"volc/seed-rt","voice":"v1","unknownField":true}`))
			return
		}
		resp := &yanshiv2.PrepareCallResponse{
			Model:        returnModel,
			Voice:        "calm",
			Instructions: "Be concise.",
			Tools: []*yanshiv2.RealtimeTool{{
				Name:           "lookup_order",
				Description:    "Lookup order status",
				ParametersJson: `{"type":"object"}`,
			}},
			InitialTurns: []*yanshiv2.RealtimeTurn{{Role: "user", Text: "Hi"}},
			FallbackReplies: &yanshiv2.CallFallbackReplies{
				Unavailable:       "custom unavailable",
				InvalidParams:     "custom invalid",
				TranscriptBlocked: "custom blocked",
			},
		}
		b, _ := protojson.Marshal(resp)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	}))
	defer srv.Close()

	reg, err := target.NewRegistry(&target.Target{
		BusinessLine:          "shop",
		ID:                    "support",
		Version:               "v2",
		AllowedRealtimeModels: []string{"volc/seed-rt"},
		Call: &target.CallEndpoint{
			PrepareURL: srv.URL + "/v2/call/prepare",
			Headers:    map[string]string{"X-Test-Key": "secret"},
		},
	})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	const incomingTrace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	inReq := httptest.NewRequest(http.MethodPost, "/", nil)
	inReq.Header.Set(tracing.HeaderTraceparent, incomingTrace)
	tctx, _, _ := tracing.ExtractHTTP(inReq)

	orch := RemoteOrchestrator{Targets: reg, HTTP: srv.Client()}
	view := callapi.CallView{
		Context:      tctx,
		SessionID:    "ses_1",
		BusinessLine: "shop",
		EndUser:      "u1",
		CallID:       "call_1",
		FactsThrough: 7,
		Target:       &yanshiv2.TargetRef{TargetId: "support", Version: "v2"},
		History:      []*yanshiv2.Event{{Id: "ev_1", Seq: 1}},
	}

	plan, err := orch.Prepare(view)
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	if plan.Model != "volc/seed-rt" || plan.Config.Voice != "calm" || len(plan.Config.Tools) != 1 || len(plan.Config.History) != 1 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if seenTrace != incomingTrace {
		t.Fatalf("traceparent = %q, want %q", seenTrace, incomingTrace)
	}
	if seenReq.GetSessionId() != "ses_1" || seenReq.GetTarget().GetTargetId() != "support" || seenReq.GetFactsThrough() != 7 || len(seenReq.GetRecentEvents()) != 1 {
		t.Fatalf("unexpected PrepareCallRequest: %+v", &seenReq)
	}
	if plan.FallbackReplies == nil || plan.FallbackReplies.Unavailable != "custom unavailable" ||
		plan.FallbackReplies.InvalidParams != "custom invalid" || plan.FallbackReplies.TranscriptBlocked != "custom blocked" {
		t.Fatalf("unexpected FallbackReplies: %+v", plan.FallbackReplies)
	}

	// 取消调用方 ctx 时必须中止远端 Prepare 请求。
	cctx, cancel := context.WithCancel(t.Context())
	cancel()
	cancelledView := view
	cancelledView.Context = cctx
	if _, err := orch.Prepare(cancelledView); !errors.Is(err, ErrProvider) {
		t.Fatalf("expected ErrProvider for canceled context, got %v", err)
	}

	// Out-of-bound model must fail closed.
	returnModel = "openai/unapproved"
	if _, err := orch.Prepare(view); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("expected ErrNotSupported for unapproved model, got %v", err)
	}

	// Unknown JSON field must fail closed.
	returnModel = "volc/seed-rt"
	extraField = true
	if _, err := orch.Prepare(view); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("expected ErrNotSupported for unknown JSON field, got %v", err)
	}
}

func TestCallAudioCapsOversizedFrameBeforeAppend(t *testing.T) {
	c := &Call{backlog: 4}
	maxBytes := c.backlog * realtime.FrameBytes
	huge := make([]byte, 16<<20)
	for i := range huge {
		huge[i] = byte(i % 251)
	}
	c.Audio(huge)
	wantDrop := len(huge) - maxBytes
	wantDrop += (realtime.FrameBytes - wantDrop%realtime.FrameBytes) % realtime.FrameBytes
	wantLen := len(huge) - wantDrop
	if len(c.buf) > maxBytes || cap(c.buf) > maxBytes {
		t.Fatalf("buf len=%d cap=%d exceeds maxBytes=%d", len(c.buf), cap(c.buf), maxBytes)
	}
	if len(c.buf) != wantLen {
		t.Fatalf("buf len=%d, want %d", len(c.buf), wantLen)
	}
	tailWant := huge[wantDrop:]
	for i := range tailWant {
		if c.buf[i] != tailWant[i] {
			t.Fatalf("buf[%d]=%d, want %d", i, c.buf[i], tailWant[i])
		}
	}
}

func TestRemoteOrchestratorOnCallFact(t *testing.T) {
	orch := RemoteOrchestrator{}
	for _, tc := range []struct {
		name string
		req  *yanshiv2.StreamToolRequested
		want callapi.ToolAction
	}{
		{"nil", nil, callapi.ToolAction{InvalidReply: "missing tool name"}},
		{"blank name", &yanshiv2.StreamToolRequested{ToolName: " "}, callapi.ToolAction{InvalidReply: "missing tool name"}},
		{"invalid json", &yanshiv2.StreamToolRequested{ToolName: "lookup_order", Params: []byte(`{bad`)},
			callapi.ToolAction{InvalidReply: "invalid tool arguments json"}},
		{"blank arguments", &yanshiv2.StreamToolRequested{ToolName: "lookup_order", ProviderToolCallId: "tc1", Params: []byte(" ")},
			callapi.ToolAction{Input: `{"kind":"stream_tool_requested","tool_name":"lookup_order","tool_call_id":"tc1"}`}},
		{"json", &yanshiv2.StreamToolRequested{ToolName: "lookup_order", ProviderToolCallId: "tc1", Params: []byte(` { "id": "42" } `)},
			callapi.ToolAction{Input: `{"kind":"stream_tool_requested","tool_name":"lookup_order","tool_call_id":"tc1","arguments_json":{"id":"42"}}`}},
	} {
		if got := orch.OnCallFact(tc.req); got != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func readAllForTest(t *testing.T, r *http.Request) []byte {
	t.Helper()
	defer r.Body.Close()
	buf := make([]byte, 0, 1024)
	tmp := make([]byte, 512)
	for {
		n, err := r.Body.Read(tmp)
		buf = append(buf, tmp[:n]...)
		if err != nil {
			break
		}
	}
	return buf
}
