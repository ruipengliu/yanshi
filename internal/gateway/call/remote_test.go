package call

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"

	yanshiv2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
)

func TestRemoteOrchestratorPrepareAndBounds(t *testing.T) {
	var seenReq yanshiv2.PrepareCallRequest
	var returnModel = "volc/seed-rt"
	var extraField bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Test-Key") != "secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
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

	orch := RemoteOrchestrator{Targets: reg, HTTP: srv.Client()}
	view := callapi.CallView{
		SessionID:    "ses_1",
		BusinessLine: "shop",
		EndUser:      "u1",
		CallID:       "call_1",
		FactsThrough: 7,
		Target:       &yanshiv2.TargetRef{TargetId: "support", Version: "v2"},
	}

	plan, err := orch.Prepare(view)
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	if plan.Model != "volc/seed-rt" || plan.Config.Voice != "calm" || len(plan.Config.Tools) != 1 || len(plan.Config.History) != 1 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	if seenReq.GetSessionId() != "ses_1" || seenReq.GetTarget().GetTargetId() != "support" || seenReq.GetFactsThrough() != 7 {
		t.Fatalf("unexpected PrepareCallRequest: %+v", &seenReq)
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
