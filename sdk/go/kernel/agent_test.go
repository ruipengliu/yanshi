package kernel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestSimpleAgentAsk(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sessions":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"sessionId": "s-simple"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sessions/s-simple/inputs":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"execId": "e-1", "steered": false})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sessions/s-simple/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event: delta\ndata: {\"sessionId\":\"s-simple\",\"execId\":\"e-1\",\"text\":\"hi \"}\n\n"))
			_, _ = w.Write([]byte("id: 2\nevent: event\ndata: {\"sessionId\":\"s-simple\",\"seq\":\"2\",\"effectDispatched\":{\"effectId\":\"eff-1\",\"kind\":\"EFFECT_KIND_OUTPUT\",\"output\":{\"execId\":\"e-1\",\"safetyProjection\":{\"texts\":[\"hi world\"]}}}}\n\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	agent := NewAgentClient(&Client{BaseURL: srv.URL, Token: "tok"}, "assistant")
	sid, reply, err := agent.Ask(context.Background(), "acme", "alice", "hello")
	if err != nil {
		t.Fatalf("Ask: %v", err)
	}
	if sid != "s-simple" || reply != "hi world" {
		t.Fatalf("Ask = (%q, %q), want (s-simple, hi world)", sid, reply)
	}

	var deltas []string
	got, err := agent.WaitReply(context.Background(), "s-simple", "e-1", 0, func(chunk string) {
		deltas = append(deltas, chunk)
	})
	if err != nil || got != "hi world" || strings.Join(deltas, "") != "hi " {
		t.Fatalf("WaitReply = (%q, %v, %v)", got, deltas, err)
	}
}

type draftText struct{ strings.Builder }

func (d *draftText) SendDelta(text, _ string) error {
	_, err := d.WriteString(text)
	return err
}

func TestSimpleDecider(t *testing.T) {
	client := NewAgentClient(&Client{}, "bot")
	if client.TargetID != "bot" {
		t.Fatal("agent client target mismatch")
	}
	handler := SimpleDecider(func(_ context.Context, text string, draft DraftWriter) (string, error) {
		return "echo:" + text, draft.SendDelta("working", "")
	})
	input := &v1.InputAccepted{ExecId: "e1", Input: []*v1.ContentBlock{
		{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "he"}}},
		{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: "llo"}}},
	}}
	req := &v1.DecideRequest{
		ExecId: "e1", ExecEpoch: 1, FactsThrough: 1,
		NewFacts: []*v1.Event{{Payload: &v1.Event_InputAccepted{InputAccepted: input}}},
	}
	var draft draftText
	proposal, err := handler.Decide(t.Context(), req, &draft)
	if draft.String() != "working" {
		t.Fatal("draft not streamed")
	}
	if err != nil || len(proposal.GetIntents()) != 1 || proposal.Control.Kind != v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE {
		t.Fatal("expected one output and DONE", err)
	}
	out := proposal.Intents[0]
	if out.Kind != v1.EffectKind_EFFECT_KIND_OUTPUT || out.Recipient != "end_user" || strings.Join(out.SafetyProjection.Texts, "") != "echo:hello" {
		t.Fatal("wrong output")
	}
	if _, err := SimpleDecider(nil).Decide(t.Context(), req, nil); err == nil {
		t.Fatal("missing handler")
	}
}
