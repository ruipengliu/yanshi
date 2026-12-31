package kernel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSimpleAgentAsk(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sessions":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"session_id": "s-simple"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sessions/s-simple/inputs":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"exec_id": "e-1", "steered": false})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sessions/s-simple/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event: delta\ndata: {\"sessionId\":\"s-simple\",\"execId\":\"e-1\",\"text\":\"hi \"}\n\n"))
			_, _ = w.Write([]byte("id: 2\nevent: event\ndata: {\"sessionId\":\"s-simple\",\"seq\":\"2\",\"outputDelivered\":{\"execId\":\"e-1\",\"safetyProjection\":{\"texts\":[\"hi world\"]}}}\n\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	agent := NewSimpleAgent(&Client{BaseURL: srv.URL, Token: "tok"}, "assistant")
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
