package e2e

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/eventlog"
	"yanshi/internal/loop"
	"yanshi/internal/model"
)

func TestExternalLoopHTTP(t *testing.T) {
	var mu sync.Mutex
	var requests []*v1.LoopStepRequest
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var q v1.LoopStepRequest
		if err := protojson.Unmarshal(body, &q); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		requests = append(requests, proto.Clone(&q).(*v1.LoopStepRequest))
		n := len(requests)
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var out v1.LoopStepResponse
		if q.GetTurn() == 1 {
			out.ToolCalls = []*v1.ToolCall{{Capability: "clock_now", ArgumentsJson: "{}"}}
			out.State = []byte{0, 255, 1}
		} else {
			if string(q.GetState()) != string([]byte{0, 255, 1}) || q.GetMessages()[len(q.GetMessages())-1].GetRole() != "tool" {
				t.Error("HTTP loop lost committed state or tool result")
			}
			out.Content = model.TextBlocks("HTTP loop completed")
			out.State = []byte("private final state")
		}
		b, _ := protojson.Marshal(&out)
		w.Header().Set("Content-Type", "application/json")
		w.Write(b)
	}))
	defer upstream.Close()
	st := memStores()
	st.loops = &loop.HTTP{Servers: []loop.Server{{Name: "test", BusinessLine: "bl", URL: upstream.URL}}}
	e := &env{t: t, srv: instance(t, st, 2, true)}
	var created struct {
		SessionID string `json:"session_id"`
	}
	e.do(http.MethodPost, "/v1/sessions", map[string]string{"agent": "loop"}, &created)
	sid := created.SessionID
	e.do(http.MethodPost, "/v1/sessions/"+sid+"/inputs", map[string]string{"text": "start loop"}, nil)
	e.until(sid, func(v sessionView) bool { status, _ := lastRun(v); return status == "completed" })
	if e.lastAssistantText(sid) != "HTTP loop completed" {
		t.Fatal("external loop did not complete through HTTP API")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(requests) != 3 || requests[0].GetAttempt() != requests[1].GetAttempt() || requests[0].GetTurn() != 1 || requests[1].GetTurn() != 1 || requests[2].GetTurn() != 2 || requests[2].GetSessionId() != sid || requests[2].GetEndUser() != "u" {
		t.Fatal("HTTP retry or step identity changed")
	}
	events, err := eventlog.ReadAll(context.Background(), st.Log, sid, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, event := range events {
		found = found || len(event.GetAssistantMessage().GetLoopState()) > 0
	}
	if !found {
		t.Fatal("loop state was not stored")
	}
	var public struct {
		Events []json.RawMessage `json:"events"`
	}
	e.do(http.MethodGet, "/v1/sessions/"+sid+"/events", nil, &public)
	for _, raw := range public.Events {
		var event v1.Event
		if err := protojson.Unmarshal(raw, &event); err != nil {
			t.Fatal(err)
		}
		if len(event.GetAssistantMessage().GetLoopState()) != 0 {
			t.Fatal("HTTP events exposed private loop state")
		}
	}
}
