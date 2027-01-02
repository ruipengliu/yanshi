package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestClientExtendedControlPlane(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	deleteAt := now.Add(time.Hour)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", ContentTypeJSON)
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/sessions":
			raw, _ := io.ReadAll(r.Body)
			var req v1.CreateSessionRequest
			if err := protojson.Unmarshal(raw, &req); err != nil {
				t.Errorf("unmarshal CreateSessionRequest: %v", err)
			}
			if !req.GetHiddenFromList() || req.GetDeleteAt() == nil || !req.GetDeleteAt().AsTime().Equal(deleteAt) || req.GetIdempotencyKey() != "idem-1" {
				t.Errorf("unexpected CreateSessionRequest: %+v", &req)
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{"sessionId": "s1"})
		case "GET /v1/nodes":
			if r.URL.Query().Get("business_line") != "acme" || r.URL.Query().Get("end_user") != "u1" {
				t.Errorf("unexpected list nodes query: %s", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"nodes": []map[string]any{
					{"nodeId": "n1", "label": "Mac", "kind": "desktop", "hostApp": "cli", "online": true, "capabilities": []string{"fs.read"}},
				},
			})
		case "GET /v1/sessions/s1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sessionId": "s1", "seq": "3", "businessLine": "acme", "endUser": "u1",
				"target": map[string]string{"targetId": "bot", "version": "v1"},
				"executions": []map[string]any{
					{"execId": "e1", "status": "done", "stateRev": "2", "execEpoch": "1", "active": false},
				},
				"closed": false,
			})
		case "GET /v1/sessions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sessions":   []map[string]any{{"sessionId": "s1", "endUser": "u1", "targetId": "bot", "createdAt": now, "lastInputAt": now}},
				"nextCursor": "cur-2",
			})
		case "POST /v1/sessions/s1/inputs":
			raw, _ := io.ReadAll(r.Body)
			var req v1.SubmitInputRequest
			if err := protojson.Unmarshal(raw, &req); err != nil {
				t.Errorf("unmarshal SubmitInputRequest: %v", err)
			}
			if !req.GetRedo() || req.GetExpectedExecId() != "e1" || req.GetInputId() != "in-redo-1" {
				t.Errorf("unexpected redo SubmitInputRequest: %+v", &req)
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"execId": "e2", "steered": false, "duplicate": false})
		case "POST /v1/sessions/s1/close":
			w.WriteHeader(http.StatusNoContent)
		case "DELETE /v1/sessions/s1":
			if r.URL.RawQuery != "" {
				t.Errorf("expected empty query, got %q", r.URL.RawQuery)
			}
			w.WriteHeader(http.StatusAccepted)
		case "GET /v1/sessions/s1/deletion":
			_ = json.NewEncoder(w).Encode(map[string]any{"reason": "erasure", "requestedAt": now, "completedAt": now})
		case "GET /v1/sessions/s1/events":
			if r.URL.Query().Get("event_view") != "audit.v1" || r.URL.Query().Get("audit_through") != "99" {
				t.Errorf("unexpected events query: %s", r.URL.RawQuery)
			}
			evBytes, _ := protojson.Marshal(&v1.Event{Seq: 1, SessionId: "s1"})
			_ = json.NewEncoder(w).Encode(map[string]any{"events": []json.RawMessage{evBytes}, "nextAfter": "1", "auditThrough": "99", "supersededExecs": []string{"e0"}})
		case "POST /v1/sessions/s1/approvals/eff1":
			raw, _ := io.ReadAll(r.Body)
			var req v1.DecideApprovalRequest
			if err := protojson.Unmarshal(raw, &req); err != nil {
				t.Errorf("unmarshal DecideApprovalRequest: %v", err)
			}
			if req.Approve == nil || !*req.Approve || req.GetBy() != "admin:alice" {
				t.Errorf("unexpected DecideApprovalRequest: %+v", &req)
			}
			w.WriteHeader(http.StatusNoContent)
		case "POST /v1/sessions/s1/interactions/int1/responses":
			_ = json.NewEncoder(w).Encode(map[string]any{"interactionId": "int1", "responseId": "r1", "responseSha256": "abc"})
		case "POST /v1/sessions/s1/effects/eff1/cancel":
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected route: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := &Client{BaseURL: srv.URL, Token: "tok", HTTP: srv.Client()}
	ctx := context.Background()

	sid, err := c.CreateSession(ctx, CreateSessionRequest{
		IdempotencyKey: "idem-1",
		BusinessLine:   "acme",
		EndUser:        "u1",
		TargetID:       "bot",
		DeleteAt:       deleteAt,
		HiddenFromList: true,
	})
	if err != nil || sid != "s1" {
		t.Fatalf("CreateSession: %q err=%v", sid, err)
	}
	nodes, err := c.ListNodes(ctx, "acme", "u1")
	if err != nil || len(nodes) != 1 || nodes[0].GetNodeId() != "n1" || !nodes[0].GetOnline() {
		t.Fatalf("ListNodes: %+v err=%v", nodes, err)
	}
	detail, err := c.GetSession(ctx, "s1")
	if err != nil || detail.GetSessionId() != "s1" || len(detail.GetExecutions()) != 1 || detail.GetExecutions()[0].GetStateRev() != 2 {
		t.Fatalf("GetSession: %+v err=%v", detail, err)
	}
	page, err := c.ListSessions(ctx, ListSessionsOptions{BusinessLine: "acme", Limit: 10})
	if err != nil || len(page.GetSessions()) != 1 || page.GetNextCursor() != "cur-2" {
		t.Fatalf("ListSessions: %+v err=%v", page, err)
	}
	redoResp, err := c.Redo(ctx, "s1", "e1", "in-redo-1")
	if err != nil || redoResp.GetExecId() != "e2" {
		t.Fatalf("Redo: %+v err=%v", redoResp, err)
	}
	if err := c.CloseSession(ctx, "s1", "done"); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if err := c.DeleteSession(ctx, "s1"); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	del, err := c.GetSessionDeletion(ctx, "acme", "s1")
	if err != nil || del.GetReason() != "erasure" || del.GetCompletedAt() == nil {
		t.Fatalf("GetSessionDeletion: %+v err=%v", del, err)
	}
	evs, err := c.ListEvents(ctx, "s1", ListEventsOptions{After: 0, Limit: 10, ExcludeSuperseded: true, EventView: "audit.v1", AuditThrough: 99})
	if err != nil || len(evs.GetEvents()) != 1 || evs.GetEvents()[0].GetSeq() != 1 || evs.GetNextAfter() != 1 || evs.GetAuditThrough() != 99 {
		t.Fatalf("ListEvents: %+v err=%v", evs, err)
	}
	if err := c.DecideApproval(ctx, "s1", "eff1", true, "admin:alice"); err != nil {
		t.Fatalf("DecideApproval: %v", err)
	}
	if err := c.DecideApproval(ctx, "s1", "eff1", true, "a", "b"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("DecideApproval extra by err = %v, want ErrInvalidRequest", err)
	}
	rcpt, err := c.RespondInteraction(ctx, "s1", "int1", &v1.RespondInteractionRequest{Version: 1, ResponseId: "r1", Response: []byte(`{"ok":true}`)})
	if err != nil || rcpt.GetResponseId() != "r1" {
		t.Fatalf("RespondInteraction: %+v err=%v", rcpt, err)
	}
	if err := c.CancelEffect(ctx, "s1", "eff1"); err != nil {
		t.Fatalf("CancelEffect: %v", err)
	}
}

func TestClientRejectsDuplicateJSONKeys(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", ContentTypeJSON)
		_, _ = w.Write([]byte(`{"sessionId":"s1","sessionId":"s2"}`))
	}))
	defer srv.Close()

	c := &Client{BaseURL: srv.URL, HTTP: srv.Client()}
	if _, err := c.GetSession(t.Context(), "s1"); !errors.Is(err, ErrInvalidResponse) {
		t.Fatalf("expected ErrInvalidResponse for duplicate JSON keys, got %v", err)
	}
}
