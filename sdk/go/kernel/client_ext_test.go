package kernel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
)

func TestClientExtendedControlPlane(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", ContentTypeJSON)
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/sessions/s1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"session_id": "s1", "seq": 3, "business_line": "acme", "end_user": "u1",
				"target": map[string]string{"target_id": "bot", "version": "v1"},
				"executions": []map[string]any{
					{"exec_id": "e1", "status": "done", "state_rev": "2", "exec_epoch": "1", "active": false},
				},
				"closed": false,
			})
		case "GET /v1/sessions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sessions":    []map[string]any{{"session_id": "s1", "end_user": "u1", "target_id": "bot", "created_at": now, "last_input_at": now}},
				"next_cursor": "cur-2",
			})
		case "POST /v1/sessions/s1/close":
			w.WriteHeader(http.StatusNoContent)
		case "DELETE /v1/sessions/s1":
			if r.URL.Query().Get("reason") != "erasure" {
				t.Errorf("expected reason=erasure, got %q", r.URL.Query().Get("reason"))
			}
			w.WriteHeader(http.StatusAccepted)
		case "GET /v1/sessions/s1/deletion":
			_ = json.NewEncoder(w).Encode(map[string]any{"reason": "erasure", "requested_at": now, "completed_at": now})
		case "GET /v1/sessions/s1/events":
			evBytes, _ := protojson.Marshal(&v1.Event{Seq: 1, SessionId: "s1"})
			_ = json.NewEncoder(w).Encode(map[string]any{"events": []json.RawMessage{evBytes}, "next_after": 1, "superseded_execs": []string{"e0"}})
		case "POST /v1/sessions/s1/interactions/int1/responses":
			_ = json.NewEncoder(w).Encode(map[string]any{"interaction_id": "int1", "response_id": "r1", "response_sha256": "abc"})
		case "POST /v1/sessions/s1/effects/eff1/cancel":
			w.WriteHeader(http.StatusNoContent)
		case "POST /v1/sessions/s1/schedules":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"schedule_id": "sch1", "input": "ping", "due_at": now, "by": "service"})
		case "GET /v1/sessions/s1/schedules":
			_ = json.NewEncoder(w).Encode(map[string]any{"schedules": []map[string]any{{"schedule_id": "sch1", "input": "ping", "due_at": now, "by": "service"}}})
		case "DELETE /v1/sessions/s1/schedules/sch1":
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected route: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := &Client{BaseURL: srv.URL, Token: "tok", HTTP: srv.Client()}
	ctx := context.Background()

	detail, err := c.GetSession(ctx, "s1")
	if err != nil || detail.SessionID != "s1" || len(detail.Executions) != 1 || detail.Executions[0].StateRev != 2 {
		t.Fatalf("GetSession: %+v err=%v", detail, err)
	}
	page, err := c.ListSessions(ctx, ListSessionsOptions{BusinessLine: "acme", Limit: 10})
	if err != nil || len(page.Sessions) != 1 || page.NextCursor != "cur-2" {
		t.Fatalf("ListSessions: %+v err=%v", page, err)
	}
	if err := c.CloseSession(ctx, "s1", "done"); err != nil {
		t.Fatalf("CloseSession: %v", err)
	}
	if err := c.DeleteSession(ctx, "s1", true); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	del, err := c.GetSessionDeletion(ctx, "acme", "s1")
	if err != nil || del.Reason != "erasure" || del.CompletedAt == nil {
		t.Fatalf("GetSessionDeletion: %+v err=%v", del, err)
	}
	evs, err := c.ListEvents(ctx, "s1", ListEventsOptions{After: 0, Limit: 10, ExcludeSuperseded: true})
	if err != nil || len(evs.Events) != 1 || evs.Events[0].GetSeq() != 1 || evs.NextAfter != 1 {
		t.Fatalf("ListEvents: %+v err=%v", evs, err)
	}
	rcpt, err := c.RespondInteraction(ctx, "s1", "int1", InteractionResponseRequest{Version: 1, ResponseID: "r1", Response: json.RawMessage(`{"ok":true}`)})
	if err != nil || rcpt.ResponseID != "r1" {
		t.Fatalf("RespondInteraction: %+v err=%v", rcpt, err)
	}
	if err := c.CancelEffect(ctx, "s1", "eff1"); err != nil {
		t.Fatalf("CancelEffect: %v", err)
	}
	sch, err := c.CreateSchedule(ctx, "s1", CreateScheduleRequest{Input: "ping", DueAt: now})
	if err != nil || sch.ScheduleID != "sch1" {
		t.Fatalf("CreateSchedule: %+v err=%v", sch, err)
	}
	schs, err := c.ListSchedules(ctx, "s1")
	if err != nil || len(schs) != 1 {
		t.Fatalf("ListSchedules: %+v err=%v", schs, err)
	}
	if err := c.CancelSchedule(ctx, "s1", "sch1"); err != nil {
		t.Fatalf("CancelSchedule: %v", err)
	}
}
