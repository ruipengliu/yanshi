package kernel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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
		case "GET /v2/sessions/s1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"session_id": "s1", "seq": 3, "business_line": "acme", "end_user": "u1",
				"target": map[string]string{"target_id": "bot", "version": "v1"},
				"executions": []map[string]any{
					{"exec_id": "e1", "status": "done", "state_rev": "2", "exec_epoch": "1", "active": false},
				},
				"time_zone": "UTC", "closed": false,
			})
		case "GET /v2/sessions":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sessions":    []map[string]any{{"session_id": "s1", "end_user": "u1", "target_id": "bot", "created_at": now, "last_input_at": now}},
				"next_cursor": "cur-2",
			})
		case "POST /v2/sessions/s1/close":
			w.WriteHeader(http.StatusNoContent)
		case "DELETE /v2/sessions/s1":
			if r.URL.Query().Get("reason") != "erasure" {
				t.Errorf("expected reason=erasure, got %q", r.URL.Query().Get("reason"))
			}
			w.WriteHeader(http.StatusAccepted)
		case "GET /v2/sessions/s1/deletion":
			_ = json.NewEncoder(w).Encode(map[string]any{"reason": "erasure", "requested_at": now, "completed_at": now})
		case "GET /v2/sessions/s1/events":
			evBytes, _ := protojson.Marshal(&v2.Event{Seq: 1, SessionId: "s1"})
			_ = json.NewEncoder(w).Encode(map[string]any{"events": []json.RawMessage{evBytes}, "next_after": 1, "superseded_execs": []string{"e0"}})
		case "POST /v2/sessions/s1/interactions/int1/responses":
			_ = json.NewEncoder(w).Encode(map[string]any{"interaction_id": "int1", "response_id": "r1", "response_sha256": "abc"})
		case "POST /v2/sessions/s1/effects/eff1/cancel":
			w.WriteHeader(http.StatusNoContent)
		case "POST /v2/sessions/s1/schedules":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"schedule_id": "sch1", "input": "ping", "time_zone": "UTC", "start": now, "next_due_local": "now", "by": "service"})
		case "GET /v2/sessions/s1/schedules":
			_ = json.NewEncoder(w).Encode(map[string]any{"schedules": []map[string]any{{"schedule_id": "sch1", "input": "ping", "time_zone": "UTC", "start": now, "next_due_local": "now", "by": "service"}}})
		case "DELETE /v2/sessions/s1/schedules/sch1":
			w.WriteHeader(http.StatusNoContent)
		case "PUT /v2/end_users/u1/tier":
			_ = json.NewEncoder(w).Encode(map[string]any{"tier": "pro", "limit_micros": 1000})
		case "DELETE /v2/end_users/u1/tier":
			_ = json.NewEncoder(w).Encode(map[string]any{"tier": "", "limit_micros": 100})
		case "GET /v2/quota":
			_ = json.NewEncoder(w).Encode(map[string]any{"periods": []map[string]any{{"scope": "end_user", "limit_micros": 100, "spent_micros": 10, "start": now, "resets_at": now, "exceeded": false, "business_line": "acme"}}})
		case "GET /v2/usage":
			_ = json.NewEncoder(w).Encode(map[string]any{"business_line": "acme", "from": now, "to": now, "group_by": "day", "unit": "micro_yuan", "rows": []map[string]any{{"key": "2026-12-28", "calls": 2, "cost_micros": 50}}})
		case "POST /v2/revocations":
			_ = json.NewEncoder(w).Encode(map[string]any{"business_line": "acme", "end_user": "u1", "kind": "acme.mem", "id": "m1", "min_valid_epoch": 3, "revoked_at": now, "updated_at": now})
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
	sch, err := c.CreateSchedule(ctx, "s1", CreateScheduleRequest{Input: "ping", At: "+1m"})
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
	tier, err := c.PutTier(ctx, "acme", "u1", "pro")
	if err != nil || tier.Tier != "pro" || tier.LimitMicros != 1000 {
		t.Fatalf("PutTier: %+v err=%v", tier, err)
	}
	cleared, err := c.DeleteTier(ctx, "acme", "u1")
	if err != nil || cleared.LimitMicros != 100 {
		t.Fatalf("DeleteTier: %+v err=%v", cleared, err)
	}
	periods, err := c.GetQuota(ctx, "acme", "u1")
	if err != nil || len(periods) != 1 || periods[0].SpentMicros != 10 {
		t.Fatalf("GetQuota: %+v err=%v", periods, err)
	}
	report, err := c.GetUsage(ctx, UsageQuery{BusinessLine: "acme", GroupBy: "day"})
	if err != nil || len(report.Rows) != 1 || report.Rows[0].CostMicros != 50 {
		t.Fatalf("GetUsage: %+v err=%v", report, err)
	}
	rev, err := c.RevokeSource(ctx, RevokeSourceRequest{BusinessLine: "acme", EndUser: "u1", Kind: "acme.mem", ID: "m1", MinValidEpoch: 3})
	if err != nil || rev.MinValidEpoch != 3 {
		t.Fatalf("RevokeSource: %+v err=%v", rev, err)
	}
}
