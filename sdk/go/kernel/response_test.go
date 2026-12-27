package kernel_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/sdk/go/kernel"
)

func TestSessionResponseRequiresCompleteEvidence(t *testing.T) {
	const ok = `{"session_id":"confirmed"}`
	const marker = "sensitive-synthetic-value"
	for _, tc := range []struct {
		name   string
		status int
		body   string
		valid  bool
	}{
		{"ok", http.StatusCreated, ok, true},
		{"boundary", 200, ok + strings.Repeat(" ", kernel.MaxBodyBytes-len(ok)), true},
		{"truncated_after_valid_json", 200, ok + strings.Repeat(" ", kernel.MaxBodyBytes-len(ok)) + "x", false},
		{"absent", 200, "", false},
		{"empty", 200, "{}", false},
		{"null", 200, "null", false},
		{"error_message", 403, marker, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer s.Close()
			c := kernel.Client{BaseURL: s.URL, HTTP: s.Client()}
			id, err := c.CreateSession(t.Context(), kernel.CreateSessionRequest{TargetID: "t"})
			if tc.valid && (err != nil || id != "confirmed") {
				t.Fatal("valid response rejected")
			}
			if !tc.valid && (err == nil || id != "" || strings.Contains(err.Error(), marker)) {
				t.Fatal("missing, excessive or sensitive response not handled safely")
			}
		})
	}
}

func TestDraftWriterSealsBeforeReturn(t *testing.T) {
	var leaked kernel.DraftWriter
	h := kernel.DeciderHandler{Decide: func(_ context.Context, req *v2.DecideRequest, draft kernel.DraftWriter) (*v2.Proposal, error) {
		leaked = draft
		if err := draft.SendDelta("initial", ""); err != nil {
			return nil, err
		}
		return &v2.Proposal{ProposalId: "p", ExecId: req.ExecId, ExecEpoch: req.ExecEpoch,
			Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}, nil
	}}.Handler()
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(`{"sessionId":"s","execId":"e","execEpoch":1,"bizVersion":"1"}`))
	req.Header.Set("Accept", kernel.ContentTypeNDJSON)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if leaked == nil || w.Code != 200 || !strings.Contains(w.Body.String(), `"proposal"`) {
		t.Fatal("missing response")
	}
	if err := leaked.SendDelta("late", ""); err == nil || strings.Contains(w.Body.String(), "late") {
		t.Fatal("draft written after proposal")
	}
}

func TestPrepareCallRequiresModel(t *testing.T) {
	for _, resp := range []*v2.PrepareCallResponse{nil, {Voice: "synthetic"}} {
		h := kernel.CallPrepareHandler(func(_ context.Context, _ *v2.PrepareCallRequest) (*v2.PrepareCallResponse, error) { return resp, nil })
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/v2/call/prepare", strings.NewReader("{}")))
		if w.Code != 500 {
			t.Fatalf("returned success without model: %d", w.Code)
		}
	}
}

func TestUnaryResponseBound(t *testing.T) {
	h := kernel.DeciderHandler{Decide: func(_ context.Context, req *v2.DecideRequest, draft kernel.DraftWriter) (*v2.Proposal, error) {
		return &v2.Proposal{ProposalId: strings.Repeat("p", kernel.MaxBodyBytes), ExecId: req.ExecId, ExecEpoch: req.ExecEpoch,
			Barrier: v2.CommitBarrier_COMMIT_BARRIER_STATE_ONLY, Control: &v2.WaitOrDone{Kind: v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE}}, nil
	}}.Handler()
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(`{"sessionId":"s","execId":"e","execEpoch":1,"bizVersion":"1"}`))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 500 || w.Body.Len() > 1024 {
		t.Fatalf("oversized proposal: HTTP %d, %d bytes", w.Code, w.Body.Len())
	}
}

func TestGatewayAcknowledgements(t *testing.T) {
	ctx := t.Context()
	put := func(c *kernel.Client) error { return c.PutConsent(ctx, "bl", "user", "voice") }
	revoke := func(c *kernel.Client) error { return c.DeleteConsent(ctx, "bl", "user", "voice") }
	erase := func(c *kernel.Client) error {
		id, err := c.DeleteEndUser(ctx, "bl", "user")
		if err == nil && id != "r" {
			t.Error("missing request ID")
		}
		return err
	}
	grant := func(c *kernel.Client) error { return c.RevokeGrant(ctx, "bl", "user", "g") }
	targets := func(c *kernel.Client) error { _, err := c.ListTargets(ctx, "bl"); return err }
	grants := func(c *kernel.Client) error { _, err := c.ListGrants(ctx, "bl", "user"); return err }
	const given = `{"kind":"voice","granted_at":"2026-01-01T00:00:00Z"}`
	const withdrawn = `{"kind":"voice"}`
	for _, tc := range []struct {
		name   string
		call   func(*kernel.Client) error
		status int
		body   string
		valid  bool
	}{
		{"put", put, 200, given, true},
		{"put_missing", put, 200, withdrawn, false},
		{"put_wrong_kind", put, 200, strings.ReplaceAll(given, "voice", "location"), false},
		{"revoke", revoke, 200, withdrawn, true},
		{"still_granted", revoke, 200, given, false},
		{"revoke_not_confirmed", revoke, 202, withdrawn, false},
		{"revoke_empty", revoke, 200, "{}", false},
		{"erase", erase, 202, `{"request_id":"r"}`, true},
		{"erase_no_id", erase, 202, "null", false},
		{"erase_unexpected_status", erase, 200, `{"request_id":"r"}`, false},
		{"grant", grant, 204, "", true},
		{"grant_pending", grant, 202, "", false},
		{"grants_null", grants, 200, "null", false},
		{"grants_empty", grants, 200, `{"grants":[]}`, true},
		{"targets_missing", targets, 200, "{}", false},
		{"targets_empty", targets, 200, `{"targets":[]}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("business_line") != "bl" {
					t.Error("missing business line")
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			err := tc.call(&kernel.Client{BaseURL: server.URL, HTTP: server.Client()})
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v err=%v", tc.valid, err)
			}
		})
	}
}

func TestDeletionProgressRequiresConsistentReceipt(t *testing.T) {
	const ok = `{"request_id":"r","created_at":"2026-01-01T00:00:00Z","sessions":2,"completed":1,"done":false}`
	for _, tc := range []struct {
		name, body  string
		valid, done bool
	}{
		{"in_progress", ok, true, false},
		{"done", strings.NewReplacer("completed\":1", "completed\":2", "false", "true").Replace(ok), true, true},
		{"wrong_request", strings.Replace(ok, `"r"`, `"s"`, 1), false, false},
		{"premature", strings.Replace(ok, "false", "true", 1), false, false},
		{"missing_completed", strings.Replace(ok, `"completed":1,`, "", 1), false, false},
		{"out_of_range", strings.Replace(ok, `"completed":1`, `"completed":3`, 1), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/v2/deletions/r" || r.URL.Query().Get("business_line") != "bl" {
					t.Error("incorrect deletion path")
				}
				_, _ = w.Write([]byte(tc.body))
			}))
			defer s.Close()
			c := kernel.Client{BaseURL: s.URL, HTTP: s.Client()}
			result, err := c.GetDeletion(t.Context(), "bl", "r")
			if (err == nil) != tc.valid || result.Done != tc.done {
				t.Fatalf("done=%v err=%v", result.Done, err)
			}
		})
	}
}
