package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func TestFailErrorResponse(t *testing.T) {
	redo := &service.ReasonError{Err: fmt.Errorf("%w: redo: not_completed", service.ErrConflict), Reason: "not_completed"}
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"not found", service.ErrNotFound, 404, "not_found"},
		{"artifact not found", artifact.ErrNotFound, 404, "not_found"},
		{"forbidden", errForbidden, 403, "forbidden"},
		{"disclosure denied", fmt.Errorf("decide: %w", policy.ErrDenied), http.StatusForbidden, "forbidden"},
		{"invalid", service.ErrInvalid, 400, "invalid_argument"},
		{"conflict", service.ErrConflict, 409, "conflict"},
		{"redo", redo, 409, "conflict"},
		{"content store unavailable", artifact.ErrUnavailable, 503, "unavailable"},
		{"too large", artifact.ErrTooLarge, 413, "too_large"},
		{"policy unavailable", policy.ErrCheckUnavailable, 503, "unavailable"},
		{"overloaded", &service.OverloadedError{RetryAt: time.Unix(0, 0)}, 503, "overloaded"},
		{"timeout", context.DeadlineExceeded, 504, "timeout"},
		{"internal", errors.New("request failed"), 500, "internal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			(&Server{}).fail(w, errors.Join(errors.New("private-storage"), tc.err))
			want := newErrorResponse(tc.err.Error(), tc.code, "")
			var retryAfter string
			switch tc.name {
			case "artifact not found":
				want.Error = service.ErrNotFound.Error()
			case "disclosure denied":
				want.Error = policy.ErrDenied.Error()
			case "redo":
				want.Error = service.ErrConflict.Error()
				want.Reason = "not_completed"
			case "overloaded":
				retryAfter = "1"
			}
			assertErrorResponse(t, w, tc.status, want, retryAfter)
		})
	}
}

func TestFailMasksInternalErrorDetails(t *testing.T) {
	w := httptest.NewRecorder()
	(&Server{}).fail(w, errors.New("pq: password authentication failed for user yanshi"))
	assertErrorResponse(t, w, 500, newErrorResponse("request failed", "internal", ""), "")
}

func TestOutboxErrorResponse(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		body   *v1.ErrorResponse
		retry  string
	}{
		{outbox.ErrInvalid, 400, newErrorResponse(outbox.ErrInvalid.Error(), "invalid_argument", ""), ""},
		{outbox.ErrCursor, 400, newErrorResponse("outbox_invalid_cursor", "invalid_argument", ""), ""},
		{outbox.ErrScope, 403, newErrorResponse("outbox_cursor_scope_mismatch", "forbidden", ""), ""},
		{errOutboxPartition, 404, newErrorResponse(reasonOutboxUnknownPartition, "not_found", reasonOutboxUnknownPartition), ""},
		{outbox.ErrFilter, 409, newErrorResponse("outbox_filter_changed", "conflict", "outbox_filter_changed"), ""},
		{outbox.ErrEpoch, 410, newErrorResponse("outbox_epoch_changed", "gone", "outbox_epoch_changed"), ""},
		{outbox.ErrExpired, 410, newErrorResponse("outbox_cursor_expired", "gone", "outbox_cursor_expired"), ""},
		{errors.New("storage detail"), 503, newErrorResponse("outbox_unavailable", "outbox_unavailable", ""), "1"},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			w := httptest.NewRecorder()
			(&Server{}).outboxError(w, fmt.Errorf("private-cursor: %w", tc.err))
			assertErrorResponse(t, w, tc.status, tc.body, tc.retry)
		})
	}
}

func assertErrorResponse(t *testing.T, w *httptest.ResponseRecorder, status int, want *v1.ErrorResponse, retryAfter string) {
	t.Helper()
	wantBody := map[string]any{"error": want.GetError(), "code": want.GetCode()}
	if want.GetReason() != "" {
		wantBody["reason"] = want.GetReason()
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	gotJSON, _ := json.Marshal(body)
	wantJSON, _ := json.Marshal(wantBody)
	if w.Code != status || string(gotJSON) != string(wantJSON) || w.Header().Get("Retry-After") != retryAfter {
		t.Fatalf("got %d %s Retry-After=%q, want %d %s Retry-After=%q", w.Code, w.Body, w.Header().Get("Retry-After"), status, wantJSON, retryAfter)
	}
}

func TestFailProposalMasksDetails(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		body   *v1.ErrorResponse
		retry  string
	}{
		{session.ErrGone, 404, newErrorResponse(service.ErrNotFound.Error(), "not_found", ""), ""},
		{service.ErrPrepareUnavailable, 503, newErrorResponse(service.ErrPrepareUnavailable.Error(), "unavailable", ""), "1"},
	} {
		w := httptest.NewRecorder()
		(&Server{}).fail(w, fmt.Errorf("synthetic detail: %w", tc.err))
		assertErrorResponse(t, w, tc.status, tc.body, tc.retry)
	}
}
