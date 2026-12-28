package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/gateway/speech"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

type errorTestShards struct {
	outbox.Reader
	outbox.Shards
}

func TestFailErrorResponse(t *testing.T) {
	period := &usage.Period{Scope: "end_user", ResetAt: time.Unix(0, 0).UTC(), Exceeded: true}
	redo := &service.ReasonError{Err: fmt.Errorf("%w: redo: not_completed", service.ErrConflict), Reason: "not_completed"}
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"not found", service.ErrNotFound, 404, "not_found"},
		{"invalid ID", shard.ErrInvalidID, 404, "not_found"},
		{"artifact not found", artifact.ErrNotFound, 404, "not_found"},
		{"forbidden", errForbidden, 403, "forbidden"},
		{"disclosure denied", fmt.Errorf("decide: %w", policy.ErrDenied), http.StatusForbidden, "forbidden"},
		{"invalid", service.ErrInvalid, 400, "invalid_argument"},
		{"conflict", service.ErrConflict, 409, "conflict"},
		{"redo", redo, 409, "conflict"},
		{"content store unavailable", artifact.ErrUnavailable, 503, "unavailable"},
		{"too large", artifact.ErrTooLarge, 413, "too_large"},
		{"rejected", moderation.ErrRejected, 422, "moderation_rejected"},
		{"not implemented", speech.ErrNotConfigured, 501, "not_implemented"},
		{"speech provider", speech.ErrProvider, 502, "provider_error"},
		{"moderation unavailable", moderation.ErrUnavailable, 503, "moderation_unavailable"},
		{"shard unavailable", shard.ErrUnavailable, 503, "shard_unavailable"},
		{"rate limited", model.ErrBusy, 429, "rate_limited"},
		{"quota sentinel", usage.ErrExceeded, 429, "quota_exceeded"},
		{"quota with period", &usage.ExceededError{Period: period}, 429, "quota_exceeded"},
		{"overloaded", &service.OverloadedError{RetryAt: time.Unix(0, 0)}, 503, "overloaded"},
		{"timeout", context.DeadlineExceeded, 504, "timeout"},
		{"internal", errors.New("request failed"), 500, "internal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			(&Server{}).fail(w, errors.Join(errors.New("private-storage"), tc.err))
			want := errorResponse{Error: tc.err.Error(), Code: tc.code}
			var retryAfter string
			switch tc.name {
			case "invalid ID", "artifact not found":
				want.Error = service.ErrNotFound.Error()
			case "disclosure denied":
				want.Error = policy.ErrDenied.Error()
			case "redo":
				want.Error = service.ErrConflict.Error()
				want.Reason = "not_completed"
			case "quota with period":
				want.Error, want.Quota, retryAfter = usage.ErrExceeded.Error(), period, "1"
			case "overloaded", "shard unavailable":
				retryAfter = "1"
			}
			assertErrorResponse(t, w, tc.status, want, retryAfter)
		})
	}
}

func TestFailShardedMasksErrorText(t *testing.T) {
	for _, err := range []error{fmt.Errorf("%w: storage detail", shard.ErrUnavailable), context.DeadlineExceeded, io.ErrUnexpectedEOF} {
		w := httptest.NewRecorder()
		(&Server{Outbox: errorTestShards{}}).fail(w, err)
		assertErrorResponse(t, w, 503, errorResponse{Error: "shard_unavailable", Code: "shard_unavailable"}, "1")
	}

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	w := httptest.NewRecorder()
	(&Server{Outbox: errorTestShards{}, Logger: logger}).fail(w, errors.New("storage detail"))
	assertErrorResponse(t, w, 500, errorResponse{Error: "request failed", Code: "internal"}, "")
	if !bytes.Contains(logs.Bytes(), []byte(`"msg":"request failed"`)) {
		t.Fatalf("expected internal 500 error log in sharded mode, got %s", logs.String())
	}
}

func TestFailMasksInternalErrorDetails(t *testing.T) {
	w := httptest.NewRecorder()
	(&Server{}).fail(w, errors.New("pq: password authentication failed for user yanshi"))
	assertErrorResponse(t, w, 500, errorResponse{Error: "request failed", Code: "internal"}, "")
}

func TestModelSpeechErrorResponse(t *testing.T) {
	storageErr := errors.New("storage detail")
	for _, tc := range []struct {
		name   string
		err    error
		want   error
		status int
		code   string
	}{
		{"expired", modelgw.ErrExpired, speech.ErrTimeout, http.StatusGatewayTimeout, "timeout"},
		{"canceled by provider", errors.Join(modelgw.ErrSpeechProvider, context.Canceled),
			speech.ErrTimeout, http.StatusGatewayTimeout, "timeout"},
		{"provider deadline", errors.Join(modelgw.ErrSpeechProvider, context.DeadlineExceeded),
			speech.ErrTimeout, http.StatusGatewayTimeout, "timeout"},
		{"deletion check", errors.Join(modelgw.ErrDeletionCheck, context.Canceled),
			speech.ErrUnavailable, http.StatusServiceUnavailable, "unavailable"},
		{"quota check", errors.Join(modelgw.ErrQuotaCheck, storageErr),
			speech.ErrUnavailable, http.StatusServiceUnavailable, "unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			(&Server{Outbox: errorTestShards{}}).fail(w, modelSpeechError(tc.err))
			assertErrorResponse(t, w, tc.status, errorResponse{Error: tc.want.Error(), Code: tc.code}, "")
		})
	}
}

func TestOutboxErrorResponse(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		body   errorResponse
		retry  string
	}{
		{outbox.ErrInvalid, 400, errorResponse{Error: "outbox_invalid_request", Code: "invalid_argument"}, ""},
		{outbox.ErrCursor, 400, errorResponse{Error: "outbox_invalid_cursor", Code: "invalid_argument"}, ""},
		{outbox.ErrScope, 403, errorResponse{Error: "outbox_cursor_scope_mismatch", Code: "forbidden"}, ""},
		{outbox.ErrShard, 404, errorResponse{Error: "outbox_unknown_shard", Code: "not_found"}, ""},
		{outbox.ErrFilter, 409, errorResponse{Error: "outbox_filter_changed", Code: "conflict", Reason: "outbox_filter_changed"}, ""},
		{outbox.ErrEpoch, 410, errorResponse{Error: "outbox_epoch_changed", Code: "gone", Reason: "outbox_epoch_changed"}, ""},
		{outbox.ErrExpired, 410, errorResponse{Error: "outbox_cursor_expired", Code: "gone", Reason: "outbox_cursor_expired"}, ""},
		{errors.New("storage detail"), 503, errorResponse{Error: "outbox_unavailable", Code: "outbox_unavailable"}, "1"},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			w := httptest.NewRecorder()
			(&Server{}).outboxError(w, fmt.Errorf("private-cursor: %w", tc.err))
			assertErrorResponse(t, w, tc.status, tc.body, tc.retry)
		})
	}
}

func assertErrorResponse(t *testing.T, w *httptest.ResponseRecorder, status int, want errorResponse, retryAfter string) {
	t.Helper()
	wantBody := map[string]any{"error": want.Error, "code": want.Code}
	if want.Reason != "" {
		wantBody["reason"] = want.Reason
	}
	if want.Quota != nil {
		wantBody["quota"] = want.Quota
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
		body   errorResponse
		retry  string
	}{
		{session.ErrGone, 404, errorResponse{Error: service.ErrNotFound.Error(), Code: "not_found"}, ""},
		{service.ErrPrepareUnavailable, 503, errorResponse{Error: service.ErrPrepareUnavailable.Error(), Code: "unavailable"}, "1"},
	} {
		w := httptest.NewRecorder()
		(&Server{}).fail(w, fmt.Errorf("synthetic detail: %w", tc.err))
		assertErrorResponse(t, w, tc.status, tc.body, tc.retry)
	}
}
