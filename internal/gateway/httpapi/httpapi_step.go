package httpapi

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

const maxExactSnapshotUploadBytes = 16 << 20

func writeStepTokenError(w http.ResponseWriter) {
	writeJSON(w, http.StatusUnauthorized, newErrorResponse("invalid or expired step token", codeUnauthenticated, ""))
}

func (s *Server) stepTokenRequest(w http.ResponseWriter, r *http.Request) (context.Context, context.CancelFunc, auth.StepTokenBinding, bool) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || s.Service == nil {
		writeStepTokenError(w)
		return nil, nil, auth.StepTokenBinding{}, false
	}
	fastBinding, _, err := s.Service.VerifyStepToken(token)
	if err != nil {
		writeStepTokenError(w)
		return nil, nil, auth.StepTokenBinding{}, false
	}
	if !s.allowTenant(r.Context(), w, fastBinding.BusinessLine, fastBinding.EndUser) {
		return nil, nil, auth.StepTokenBinding{}, false
	}
	_, binding, lifetime, err := s.Service.AuthorizeExecutionStep(r.Context(), token)
	if err != nil {
		writeStepTokenError(w)
		return nil, nil, auth.StepTokenBinding{}, false
	}
	_ = http.NewResponseController(w).SetReadDeadline(lifetime.ExpiresAt)
	ctx, cancel := context.WithDeadline(r.Context(), lifetime.ExpiresAt)
	return ctx, cancel, binding, true
}

func (s *Server) putSnapshot(w http.ResponseWriter, r *http.Request) {
	ctx, cancel, binding, ok := s.stepTokenRequest(w, r)
	if !ok {
		return
	}
	defer cancel()
	if !s.artifacts(w) {
		return
	}
	body := newDeadlineReader(w, r.Body, artifactUploadReadTimeout)
	defer func() { _ = body.rc.SetReadDeadline(time.Time{}) }()
	data, err := io.ReadAll(io.LimitReader(body, maxExactSnapshotUploadBytes+1))
	if err != nil || len(data) == 0 {
		s.fail(w, service.ErrInvalid)
		return
	}
	if len(data) > maxExactSnapshotUploadBytes {
		s.fail(w, artifact.ErrTooLarge)
		return
	}
	uri, err := s.Artifacts.PutExactSnapshot(ctx, binding.SessionID, data)
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusCreated, &v1.UploadSnapshotResponse{Uri: uri})
}

func (s *Server) getSnapshot(w http.ResponseWriter, r *http.Request) {
	ctx, cancel, binding, ok := s.stepTokenRequest(w, r)
	if !ok {
		return
	}
	defer cancel()
	if !s.artifacts(w) {
		return
	}
	id := r.PathValue("id")
	if id == "" || strings.ContainsAny(id, "/?#\\") {
		s.fail(w, artifact.ErrNotFound)
		return
	}
	data, err := s.Artifacts.ReadExactSnapshot(ctx, binding.SessionID, artifact.URI(id))
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	dw := newDeadlineWriter(w, artifactUploadReadTimeout)
	defer func() { _ = dw.rc.SetWriteDeadline(time.Time{}) }()
	_, _ = dw.Write(data)
}
