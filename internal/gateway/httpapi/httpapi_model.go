package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/gateway/modelapi"
	"github.com/ruipengliu/yanshi/internal/gateway/speech"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func (s *Server) modelRequest(w http.ResponseWriter, r *http.Request) (context.Context, context.CancelFunc, modelapi.ExecutionModelGrant, bool) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || s.ModelEndpoint == nil || s.ModelEndpoint.Gateway == nil {
		writeStepTokenError(w)
		return nil, nil, modelapi.ExecutionModelGrant{}, false
	}
	rateChecked := false
	if s.ModelEndpoint.VerifyStepToken != nil {
		bl, eu, err := s.ModelEndpoint.VerifyStepToken(token)
		if err != nil {
			writeStepTokenError(w)
			return nil, nil, modelapi.ExecutionModelGrant{}, false
		}
		if !s.allowModel(w, bl, eu) {
			return nil, nil, modelapi.ExecutionModelGrant{}, false
		}
		rateChecked = true
	}
	grant, err := s.ModelEndpoint.ExecutionGrant(r.Context(), token)
	if err != nil {
		writeStepTokenError(w)
		return nil, nil, modelapi.ExecutionModelGrant{}, false
	}
	if !rateChecked && !s.allowModel(w, grant.BusinessLine, grant.EndUser) {
		return nil, nil, modelapi.ExecutionModelGrant{}, false
	}
	_ = http.NewResponseController(w).SetReadDeadline(grant.ExpiresAt)
	ctx, cancel := context.WithDeadline(r.Context(), grant.ExpiresAt)
	return ctx, cancel, grant, true
}

func writeStepTokenError(w http.ResponseWriter) {
	writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid or expired step token", "code": "invalid_api_key"})
}

func (s *Server) modelSpeechAdmission(w http.ResponseWriter, r *http.Request, grant modelapi.ExecutionModelGrant) (modelgw.Admission, bool) {
	a := grant.Admission()
	a.AllowedModels = grant.AllowedSpeech
	generation, err := modelapi.StreamGeneration(r)
	if err != nil {
		s.fail(w, service.ErrInvalid)
		return modelgw.Admission{}, false
	}
	a.Stream.Generation = generation
	return a, true
}

func (s *Server) modelChat(w http.ResponseWriter, r *http.Request) {
	s.ModelEndpoint.ServeExecutionChatLimited(w, r, s.allowModelPrincipal)
}

func (s *Server) modelTranscribe(w http.ResponseWriter, r *http.Request) {
	ctx, cancel, grant, ok := s.modelRequest(w, r)
	if !ok {
		return
	}
	defer cancel()
	a, ok := s.modelSpeechAdmission(w, r, grant)
	if !ok {
		return
	}
	audio, err := io.ReadAll(http.MaxBytesReader(w, r.Body, speech.MaxAudioBytes))
	if err != nil || len(audio) == 0 {
		s.fail(w, service.ErrInvalid)
		return
	}
	text, err := s.ModelEndpoint.Gateway.Transcribe(ctx, a, audio)
	if err != nil {
		s.failModelSpeech(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"text": text})
}

func (s *Server) modelSynthesize(w http.ResponseWriter, r *http.Request) {
	ctx, cancel, grant, ok := s.modelRequest(w, r)
	if !ok {
		return
	}
	defer cancel()
	a, ok := s.modelSpeechAdmission(w, r, grant)
	if !ok {
		return
	}
	var req struct {
		Text string `json:"text"`
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
	if err != nil || json.Unmarshal(body, &req) != nil || strings.TrimSpace(req.Text) == "" {
		s.fail(w, service.ErrInvalid)
		return
	}
	pcm, rate, err := s.ModelEndpoint.Gateway.Synthesize(ctx, a, req.Text)
	if err != nil {
		s.failModelSpeech(w, err)
		return
	}
	w.Header().Set("Content-Type", "audio/wav")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(speech.WAV(pcm, rate))
}

func (s *Server) cancelModelStream(w http.ResponseWriter, r *http.Request) {
	ctx, cancel, grant, ok := s.modelRequest(w, r)
	if !ok {
		return
	}
	defer cancel()
	if err := s.ModelEndpoint.Gateway.CheckDeletion(ctx, grant.Admission().Scope); err != nil {
		s.fail(w, modelSpeechError(err))
		return
	}
	stream := grant.Admission().Stream
	stream.Generation, _ = modelapi.StreamGeneration(r)
	if stream.Generation == 0 {
		s.fail(w, service.ErrInvalid)
		return
	}
	if r.PathValue("key") != stream.Key {
		s.fail(w, service.ErrNotFound)
		return
	}
	if err := s.ModelEndpoint.Gateway.CancelScoped(ctx, stream); err != nil {
		if errors.Is(err, modelstream.ErrMissing) {
			s.fail(w, service.ErrNotFound)
		} else {
			s.fail(w, speech.ErrUnavailable)
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) failModelSpeech(w http.ResponseWriter, err error) {
	if errors.Is(err, modelapi.ErrStepToken) {
		writeStepTokenError(w)
		return
	}
	s.fail(w, modelSpeechError(err))
}

func modelSpeechError(err error) error {
	if errors.Is(err, modelgw.ErrDenied) {
		return service.ErrInvalid
	}
	if errors.Is(err, modelgw.ErrStreamControl) {
		return speech.ErrUnavailable
	}
	return speech.GatewayError(err)
}

const maxExactSnapshotUploadBytes = 16 << 20

func (s *Server) putModelSnapshot(w http.ResponseWriter, r *http.Request) {
	ctx, cancel, grant, ok := s.modelRequest(w, r)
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
	if err != nil {
		s.fail(w, service.ErrInvalid)
		return
	}
	if len(data) == 0 {
		s.fail(w, service.ErrInvalid)
		return
	}
	if len(data) > maxExactSnapshotUploadBytes {
		s.fail(w, artifact.ErrTooLarge)
		return
	}
	uri, err := s.Artifacts.PutExactSnapshot(ctx, grant.SessionID, data)
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusCreated, map[string]string{"uri": uri})
}

func (s *Server) getModelSnapshot(w http.ResponseWriter, r *http.Request) {
	ctx, cancel, grant, ok := s.modelRequest(w, r)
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
	data, err := s.Artifacts.ReadExactSnapshot(ctx, grant.SessionID, artifact.URI(id))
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
