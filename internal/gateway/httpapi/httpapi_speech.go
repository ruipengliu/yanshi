package httpapi

import (
	"context"
	"fmt"
	"io"
	"net/http"

	"github.com/ruipengliu/yanshi/internal/gateway/speech"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

type Speech interface {
	Transcribe(context.Context, *session.State, []byte) (string, error)
	Speak(context.Context, *session.State, string) ([]byte, error)
}

func (s *Server) transcribe(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	audio, err := io.ReadAll(http.MaxBytesReader(w, r.Body, speech.MaxAudioBytes))
	if err != nil {
		s.fail(w, fmt.Errorf("%w: audio larger than %d bytes", service.ErrInvalid, speech.MaxAudioBytes))
		return
	}
	if s.Speech == nil {
		s.fail(w, speech.ErrNotConfigured)
		return
	}
	text, err := s.Speech.Transcribe(r.Context(), st, audio)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"text": text})
}

func (s *Server) speak(w http.ResponseWriter, r *http.Request) {
	st, ok := s.session(w, r)
	if !ok {
		return
	}
	if s.Speech == nil {
		s.fail(w, speech.ErrNotConfigured)
		return
	}
	wav, err := s.Speech.Speak(r.Context(), st, r.PathValue("exec_id"))
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "audio/wav")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(wav)
}
