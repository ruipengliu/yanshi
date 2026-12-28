package openaicompat

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func TestSpeechProviderGuardRetriesAndScrubsErrors(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":"overloaded","message":"secret prompt leak"}}`))
			return
		}
		if r.URL.Path == "/v1/audio/speech" {
			_, _ = w.Write(testWAV([]byte{1, 2, 3, 4}, 16000))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	sp := &SpeechProvider{
		TTSBaseURL: srv.URL + "/v1",
		TTSModel:   "tts-1",
		Client:     srv.Client(),
		Guard: &model.Guard{
			Name: "speech-test",
			Limits: model.Limits{
				Retries:          1,
				Backoff:          5 * time.Millisecond,
				MaxBackoff:       20 * time.Millisecond,
				BreakerThreshold: 2,
				BreakerCooldown:  time.Minute,
			},
		},
	}
	pcm, rate, err := sp.Synthesize(t.Context(), "hello")
	if err != nil || rate != 16000 || len(pcm) != 4 || hits.Load() != 2 {
		t.Fatalf("Synthesize retry got (%x, %d, %v) hits=%d", pcm, rate, err, hits.Load())
	}

	// 验证持续 503 返回 *model.ProviderError（不含上游原文）并触发熔断。
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":"bad_upstream","message":"secret-pii-value"}}`))
	}))
	defer failSrv.Close()

	spFail := &SpeechProvider{
		TTSBaseURL: failSrv.URL + "/v1",
		TTSModel:   "tts-1",
		Client:     failSrv.Client(),
		Guard: &model.Guard{
			Name: "speech-breaker",
			Limits: model.Limits{
				BreakerThreshold: 1,
				BreakerCooldown:  time.Minute,
			},
		},
	}
	_, _, err = spFail.Synthesize(t.Context(), "hello")
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.Status != http.StatusServiceUnavailable || pe.Code != "bad_upstream" {
		t.Fatalf("expected scrubbed ProviderError(503, bad_upstream), got %v", err)
	}
	if strings.Contains(err.Error(), "secret-pii-value") {
		t.Fatalf("error leaked raw provider message: %v", err)
	}
	_, _, err = spFail.Synthesize(t.Context(), "hello")
	if !errors.Is(err, model.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen after threshold, got %v", err)
	}
}
