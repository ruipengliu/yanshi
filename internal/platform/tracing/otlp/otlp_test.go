package otlp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	spiobs "github.com/ruipengliu/yanshi/spi/observability"
)

func TestExporterSendsOTLPJSONBatchOnShutdown(t *testing.T) {
	var (
		mu       sync.Mutex
		received []otlpPayload
		authHdr  string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "application/json" {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		var p otlpPayload
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		authHdr = r.Header.Get("Authorization")
		received = append(received, p)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := New(Config{
		Endpoint:      srv.URL + "/v1/traces",
		ServiceName:   "yanshi-test",
		Roles:         []string{"gateway", "worker"},
		BearerToken:   "secret-tok",
		BatchSize:     10,
		FlushInterval: time.Hour,
		Client:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	exp.ExportSpan(spiobs.SpanRecord{
		TraceID:   "0123456789abcdef0123456789abcdef",
		SpanID:    "0123456789abcdef",
		Name:      "exec.attempt",
		Start:     time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC),
		Duration:  25 * time.Millisecond,
		Outcome:   "done",
		SessionID: "ses_1",
		ExecID:    "exec_1",
		ExecEpoch: 2,
	})
	exp.ExportSpan(spiobs.SpanRecord{
		TraceID:      "0123456789abcdef0123456789abcdef",
		SpanID:       "fedcba9876543210",
		ParentSpanID: "0123456789abcdef",
		Name:         "effect.dispatch",
		Start:        time.Date(2026, 5, 1, 10, 0, 1, 0, time.UTC),
		Duration:     10 * time.Millisecond,
		Outcome:      "error",
		ErrorCode:    "network_timeout",
		EffectID:     "eff_1",
	})

	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if authHdr != "Bearer secret-tok" {
		t.Fatalf("unexpected auth header: %q", authHdr)
	}
	if len(received) != 1 || len(received[0].ResourceSpans) != 1 {
		t.Fatalf("unexpected payloads: %+v", received)
	}
	spans := received[0].ResourceSpans[0].ScopeSpans[0].Spans
	if len(spans) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(spans))
	}
	if spans[0].Status.Code != 1 || spans[1].Status.Code != 2 || spans[1].Status.Message != "network_timeout" {
		t.Fatalf("unexpected span statuses: %+v %+v", spans[0].Status, spans[1].Status)
	}
}

func TestExporterRejectsInvalidEndpoint(t *testing.T) {
	if _, err := New(Config{Endpoint: "grpc://localhost:4317"}); err == nil {
		t.Fatal("expected invalid endpoint scheme error")
	}
}
