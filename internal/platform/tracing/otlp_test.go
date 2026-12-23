package tracing

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestOTLPExporterFlushesZeroPIISpans(t *testing.T) {
	var mu sync.Mutex
	var gotPath string
	var gotCT string
	var received []otlpSpan
	var serviceName string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req otlpRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode otlp payload: %v", err)
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotPath = r.URL.Path
		gotCT = r.Header.Get("Content-Type")
		for _, rs := range req.ResourceSpans {
			for _, attr := range rs.Resource.Attributes {
				if attr.Key == "service.name" && attr.Value.StringValue != nil {
					serviceName = *attr.Value.StringValue
				}
			}
			for _, ss := range rs.ScopeSpans {
				received = append(received, ss.Spans...)
			}
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := NewExporter(ExporterConfig{
		Endpoint:      srv.URL,
		ServiceName:   "yanshi-test",
		QueueSize:     16,
		BatchSize:     10,
		FlushInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := NewWithExporter(nil, exp)
	s := tr.Start(EffectDispatch, Session("s1"), Run("r1"), EffectID("eff_1"), Count(Retries, 2))
	s.End(Error)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := exp.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotPath != "/v1/traces" || gotCT != "application/json" {
		t.Fatalf("unexpected request: path=%q ct=%q", gotPath, gotCT)
	}
	if serviceName != "yanshi-test" {
		t.Fatalf("service.name = %q, want yanshi-test", serviceName)
	}
	if len(received) != 1 {
		t.Fatalf("got %d spans, want 1", len(received))
	}
	sp := received[0]
	if sp.Name != "effect.dispatch" || sp.TraceID != TraceID("r1") || sp.Status.Code != 2 {
		t.Fatalf("unexpected exported span: %+v", sp)
	}
	attrs := map[string]string{}
	for _, kv := range sp.Attributes {
		switch {
		case kv.Value.StringValue != nil:
			attrs[kv.Key] = *kv.Value.StringValue
		case kv.Value.IntValue != nil:
			attrs[kv.Key] = *kv.Value.IntValue
		}
	}
	if attrs[FieldSession] != "s1" || attrs[FieldEffectID] != "eff_1" || attrs[FieldOutcome] != "error" || attrs[FieldRetries] != "2" {
		t.Fatalf("unexpected attributes: %+v", attrs)
	}
}

func TestOTLPExporterDropsWhenQueueFull(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(50 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := NewExporter(ExporterConfig{
		Endpoint:      srv.URL,
		QueueSize:     1,
		BatchSize:     1,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := NewWithExporter(nil, exp)
	for range 50 {
		tr.Start(ModelCall, Session("s")).End(OK)
	}
	if exp.Dropped() == 0 {
		t.Fatal("expected dropped count > 0 when bounded queue saturates")
	}
	_ = exp.Shutdown(context.Background())
}
