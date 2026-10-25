package volc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"yanshi/internal/realtime"
)

func TestOpenRetriesHandshakeEOF(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		if _, _, err := conn.Read(r.Context()); err != nil {
			t.Error(err)
			return
		}
		_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"session.created"}`))
		_, _, _ = conn.Read(r.Context())
	}))
	defer server.Close()
	p := &Provider{APIKey: "test-key", URL: strings.Replace(server.URL, "http", "ws", 1)}
	s, err := p.Open(context.Background(), realtime.Config{Model: "test"})
	if err != nil {
		t.Fatalf("transient handshake prevented Call startup: %v", err)
	}
	s.Close()
	if attempts.Load() != 2 {
		t.Fatalf("handshake attempts=%d, want 2", attempts.Load())
	}
}

func TestOpenDoesNotRetryAuthenticationOrCancel(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				attempts.Add(1)
				w.WriteHeader(status)
			}))
			defer server.Close()
			p := &Provider{APIKey: "test-key", URL: strings.Replace(server.URL, "http", "ws", 1)}
			if _, err := p.Open(context.Background(), realtime.Config{Model: "test"}); err == nil || attempts.Load() != 1 {
				t.Fatalf("authentication failure: error=%v attempts=%d", err, attempts.Load())
			}
		})
	}
	t.Run("cancel backoff", func(t *testing.T) {
		var attempts atomic.Int32
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			attempts.Add(1)
			cancel()
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer server.Close()
		p := &Provider{APIKey: "test-key", URL: strings.Replace(server.URL, "http", "ws", 1)}
		start := time.Now()
		_, err := p.Open(ctx, realtime.Config{Model: "test"})
		if err == nil || attempts.Load() != 1 || time.Since(start) > time.Second {
			t.Fatalf("canceled open: error=%v attempts=%d", err, attempts.Load())
		}
	})
}

func TestOpenDoesNotReconnectAfterOutput(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		_, _, _ = conn.Read(r.Context())
		for _, text := range []string{`{"type":"session.created"}`, `{"type":"response.output_text.delta","response_id":"r","delta":"hello"}`, `{"type":"error","error":{"code":"503"}}`} {
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(text))
		}
	}))
	defer server.Close()
	p := &Provider{APIKey: "test-key", URL: strings.Replace(server.URL, "http", "ws", 1)}
	s, err := p.Open(context.Background(), realtime.Config{Model: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var text string
	var failed error
	for ev := range s.Events() {
		if ev.Kind == realtime.AssistantText {
			text += ev.Text
		}
		if ev.Kind == realtime.Failed {
			failed = ev.Err
		}
	}
	if text != "hello" || failed == nil || errors.Is(failed, context.Canceled) || attempts.Load() != 1 {
		t.Fatalf("output replayed or failure hidden: text=%q error=%v attempts=%d", text, failed, attempts.Load())
	}
}

func TestOpenStopsAfterThreeHandshakes(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	p := &Provider{APIKey: "test-key", URL: strings.Replace(server.URL, "http", "ws", 1)}
	if _, err := p.Open(context.Background(), realtime.Config{Model: "test"}); err == nil || attempts.Load() != 3 {
		t.Fatalf("unbounded or missing handshake retries: error=%v attempts=%d", err, attempts.Load())
	}
}
