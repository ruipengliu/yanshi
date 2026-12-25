package node

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestWebhookWakerSignature(t *testing.T) {
	var called bool
	var got wakePayload
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		ts := r.Header.Get("X-Yanshi-Timestamp")
		sig := r.Header.Get("X-Yanshi-Signature")
		raw, _ := io.ReadAll(r.Body)
		if want := notify.SignWebhookPayload("wake-secret", ts, raw); sig != want {
			t.Errorf("signature = %q, want %q", sig, want)
		}
		_ = json.Unmarshal(raw, &got)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	waker := &WebhookWaker{
		URL:    srv.URL,
		Secret: "wake-secret",
		Client: srv.Client(),
		Clock:  clock.NewFake(time.Unix(1700000001, 0)),
	}
	waker.Wake(t.Context(), &Info{NodeID: "phone-1", Kind: "ios", Label: "main"})
	if !called || got.NodeID != "phone-1" || got.Kind != "ios" || got.Label != "main" || got.Timestamp != 1700000001 {
		t.Fatalf("unexpected wake call: called=%v payload=%+v", called, got)
	}
}
