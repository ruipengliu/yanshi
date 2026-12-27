package notify

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestWebhookPusherSignatureAndInvalidToken(t *testing.T) {
	status := http.StatusAccepted
	var gotSig, gotTS string
	var gotPayload map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTS = r.Header.Get("X-Yanshi-Timestamp")
		gotSig = r.Header.Get("X-Yanshi-Signature")
		raw, _ := io.ReadAll(r.Body)
		if want := SignWebhookPayload("top-secret", gotTS, raw); gotSig != want {
			t.Errorf("signature = %q, want %q", gotSig, want)
		}
		_ = json.Unmarshal(raw, &gotPayload)
		w.WriteHeader(status)
	}))
	defer srv.Close()

	p := &WebhookPusher{
		URL:    srv.URL,
		Secret: "top-secret",
		Client: srv.Client(),
		Clock:  clock.NewFake(time.Unix(1700000000, 0)),
	}
	dev := &Device{BusinessLine: "bl", EndUser: "u1", DeviceID: "dev1", Platform: "apns", Token: "tok-xyz"}
	msg := Message{Kind: Approval, SessionID: "ses1", ExecID: "run1", CallID: "call1"}
	if err := p.Push(t.Context(), dev, msg); err != nil {
		t.Fatalf("Push failed: %v", err)
	}
	if gotTS != "1700000000" || gotPayload["session_id"] != "ses1" || gotPayload["push_token"] != "tok-xyz" {
		t.Fatalf("unexpected payload: ts=%s payload=%v", gotTS, gotPayload)
	}
	if _, hasUser := gotPayload["end_user"]; hasUser {
		t.Fatal("payload must not include end_user")
	}
	status = http.StatusGone
	if err := p.Push(t.Context(), dev, msg); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("410 error = %v, want ErrInvalidToken", err)
	}
	status = http.StatusInternalServerError
	if err := p.Push(t.Context(), dev, msg); !errors.Is(err, ErrWebhookPush) {
		t.Fatalf("500 error = %v, want ErrWebhookPush", err)
	}
}
