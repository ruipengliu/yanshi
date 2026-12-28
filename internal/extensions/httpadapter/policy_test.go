package httpadapter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/policy"
)

func TestDisclosureHookClient(t *testing.T) {
	var body string
	var respJSON string
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf := make([]byte, 4096)
		n, _ := r.Body.Read(buf)
		body = string(buf[:n])
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(respJSON))
	}))
	defer srv.Close()

	client, err := NewDisclosureHookClient(srv.URL, "tok", time.Second, srv.Client())
	if err != nil {
		t.Fatal(err)
	}

	req := policy.DisclosureRequest{
		Exit:         policy.ExitCapabilityAdapter,
		SessionID:    "ses_1",
		BusinessLine: "bl",
		EndUser:      "secret-user-pii",
		Destination:  "dest-a",
	}
	base := policy.DisclosureDecision{Decision: policy.Allow, Labels: []string{"origin:bl:bl"}}

	// 允许单调收紧，且绝不泄露 end_user。
	respJSON = `{"decision":"require_approval","required_approval":true,"add_labels":["sensitivity:finance"],"restrict_destinations":true,"destinations":["dest-a"]}`
	out, err := client.TightenDisclosure(context.Background(), req, base)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(body, "secret-user-pii") || strings.Contains(body, "end_user") {
		t.Fatalf("request must not carry end_user PII: %s", body)
	}
	if out.Decision != policy.RequireApproval || !out.RequiredApproval || !out.RestrictDestinations {
		t.Fatalf("unexpected decision: %+v", out)
	}

	// 禁止弱化既有裁决。
	respJSON = `{"decision":"allow","required_approval":false}`
	if _, err := client.TightenDisclosure(context.Background(), req, out); !errors.Is(err, ErrPolicyHook) {
		t.Fatalf("expected weakening rejection, got %v", err)
	}

	// 上游异常必须安全失败。
	status = http.StatusBadGateway
	if _, err := client.TightenDisclosure(context.Background(), req, base); !errors.Is(err, ErrPolicyHook) {
		t.Fatalf("expected upstream error, got %v", err)
	}

	// 拒绝未知字段。
	status = http.StatusOK
	respJSON = `{"decision":"allow","extra":true}`
	if _, err := client.TightenDisclosure(context.Background(), req, base); !errors.Is(err, ErrPolicyHook) {
		t.Fatalf("expected unknown field error, got %v", err)
	}
}

func TestRelayPolicyClient(t *testing.T) {
	status := http.StatusOK
	payload := map[string]any{"allow": true}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(payload)
	}))
	defer srv.Close()

	client, err := NewRelayPolicyClient(srv.URL, "tok", time.Second, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	allow, err := client.AcceptRelay(t.Context(), "bl", "dst")
	if err != nil || !allow {
		t.Fatalf("expected relay allowed, got allow=%v err=%v", allow, err)
	}
	payload = map[string]any{"allow": false}
	allow, err = client.AcceptRelay(t.Context(), "bl", "dst")
	if err != nil || allow {
		t.Fatalf("expected authoritative relay deny without error, got allow=%v err=%v", allow, err)
	}
	payload = map[string]any{"allow": true}
	status = http.StatusServiceUnavailable
	allow, err = client.AcceptRelay(t.Context(), "bl", "dst")
	if allow || !errors.Is(err, policy.ErrCheckUnavailable) || !errors.Is(err, ErrPolicyHook) {
		t.Fatalf("expected transient policy.ErrCheckUnavailable on 503, got allow=%v err=%v", allow, err)
	}
}
