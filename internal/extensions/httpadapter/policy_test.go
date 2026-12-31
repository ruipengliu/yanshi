package httpadapter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/spi"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

func TestPolicyClient(t *testing.T) {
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

	client, err := NewPolicyClient(srv.URL, "tok", time.Second, srv.Client())
	if err != nil {
		t.Fatal(err)
	}

	req := spipolicy.Request{
		Tenant:      spi.TenantContext{BusinessLine: "bl", EndUser: "secret-user-pii"},
		Stage:       spipolicy.StageDisclosure,
		SessionID:   "ses_1",
		ExitKind:    "capability_adapter",
		Destination: "dest-a",
	}
	base := spipolicy.Decision{Allow: true, Labels: []string{"origin:bl:bl"}}

	// 允许单调收紧，且绝不泄露 end_user。
	respJSON = `{"allow":true,"require_approval":true,"add_labels":["sensitivity:finance"]}`
	out, err := client.Evaluate(context.Background(), req, base)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(body, "secret-user-pii") || strings.Contains(body, "end_user") {
		t.Fatalf("request must not carry end_user PII: %s", body)
	}
	if !out.Allow || !out.RequireApproval || len(out.Labels) != 2 {
		t.Fatalf("unexpected decision: %+v", out)
	}

	// 禁止弱化既有裁决。
	respJSON = `{"allow":true,"require_approval":false}`
	if _, err := client.Evaluate(context.Background(), req, out); !errors.Is(err, ErrPolicyHook) {
		t.Fatalf("expected weakening rejection, got %v", err)
	}

	// StageRelay 允许从基线 false 放行。
	relayReq := req
	relayReq.Stage = spipolicy.StageRelay
	respJSON = `{"allow":true}`
	relayOut, err := client.Evaluate(context.Background(), relayReq, spipolicy.Decision{Allow: false})
	if err != nil || !relayOut.Allow {
		t.Fatalf("expected relay allow, got %+v err=%v", relayOut, err)
	}

	// 上游异常必须安全失败。
	status = http.StatusBadGateway
	if _, err := client.Evaluate(context.Background(), req, base); !errors.Is(err, ErrPolicyHook) {
		t.Fatalf("expected upstream error, got %v", err)
	}

	// 拒绝未知字段。
	status = http.StatusOK
	respJSON = `{"allow":true,"extra":true}`
	if _, err := client.Evaluate(context.Background(), req, base); !errors.Is(err, ErrPolicyHook) {
		t.Fatalf("expected unknown field error, got %v", err)
	}
}
