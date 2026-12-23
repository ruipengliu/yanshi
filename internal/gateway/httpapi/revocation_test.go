package httpapi_test

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestRevocationsHTTP(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))
	targets, err := target.NewRegistry(&target.Target{BusinessLine: "demo", ID: "echo", Version: "1", Default: true, Decider: target.DeciderEndpoint{URL: "http://decider.test"}})
	if err != nil {
		t.Fatal(err)
	}
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock:    clk,
		Targets:  targets,
		Security: wiring.SecurityOptions{SessionKeySecret: []byte("yanshi-test-session-key-secret-v1")},
	})
	svc := k.Service

	kDemo, err := auth.GenerateDevKey("demo", "demo-1")
	if err != nil {
		t.Fatal(err)
	}
	pubDemo, _ := kDemo.Public()
	kOther, err := auth.GenerateDevKey("other", "other-1")
	if err != nil {
		t.Fatal(err)
	}
	pubOther, _ := kOther.Public()
	verifier, err := auth.NewJWT("yanshi", clk, pubDemo, pubOther)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer((&httpapi.Server{Auth: verifier, Service: svc}).Handler())
	t.Cleanup(srv.Close)

	svcTok, _ := kDemo.Sign("yanshi", "", time.Hour, clk.Now())
	userTok, _ := kDemo.Sign("yanshi", "u1", time.Hour, clk.Now())

	do := func(tok, path string, body string) (int, string) {
		t.Helper()
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+path, strings.NewReader(body))
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out strings.Builder
		buf := make([]byte, 4096)
		for {
			n, rerr := resp.Body.Read(buf)
			if n > 0 {
				out.Write(buf[:n])
			}
			if rerr != nil {
				break
			}
		}
		return resp.StatusCode, out.String()
	}

	if code, body := do(userTok, "/v2/revocations", `{"end_user":"u1","kind":"ext.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusForbidden {
		t.Fatalf("user token = %d %s, want 403", code, body)
	}
	if code, body := do(svcTok, "/v2/revocations", `{"business_line":"other","end_user":"u1","kind":"ext.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusForbidden {
		t.Fatalf("mismatched body business_line = %d %s, want 403", code, body)
	}
	if code, body := do(svcTok, "/v2/revocations?business_line=other", `{"end_user":"u1","kind":"ext.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusForbidden {
		t.Fatalf("mismatched query business_line = %d %s, want 403", code, body)
	}
	for _, reserved := range []string{"memory", "consent", "artifact", "summary"} {
		body := `{"end_user":"u1","kind":"` + reserved + `","id":"x1","min_valid_epoch":2}`
		if code, resp := do(svcTok, "/v2/revocations", body); code != http.StatusBadRequest {
			t.Fatalf("reserved kind %q = %d %s, want 400", reserved, code, resp)
		}
	}
	if code, resp := do(svcTok, "/v2/revocations", `{"end_user":"","kind":"ext.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusBadRequest {
		t.Fatalf("missing end_user = %d %s, want 400", code, resp)
	}
	if code, resp := do(svcTok, "/v2/revocations", `{"end_user":"u1","kind":"ext.memory","id":"m1","min_valid_epoch":9223372036854775808}`); code != http.StatusBadRequest {
		t.Fatalf("overflow min_valid_epoch = %d %s, want 400", code, resp)
	}

	code, raw := do(svcTok, "/v2/revocations", `{"end_user":"u1","kind":"ext.memory","id":"mem-1","min_valid_epoch":5,"reason":"muted"}`)
	if code != http.StatusOK {
		t.Fatalf("revoke ext.memory = %d %s, want 200", code, raw)
	}
	var got service.RevocationRecord
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatal(err)
	}
	if got.BusinessLine != "demo" || got.Kind != "ext.memory" || got.MinValidEpoch != 5 || got.SessionID != "" {
		t.Fatalf("unexpected record: %+v", got)
	}
	code, raw = do(svcTok, "/v2/revocations", `{"end_user":"u1","kind":"ext.memory","id":"mem-1","min_valid_epoch":3,"reason":"stale"}`)
	if code != http.StatusOK {
		t.Fatalf("monotonic downgrade call = %d %s, want 200", code, raw)
	}
	var mon service.RevocationRecord
	if err := json.Unmarshal([]byte(raw), &mon); err != nil {
		t.Fatal(err)
	}
	if mon.MinValidEpoch != 5 || mon.Reason != "muted" {
		t.Fatalf("monotonic barrier regressed: %+v", mon)
	}
	maxBody, _ := json.Marshal(map[string]any{
		"end_user": "u1", "kind": "ext.session", "id": "ses-a", "min_valid_epoch": int64(math.MaxInt64), "reason": "session_deleted",
	})
	if code, raw = do(svcTok, "/v2/revocations", string(maxBody)); code != http.StatusOK {
		t.Fatalf("revoke ext.session = %d %s, want 200", code, raw)
	}
	if _, err := svc.DeleteEndUser(context.Background(), "demo", "gone-user"); err != nil {
		t.Fatal(err)
	}
	if code, resp := do(svcTok, "/v2/revocations", `{"end_user":"gone-user","kind":"ext.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusNotFound {
		t.Fatalf("deleted user = %d %s, want 404", code, resp)
	}
}
