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

	"yanshi/internal/agent/agentdef"
	"yanshi/internal/auth"
	"yanshi/internal/clock"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/httpapi"
	"yanshi/internal/ids"
	"yanshi/internal/lifecycle"
	"yanshi/internal/revocation"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/workqueue/memqueue"
)

func TestRevocationsHTTP(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))
	agents, err := agentdef.NewRegistry(&agentdef.Def{Name: "echo", Version: "1", Model: "echo/any"})
	if err != nil {
		t.Fatal(err)
	}
	mlog, mq := memlog.New(), memqueue.New(clk)
	store := &session.Store{Log: mlog, Waking: mlog.Waking(mq), IDs: ids.Random(), Clock: clk}
	dels := lifecycle.NewMemDeletions()
	revs := revocation.Protect(revocation.NewMem(), dels)
	svc := &service.Service{
		Store:            store,
		Agents:           agents,
		Index:            lifecycle.NewMemIndex(),
		Deletions:        dels,
		Janitor:          memqueue.New(clk),
		Revocations:      revs,
		SessionKeySecret: []byte("yanshi-test-session-key-secret-v1"),
	}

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

	svcTok, err := kDemo.Sign("yanshi", "", time.Hour, clk.Now())
	if err != nil {
		t.Fatal(err)
	}
	userTok, err := kDemo.Sign("yanshi", "u1", time.Hour, clk.Now())
	if err != nil {
		t.Fatal(err)
	}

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

	// 用户令牌必须被拒（403），即使请求体携带了合法字段。
	if code, body := do(userTok, "/v1/revocations", `{"end_user":"u1","kind":"starnook.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusForbidden {
		t.Fatalf("user token = %d %s, want 403", code, body)
	}
	// 自报 business_line 与服务令牌不一致必须被拒（403）。
	if code, body := do(svcTok, "/v1/revocations", `{"business_line":"other","end_user":"u1","kind":"starnook.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusForbidden {
		t.Fatalf("mismatched body business_line = %d %s, want 403", code, body)
	}
	if code, body := do(svcTok, "/v1/revocations?business_line=other", `{"end_user":"u1","kind":"starnook.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusForbidden {
		t.Fatalf("mismatched query business_line = %d %s, want 403", code, body)
	}
	// 内置保留 kind 禁止外部业务通过接口复用。
	for _, reserved := range []string{"memory", "consent", "artifact", "summary"} {
		body := `{"end_user":"u1","kind":"` + reserved + `","id":"x1","min_valid_epoch":2}`
		if code, resp := do(svcTok, "/v1/revocations", body); code != http.StatusBadRequest {
			t.Fatalf("reserved kind %q = %d %s, want 400", reserved, code, resp)
		}
	}
	// 缺少必填字段或 min_valid_epoch 溢出返回 400。
	if code, resp := do(svcTok, "/v1/revocations", `{"end_user":"","kind":"starnook.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusBadRequest {
		t.Fatalf("missing end_user = %d %s, want 400", code, resp)
	}
	if code, resp := do(svcTok, "/v1/revocations", `{"end_user":"u1","kind":"starnook.memory","id":"m1","min_valid_epoch":9223372036854775808}`); code != http.StatusBadRequest {
		t.Fatalf("overflow min_valid_epoch = %d %s, want 400", code, resp)
	}

	// 命名空间 kind 写入成功并单调推进 min_valid_epoch。
	code, raw := do(svcTok, "/v1/revocations", `{"end_user":"u1","kind":"starnook.memory","id":"mem-1","min_valid_epoch":5,"reason":"muted"}`)
	if code != http.StatusOK {
		t.Fatalf("revoke starnook.memory = %d %s, want 200", code, raw)
	}
	var got service.RevocationRecord
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatal(err)
	}
	if got.BusinessLine != "demo" || got.Kind != "starnook.memory" || got.MinValidEpoch != 5 || got.SessionID != "" {
		t.Fatalf("unexpected record: %+v", got)
	}

	// 低 epoch 写入不得回退已有屏障。
	code, raw = do(svcTok, "/v1/revocations", `{"end_user":"u1","kind":"starnook.memory","id":"mem-1","min_valid_epoch":3,"reason":"stale"}`)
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

	// 删会话屏障不绑定 session_id，使用 MaxInt64 永久阻断。
	maxBody, _ := json.Marshal(map[string]any{
		"end_user":        "u1",
		"kind":            "starnook.session",
		"id":              "ses-a",
		"min_valid_epoch": int64(math.MaxInt64),
		"reason":          "session_deleted",
	})
	code, raw = do(svcTok, "/v1/revocations", string(maxBody))
	if code != http.StatusOK {
		t.Fatalf("revoke starnook.session = %d %s, want 200", code, raw)
	}

	// EndUser 已删除时返回 404（ErrDeleted）。
	if _, err := svc.DeleteEndUser(context.Background(), "demo", "gone-user"); err != nil {
		t.Fatal(err)
	}
	if code, resp := do(svcTok, "/v1/revocations", `{"end_user":"gone-user","kind":"starnook.memory","id":"m1","min_valid_epoch":2}`); code != http.StatusNotFound {
		t.Fatalf("deleted user = %d %s, want 404", code, resp)
	}
}
