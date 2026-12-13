package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"yanshi/internal/agent/memory"
	"yanshi/internal/app"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/httpapi"
	"yanshi/internal/pg/pgtest"
	"yanshi/internal/service"
)

func TestPGMemoryRetentionClearsExpiredHealthPredecessors(t *testing.T) {
	ctx := t.Context()
	pool, _ := pgtest.Fresh(t)
	clk := clock.NewFake(time.Unix(1800000000, 0))
	stores := app.Postgres(pool, nil, clk)
	core := app.NewCore(stores, app.Options{Clock: clk, HealthAllowed: func(string) bool { return true }})
	if _, err := core.Service.PutConsent(ctx, "demo", "u", consent.Health); err != nil {
		t.Fatal(err)
	}
	now := clk.Now()
	for _, row := range []memory.Memory{
		{ID: "old", Category: memory.Profile, SupersededBy: "middle", SupersededAt: now.Add(-31 * 24 * time.Hour)},
		{ID: "middle", Category: memory.Preference, SupersededBy: "expired-health", SupersededAt: now.Add(-31 * 24 * time.Hour)},
		{ID: "expired-health", Category: memory.Health, ValidUntil: now.Add(-31 * 24 * time.Hour)},
		{ID: "remaining-old", Category: memory.Profile, SupersededBy: "remaining-health", SupersededAt: now},
		{ID: "remaining-health", Category: memory.Health},
	} {
		row.BusinessLine, row.EndUser, row.CreatedAt, row.UpdatedAt = "demo", "u", now, now
		row.Content = "历史条目 " + row.ID
		if err := stores.Memories.Put(ctx, &row, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := core.Memory.Save(ctx, memory.SaveRequest{BusinessLine: "demo", EndUser: "u", CallID: "sweep",
		Category: memory.Preference, Content: "偏好无糖茶"}); err != nil {
		t.Fatal(err)
	}
	rows, err := core.Memory.List(ctx, "demo", "u", "", "", true, 10)
	if err != nil || len(rows) != 3 {
		t.Fatalf("写入清扫后所有者历史应保留另一条链与新写入：%d，%v", len(rows), err)
	}
	for _, id := range []string{"old", "middle", "expired-health"} {
		if _, err := stores.Memories.Get(ctx, "u", id); !errors.Is(err, memory.ErrNotFound) {
			t.Fatalf("清扫残留 %s：%v", id, err)
		}
	}
	server := &httpapi.Server{Service: core.Service, Memory: core.Memory}
	w := httptest.NewRecorder()
	server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/v1/end_users/u/consents/health?business_line=demo&purge=true", nil))
	var status service.ConsentStatus
	if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil || w.Code != http.StatusOK || status.Purged == nil || *status.Purged != 2 {
		t.Fatalf("撤回并清除 = %d %s，%v", w.Code, w.Body.String(), err)
	}
	rows, err = core.Memory.List(ctx, "demo", "u", "", "", true, 10)
	if err != nil || len(rows) != 1 || rows[0].Content != "偏好无糖茶" {
		t.Fatalf("撤回后历史 = %d，%v", len(rows), err)
	}
}

// TestConsentHTTP：业务线服务端登记与撤回 EndUser 对健康信息的单独同意（ADR-0022 修订）。只接受服务令牌；登记之后健康信息
// 才能写入，撤回立即停止，purge 一并删除；注销账号删除同意记录，之后的登记按删除屏障返回 404。
func TestConsentHTTP(t *testing.T) {
	e := newAuthzFixture(t)
	h := e.api.Handler()
	ctx := context.Background()
	token := e.token(t, "demo/", time.Hour)
	userToken := e.token(t, "demo/u1", time.Hour)
	path := "/v1/end_users/u1/consents/health"
	request := func(method, path, tok string, want int) string {
		t.Helper()
		w := serveConsentRequest(h, method, path, tok)
		if w.Code != want {
			t.Fatalf("%s %s = %d %s, want %d", method, path, w.Code, w.Body, want)
		}
		return w.Body.String()
	}
	var calls int
	saveHealth := func() error {
		calls++
		_, err := e.api.Memory.Save(ctx, memory.SaveRequest{BusinessLine: "demo", EndUser: "u1", CallID: "health-" + string(rune('a'+calls)),
			Category: memory.Health, Content: "对青霉素过敏"})
		return err
	}
	if err := saveHealth(); !errors.Is(err, memory.ErrRejected) {
		t.Fatalf("health saved before consent: %v", err)
	}
	request("PUT", path, userToken, http.StatusForbidden)
	request("DELETE", path, userToken, http.StatusForbidden)
	request("PUT", "/v1/end_users/u1/consents/Finance", token, http.StatusBadRequest)
	request("PUT", path+"?business_line=other", token, http.StatusForbidden)
	request("PUT", path, e.token(t, "other/", time.Hour), http.StatusBadRequest) // other 未开启健康信息
	request("DELETE", path+"?purge=maybe", token, http.StatusBadRequest)
	var status struct {
		Kind      string     `json:"kind"`
		GrantedAt *time.Time `json:"granted_at"`
		Purged    *int       `json:"purged"`
	}
	body := request("PUT", path, token, http.StatusOK)
	if err := json.Unmarshal([]byte(body), &status); err != nil || status.Kind != "health" || status.GrantedAt == nil {
		t.Fatalf("consent response: %s, %v", body, err)
	}
	first := *status.GrantedAt
	// 重复登记保留最初的同意时间。
	time.Sleep(2 * time.Millisecond)
	status.GrantedAt = nil
	body = request("PUT", path, token, http.StatusOK)
	if err := json.Unmarshal([]byte(body), &status); err != nil || status.GrantedAt == nil || !status.GrantedAt.Equal(first) {
		t.Fatalf("repeated consent response: %s, %v; want granted_at %v", body, err, first)
	}
	if err := saveHealth(); err != nil {
		t.Fatalf("health rejected after consent: %v", err)
	}
	// 撤回（不清除）：立即停止写入与检索，已有的保留。
	status = struct {
		Kind      string     `json:"kind"`
		GrantedAt *time.Time `json:"granted_at"`
		Purged    *int       `json:"purged"`
	}{}
	body = request("DELETE", path, token, http.StatusOK)
	if err := json.Unmarshal([]byte(body), &status); err != nil || status.Kind != "health" || status.GrantedAt != nil || status.Purged != nil {
		t.Fatalf("withdrawal response: %s, %v", body, err)
	}
	if err := saveHealth(); !errors.Is(err, memory.ErrRejected) {
		t.Fatalf("health saved after withdrawal: %v", err)
	}
	if hits, err := e.api.Memory.Search(ctx, "u1", "demo", "", 10); err != nil || len(hits) != 1 || hits[0].Category == memory.Health {
		t.Fatalf("search after withdrawal: %+v, %v", hits, err)
	}
	if listed, err := e.api.Memory.List(ctx, "demo", "u1", memory.Health, "", false, 10); err != nil || len(listed) != 1 {
		t.Fatalf("withdrawal deleted health memories: %+v, %v", listed, err)
	}
	// 撤回并清除：健康 Memory 删除，其他类别保留。
	body = request("DELETE", path+"?purge=true", token, http.StatusOK)
	if err := json.Unmarshal([]byte(body), &status); err != nil || status.Purged == nil || *status.Purged != 1 {
		t.Fatalf("purge response: %s, %v", body, err)
	}
	if listed, err := e.api.Memory.List(ctx, "demo", "u1", "", "", true, 10); err != nil || len(listed) != 1 || listed[0].Category == memory.Health {
		t.Fatalf("after purge: %+v, %v", listed, err)
	}
	// 注销账号删除同意记录；屏障期间的登记返回 404。
	request("PUT", path, token, http.StatusOK)
	request("DELETE", "/v1/end_users/u1", token, http.StatusAccepted)
	if at, err := e.api.Service.Consents.Get(ctx, "demo", "u1", consent.Health); err != nil || !at.IsZero() {
		t.Fatalf("account deletion left consent: %v, %v", at, err)
	}
	request("PUT", path, token, http.StatusNotFound)
}

func TestSensitiveConsentHTTP(t *testing.T) {
	e := newAuthzFixture(t)
	h := e.api.Handler()
	const kind consent.Kind = "finance:credit_report.v2"
	path := "/v1/end_users/u1/consents/" + string(kind)
	// other 未开启健康信息，仍可管理自定义类别。
	token := e.token(t, "other/", time.Hour)
	request := func(method, path, tok string, want int) service.ConsentStatus {
		t.Helper()
		w := serveConsentRequest(h, method, path, tok)
		if w.Code != want {
			t.Fatalf("%s %s = %d %s, want %d", method, path, w.Code, w.Body, want)
		}
		var status service.ConsentStatus
		if want == http.StatusOK {
			if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil || status.Kind != kind || status.Purged != nil {
				t.Fatalf("consent response = %s, %v", w.Body, err)
			}
		}
		return status
	}
	request(http.MethodPut, path, e.token(t, "other/u1", time.Hour), http.StatusForbidden)
	request(http.MethodPut, path+"?business_line=demo", token, http.StatusForbidden)
	request(http.MethodPut, "/v1/end_users/u1/consents/finance%2Fcredit", token, http.StatusBadRequest)
	if status := request(http.MethodPut, path, token, http.StatusOK); status.GrantedAt == nil {
		t.Fatal("grant did not return granted_at")
	}
	request(http.MethodDelete, path+"?purge=true", token, http.StatusBadRequest)
	if at, err := e.api.Service.GetAuthoritativeConsent(context.Background(), "other", "u1", kind); err != nil || at.IsZero() {
		t.Fatalf("rejected purge changed consent: %v, %v", at, err)
	}
	if status := request(http.MethodDelete, path+"?purge=false", token, http.StatusOK); status.GrantedAt != nil {
		t.Fatal("withdrawal returned granted_at")
	}
	if at, err := e.api.Service.GetAuthoritativeConsent(context.Background(), "other", "u1", kind); err != nil || !at.IsZero() {
		t.Fatalf("withdrawal left consent: %v, %v", at, err)
	}
}

func TestConsentHTTPDevelopmentBusinessLine(t *testing.T) {
	e := newAuthzFixture(t)
	h := (&httpapi.Server{Service: e.api.Service, Memory: e.api.Memory}).Handler()
	for _, tc := range []struct {
		method string
		path   string
		want   int
	}{
		{"PUT", "/v1/end_users/u1/consents/health", 400},
		{"PUT", "/v1/end_users/u1/consents/health?business_line=demo", 200},
		{"PUT", "/v1/end_users/u1/consents/health?business_line=other", 400},
		{"DELETE", "/v1/end_users/u1/consents/health", 400},
		{"DELETE", "/v1/end_users/u1/consents/health?business_line=demo&purge=true", 200},
	} {
		w := serveConsentRequest(h, tc.method, tc.path, "")
		if w.Code != tc.want {
			t.Fatalf("%s %s = %d, want %d", tc.method, tc.path, w.Code, tc.want)
		}
	}
}

func serveConsentRequest(h http.Handler, method, path, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}
