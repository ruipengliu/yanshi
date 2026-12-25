package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
)

func TestConsentHTTP(t *testing.T) {
	e := newAuthzFixture(t)
	h := e.api.Handler()
	ctx := context.Background()
	token := e.token(t, "demo/", time.Hour)
	userToken := e.token(t, "demo/u1", time.Hour)
	path := "/v2/end_users/u1/consents/health"
	request := func(method, path, tok string, want int) string {
		t.Helper()
		w := serveConsentRequest(h, method, path, tok)
		if w.Code != want {
			t.Fatalf("%s %s = %d %s, want %d", method, path, w.Code, w.Body, want)
		}
		return w.Body.String()
	}
	request("PUT", path, userToken, http.StatusForbidden)
	request("DELETE", path, userToken, http.StatusForbidden)
	request("PUT", "/v2/end_users/u1/consents/Finance", token, http.StatusBadRequest)
	request("PUT", path+"?business_line=other", token, http.StatusForbidden)
	request("PUT", path, e.token(t, "other/", time.Hour), http.StatusBadRequest)
	request("DELETE", path+"?purge=maybe", token, http.StatusBadRequest)
	request("DELETE", path+"?purge=true", token, http.StatusBadRequest)

	var status struct {
		Kind      string     `json:"kind"`
		GrantedAt *time.Time `json:"granted_at"`
	}
	body := request("PUT", path, token, http.StatusOK)
	if err := json.Unmarshal([]byte(body), &status); err != nil || status.Kind != "health" || status.GrantedAt == nil {
		t.Fatalf("consent response: %s, %v", body, err)
	}
	first := *status.GrantedAt
	time.Sleep(2 * time.Millisecond)
	status.GrantedAt = nil
	body = request("PUT", path, token, http.StatusOK)
	if err := json.Unmarshal([]byte(body), &status); err != nil || status.GrantedAt == nil || !status.GrantedAt.Equal(first) {
		t.Fatalf("repeated consent response: %s, %v; want granted_at %v", body, err, first)
	}
	status.GrantedAt = nil
	body = request("DELETE", path, token, http.StatusOK)
	if err := json.Unmarshal([]byte(body), &status); err != nil || status.Kind != "health" || status.GrantedAt != nil {
		t.Fatalf("withdrawal response: %s, %v", body, err)
	}
	request("PUT", path, token, http.StatusOK)
	request("DELETE", "/v2/end_users/u1", token, http.StatusAccepted)
	if at, err := e.api.Service.Consents.Get(ctx, "demo", "u1", consent.Kind("health")); err != nil || !at.IsZero() {
		t.Fatalf("account deletion left consent: %v, %v", at, err)
	}
	request("PUT", path, token, http.StatusNotFound)
}

func TestSensitiveConsentHTTP(t *testing.T) {
	e := newAuthzFixture(t)
	h := e.api.Handler()
	const kind consent.Kind = "finance:credit_report.v2"
	path := "/v2/end_users/u1/consents/" + string(kind)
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
	request(http.MethodPut, "/v2/end_users/u1/consents/finance%2Fcredit", token, http.StatusBadRequest)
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
	h := (&httpapi.Server{Service: e.api.Service}).Handler()
	for _, tc := range []struct {
		method string
		path   string
		want   int
	}{
		{"PUT", "/v2/end_users/u1/consents/health", 400},
		{"PUT", "/v2/end_users/u1/consents/health?business_line=demo", 200},
		{"PUT", "/v2/end_users/u1/consents/health?business_line=other", 400},
		{"DELETE", "/v2/end_users/u1/consents/health", 400},
		{"DELETE", "/v2/end_users/u1/consents/health?business_line=demo", 200},
		{"DELETE", "/v2/end_users/u1/consents/health?business_line=demo&purge=true", 400},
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
