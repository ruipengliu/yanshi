package model_test

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/model"
)

type modelTransport func(*http.Request) (*http.Response, error)

func (f modelTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestProviderBindsDestination(t *testing.T) {
	var calls int
	cause := errors.New("private-transport")
	transport := modelTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		if req.GetBody != nil || req.URL.Host != "model.test" || req.URL.EscapedPath() != "/v1/models/a%2Fb" ||
			req.URL.Query().Get("alt") != "sse" || req.URL.Query().Get("key") != "private-key" {
			t.Error("transport received a replayable request or lost the configured destination")
		}
		return nil, cause
	})
	client := &http.Client{Transport: transport}
	endpoint := model.HTTPEndpoint{BaseURL: "https://private-user@model.test/v1/?key=private-key", Client: client}
	for _, path := range []string{"//other.test/text", "https://other.test/text", "/text?mode=%xx", "/models/a%2Fb?alt=sse"} {
		resp, err := endpoint.Post(t.Context(), path, "test", nil, strings.NewReader("private-request"))
		if resp != nil || err == nil || strings.Contains(err.Error(), "private-") {
			t.Errorf("unprotected error for %s", path)
		}
		if strings.HasPrefix(path, "/models/") {
			var u *url.Error
			if !errors.Is(err, cause) || !errors.As(err, &u) || u.URL != "https://model.test/v1/models/a%2Fb" || !model.Retryable(err) {
				t.Error("transport classification or endpoint changed")
			}
		}
	}
	if calls != 1 {
		t.Fatalf("unexpected transport attempts: %d", calls)
	}
}
