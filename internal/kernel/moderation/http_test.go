package moderation

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHTTPAllowAndBlock(t *testing.T) {
	var seenBody map[string]any
	var seenAuth string
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		seenAuth = r.Header.Get("Authorization")
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &seenBody); err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(seenBody["text"].(string), "unsafe") {
			_, _ = w.WriteString(`{"block":true,"labels":["unsafe_topic"]}`)
		} else {
			_, _ = w.WriteString(`{"block":false,"labels":[]}`)
		}
		return w.Result(), nil
	})}

	mod := HTTP{
		URL:     "https://mod.example.test/check",
		Headers: map[string]string{"Authorization": "Bearer secret-token"},
		Client:  client,
	}

	v, err := Check(context.Background(), mod, ForOutput("biz", "ses_secret_id", "hello world"))
	if err != nil || v.Block || seenAuth != "Bearer secret-token" {
		t.Fatalf("allow verdict=%+v err=%v auth=%q", v, err, seenAuth)
	}
	if _, leaked := seenBody["session_id"]; leaked {
		t.Fatalf("moderation request leaked session_id: %+v", seenBody)
	}
	if seenBody["stage"] != "output" || seenBody["business_line"] != "biz" {
		t.Fatalf("unexpected request body: %+v", seenBody)
	}

	v, err = Check(context.Background(), mod, ForOutput("biz", "ses_secret_id", "contains unsafe text"))
	if err != nil || !v.Block || !slices.Equal(v.Labels, []string{"unsafe_topic"}) {
		t.Fatalf("block verdict=%+v err=%v", v, err)
	}
}

func TestHTTPUnavailableCases(t *testing.T) {
	cases := map[string]func(*http.Request) (*http.Response, error){
		"empty_url": nil,
		"status_503": func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.WriteString("backend error")
			return w.Result(), nil
		},
		"invalid_json": func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			_, _ = w.WriteString("{bad json")
			return w.Result(), nil
		},
		"unknown_field": func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			_, _ = w.WriteString(`{"block":false,"extra":1}`)
			return w.Result(), nil
		},
		"missing_block": func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			_, _ = w.WriteString(`{"labels":["ok"]}`)
			return w.Result(), nil
		},
		"null_block": func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			_, _ = w.WriteString(`{"block":null,"labels":[]}`)
			return w.Result(), nil
		},
		"redirect": func(*http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			http.Redirect(w, httptest.NewRequest("GET", "/", nil), "https://other.invalid", http.StatusFound)
			return w.Result(), nil
		},
		"timeout": func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		},
	}

	for name, rt := range cases {
		t.Run(name, func(t *testing.T) {
			mod := HTTP{
				URL:     "https://secret-mod.example.test/v1",
				Timeout: 10 * time.Millisecond,
			}
			if name == "empty_url" {
				mod.URL = ""
			} else {
				mod.Client = &http.Client{
					CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
					Transport:     roundTripFunc(rt),
				}
			}
			_, err := Check(context.Background(), mod, ForOutput("biz", "ses_1", "sensitive user text"))
			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("expected ErrUnavailable, got %v", err)
			}
			if strings.Contains(err.Error(), "secret-mod.example.test") || strings.Contains(err.Error(), "sensitive user text") {
				t.Fatalf("error leaked sensitive info: %v", err)
			}
		})
	}
}

func TestHTTPRejectsUncheckedMediaFailClosed(t *testing.T) {
	called := false
	mod := HTTP{
		URL: "https://mod.example.test/check",
		Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			called = true
			w := httptest.NewRecorder()
			_, _ = w.WriteString(`{"block":false,"labels":[]}`)
			return w.Result(), nil
		})},
	}
	for name, req := range map[string]Request{
		"image": {Stage: Output, BusinessLine: "biz", Text: "look", Images: []Image{{ArtifactID: "art_1", MimeType: "image/png"}}},
		"audio": {Stage: Output, BusinessLine: "biz", Text: "listen", Audio: []Audio{{ArtifactID: "art_2", MimeType: "audio/wav"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Check(context.Background(), mod, req); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("expected ErrUnavailable for %s, got %v", name, err)
			}
			if called {
				t.Fatalf("expected HTTP endpoint not to be called for unsupported %s media", name)
			}
		})
	}
}
