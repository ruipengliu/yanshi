package cli_test

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/platform/model"
)

func TestLoadProviders(t *testing.T) {
	t.Setenv("YANSHI_TEST_OPENROUTER_KEY", "test-key")
	file := providerFile(t, `providers:
  - name: openrouter
    base_url: https://openrouter.example/v1
    api_key_env: YANSHI_TEST_OPENROUTER_KEY
    headers: {X-Caller: yanshi}
    effort_suffixes: {fast: minimal}
    concurrency: 1
    min_background: 0
    rps: 2.5
    timeout: 3s
  - name: gemini-gw
    base_url: http://gemini.example/v1
    concurrency: 9
`)
	providers, err := cli.LoadProviders(file)
	if err != nil {
		t.Fatal(err)
	}
	if got := providers.GuardedNames(); !slices.Equal(got, []string{"bench", "openai", "anthropic", "gemini", "ollama", "local", "openrouter", "gemini-gw"}) {
		t.Fatalf("guarded names = %v", got)
	}
	limits, err := providers.ModelLimits(cli.DefaultModelLimits, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := cli.DefaultModelLimits
	want.MaxConcurrency, want.MinBackground, want.RPS, want.Timeout = 1, 0, 2.5, 3*time.Second
	if limits["openrouter"] != want {
		t.Fatalf("openrouter limits = %+v, want %+v", limits["openrouter"], want)
	}
	want = cli.DefaultModelLimits
	want.MaxConcurrency, want.MinBackground = 9, 2
	if limits["gemini-gw"] != want {
		t.Fatalf("gemini-gw limits = %+v, want %+v", limits["gemini-gw"], want)
	}
}

func TestLoadProvidersRejectsInvalidConfiguration(t *testing.T) {
	const valid = "  - name: openrouter\n    base_url: https://openrouter.example/v1\n"
	t.Setenv("YANSHI_TEST_PROVIDER_KEY_EMPTY", "")
	for _, tc := range []struct {
		name, entry, provider, want string
	}{
		{"empty name", "  - name: ''\n    base_url: https://x.example\n", `""`, "name must"},
		{"duplicate", valid + valid, "openrouter", "duplicate"},
		{"invalid scheme", "  - name: openrouter\n    base_url: ftp://x.example\n", "openrouter", "http(s) URL"},
		{"missing host", "  - name: openrouter\n    base_url: https:///v1\n", "openrouter", "http(s) URL"},
		{"invalid host", "  - name: openrouter\n    base_url: https://not a host/v1\n", "openrouter", "http(s) URL"},
		{"missing key", valid + "    api_key_env: YANSHI_TEST_PROVIDER_KEY_UNSET\n", "openrouter", "YANSHI_TEST_PROVIDER_KEY_UNSET"},
		{"empty key", valid + "    api_key_env: YANSHI_TEST_PROVIDER_KEY_EMPTY\n", "openrouter", "YANSHI_TEST_PROVIDER_KEY_EMPTY"},
		{"unknown field", valid + "    conccurrency: 3\n", "openrouter", "field conccurrency"},
		{"second entry unknown field", valid + "  - name: gemini-gw\n    typo: true\n", "gemini-gw", "field typo"},
		{"negative concurrency", valid + "    concurrency: -1\n", "openrouter", "concurrency"},
		{"negative minimum", valid + "    min_background: -1\n", "openrouter", "min_background"},
		{"infinite rps", valid + "    rps: .inf\n", "openrouter", "rps"},
		{"nan rps", valid + "    rps: .nan\n", "openrouter", "rps"},
		{"negative timeout", valid + "    timeout: -1s\n", "openrouter", "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testInvalidProviders(t, "providers:\n"+tc.entry, tc.provider, tc.want)
		})
	}
	for _, name := range []string{"bench", "openai", "anthropic", "gemini", "ollama", "local", "echo", "script", "codex"} {
		t.Run("reserved "+name, func(t *testing.T) {
			testInvalidProviders(t, "providers:\n  - name: "+name+"\n    base_url: https://x.example\n", name, "reserved")
		})
	}
	t.Run("unknown root field", func(t *testing.T) {
		testInvalidProviders(t, "providers: []\nextra: true\n", "", "field extra")
	})
	t.Run("second document", func(t *testing.T) {
		testInvalidProviders(t, "providers: []\n---\nproviders: []\n", "", "one YAML document")
	})
}

func testInvalidProviders(t *testing.T, body, provider, want string) {
	t.Helper()
	file := providerFile(t, body)
	_, err := cli.LoadProviders(file)
	if err == nil || !strings.Contains(err.Error(), file) || !strings.Contains(err.Error(), provider) || !strings.Contains(err.Error(), want) {
		t.Fatalf("LoadProviders error = %v, want file path, provider %q and %q", err, provider, want)
	}
}

func providerFile(t *testing.T, body string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "providers.yaml")
	if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestLoadProvidersRejectsReservedOrDuplicateHeaders(t *testing.T) {
	const entry = "providers:\n  - name: openrouter\n    base_url: https://example.test\n"
	for _, name := range []string{"aUtHoRiZaTiOn", "Content-type", "ACCEPT", "content-LENGTH", "host"} {
		t.Run(name, func(t *testing.T) {
			testInvalidProviders(t, entry+"    headers: {"+name+": demo}\n", "openrouter", "reserved header")
		})
	}
	t.Run("case insensitive duplicate", func(t *testing.T) {
		testInvalidProviders(t, entry+"    headers: {X-Tag: one, x-tag: two}\n", "openrouter", "duplicate header")
	})
}

func TestLoadProvidersKeepsYAMLValuesOutOfErrors(t *testing.T) {
	const marker = "sk-secret-xyz"
	for _, c := range []struct {
		body, line, field string
	}{
		{"providers:\n  - name: first\n    base_url: https://example.test\n  - name: openrouter\n    base_url: https://example.test\n    headers: " + marker + "\n", "line 6", "headers"},
		{"providers: " + marker + "\n", "line 1", "providers"},
	} {
		file := providerFile(t, c.body)
		_, err := cli.LoadProviders(file)
		if err == nil || !strings.Contains(err.Error(), file) || !strings.Contains(err.Error(), c.line) || !strings.Contains(err.Error(), c.field) {
			t.Fatal("expected error with file, original line and field")
		}
		if strings.Contains(err.Error(), marker) {
			t.Fatal("error exposed the raw YAML value")
		}
		if c.field == "headers" && !strings.Contains(err.Error(), "openrouter") && !strings.Contains(err.Error(), "provider #2") {
			t.Fatal("expected original provider name or ordinal")
		}
	}
}

func TestLoadProvidersRejectsExplicitEmptyAPIKeyEnv(t *testing.T) {
	for _, value := range []string{"", " null", " \"\""} {
		t.Run("value="+value, func(t *testing.T) {
			testInvalidProviders(t, "providers:\n  - name: openrouter\n    base_url: https://example.test\n    api_key_env:"+value+"\n",
				"openrouter", "api_key_env")
		})
	}
}

func TestCustomProviderTransportErrorsRedactURL(t *testing.T) {
	upstream := httptest.NewTLSServer(http.NotFoundHandler())
	upstream.Close()
	base := strings.Replace(upstream.URL, "https://", "https://fixture-user%2Ffixture-name:fixture-pass%2Ffixture-word@", 1)
	path := providerFile(t, "providers:\n  - name: gateway\n    base_url: "+base+"/v1?token=fixture-query\n")
	providers, err := cli.LoadProviders(path)
	if err != nil {
		t.Fatal(err)
	}
	gw := providers.Gateway(slog.New(slog.DiscardHandler), model.Limits{}, nil, nil)
	for _, tc := range []struct {
		name, endpoint string
		call           func() error
	}{
		{"chat", "/v1/chat/completions", func() error {
			_, err := gw.Generate(t.Context(), &model.Request{Model: "gateway/chat"}, nil)
			return err
		}},
		{"embedding", "/v1/embeddings", func() error {
			_, err := gw.Embed(t.Context(), "gateway/embedding", []string{"sample"})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call()
			var urlErr *url.Error
			if !errors.As(err, &urlErr) {
				t.Fatal("expected a connection error")
			}
			for _, fragment := range []string{"fixture-user", "fixture-name", "fixture-pass", "fixture-word", "fixture-query", "token="} {
				if strings.Contains(err.Error(), fragment) {
					t.Fatal("connection error exposed a URL credential fragment")
				}
			}
			if urlErr.URL != upstream.URL+tc.endpoint {
				t.Fatal("connection error did not retain the sanitized request address")
			}
		})
	}
}

func TestModelProvidersDoNotFollowRedirects(t *testing.T) {
	var targetRequests atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetRequests.Add(1)
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer target.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("bad-location") {
			w.Header().Set("Location", "http://bad host/path?token=fixture-redirect")
		} else {
			w.Header().Set("Location", target.URL+"?token=fixture-redirect")
		}
		w.Header().Set("X-Request-Id", "fixture-redirect")
		w.WriteHeader(http.StatusFound)
	}))
	defer upstream.Close()

	t.Setenv("YANSHI_LOCAL_BASE_URL", upstream.URL)
	t.Setenv("YANSHI_LOCAL_API_KEY", "fixture-local")
	t.Setenv("OLLAMA_HOST", upstream.URL)
	t.Setenv("OLLAMA_API_KEY", "fixture-ollama")
	for _, key := range []string{"ANTHROPIC", "GEMINI", "OPENAI"} {
		t.Setenv(key+"_BASE_URL", upstream.URL)
		t.Setenv(key+"_API_KEY", "fixture-header")
	}
	providers, err := cli.LoadProviders(providerFile(t, "providers:\n  - name: gateway\n    base_url: "+
		upstream.URL+"?token=fixture-query\n    headers: {X-API-Key: fixture-header}\n  - name: bad-location\n    base_url: "+upstream.URL+"?bad-location=1\n"))
	if err != nil {
		t.Fatal(err)
	}
	gw := providers.Gateway(slog.New(slog.DiscardHandler), model.Limits{}, nil, nil)
	for _, name := range []string{"gateway", "bad-location", "local", "anthropic", "gemini", "openai", "ollama"} {
		_, err := gw.Generate(t.Context(), &model.Request{Model: name + "/chat"}, nil)
		var pe *model.ProviderError
		if !errors.As(err, &pe) || pe.Status != http.StatusFound || targetRequests.Load() != 0 {
			t.Fatalf("%s must return HTTP 302 without contacting the redirect target", name)
		}
		if strings.Contains(err.Error(), "fixture-") {
			t.Fatal("redirect error exposed URL credentials")
		}
	}
}

func TestSpeechRejectsProviderRedirects(t *testing.T) {
	var forwarded atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		forwarded.Add(1)
		_, _ = fmt.Fprint(w, `{"text":"unexpected"}`)
	}))
	defer target.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != "fixture-query" {
			t.Error("lost the configured query")
		}
		w.Header().Set("Location", target.URL+"?token=fixture-redirect")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer upstream.Close()
	t.Setenv("YANSHI_LOCAL_BASE_URL", upstream.URL+"/v1?token=fixture-query")
	t.Setenv("YANSHI_LOCAL_API_KEY", "fixture-local")
	provider, err := (cli.Providers{}).Speech("local/asr", "local/tts", "")
	if err != nil {
		t.Fatal(err)
	}
	_, _, asr := provider.Recognize(t.Context(), []byte("private-audio"))
	_, _, tts := provider.Synthesize(t.Context(), "private-text")
	for _, failure := range []error{asr, tts} {
		var pe *model.ProviderError
		if !errors.As(failure, &pe) || pe.Status != http.StatusTemporaryRedirect || strings.Contains(failure.Error(), "fixture-") {
			t.Error("expected sanitized redirect rejection")
		}
	}
	if n := forwarded.Load(); n != 0 {
		t.Errorf("secondary endpoint received %d requests", n)
	}
}
