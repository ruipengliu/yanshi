package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"yanshi/internal/eval"
)

func TestEvalWithCustomProviderModelReference(t *testing.T) {
	write := func(path, content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"openrouter", "gemini-gw"} {
		t.Run(name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Model string `json:"model"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != "vendor/chat" || r.URL.Path != "/v1/chat/completions" || r.URL.Query().Get("route") != "test" {
					t.Errorf("upstream request: %+v %s, %v", req, r.URL, err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello gateway\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			}))
			defer upstream.Close()

			config, agents, shots, suite, out := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
			providers := filepath.Join(config, "providers.yaml")
			write(providers, fmt.Sprintf("providers:\n  - name: %s\n    base_url: %s/v1?route=test\n", name, upstream.URL))
			write(filepath.Join(shots, "brief.yaml"), "name: brief\nversion: \"1\"\nmodel: echo/original\ninstructions: Summarize\ninput: {max_chars: 100}\nmax_output_tokens: 20\nconcurrency: 1\n")
			write(filepath.Join(suite, "test.yaml"), "name: custom-provider\noneshot: brief\ntrials: 1\nturns:\n  - input: hello\n    expect: {reply_contains: [hello gateway]}\n")

			ref := name + "/vendor/chat"
			err := evalCmd([]string{"-providers", providers, "-model", ref, "-agents", agents, "-oneshots", shots,
				"-suite", suite, "-out", out, "-sandbox=none", "-embedding-model=", "-parallel=1"})
			if err != nil {
				t.Fatal(err)
			}
			files, err := filepath.Glob(filepath.Join(out, "*", "report.json"))
			if err != nil || len(files) != 1 {
				t.Fatalf("report files = %v, %v", files, err)
			}
			report, err := eval.LoadReport(files[0])
			if err != nil {
				t.Fatal(err)
			}
			if len(report.Cases) != 1 || report.Cases[0].Passed != 1 {
				t.Fatalf("evaluation results: %+v", report.Cases)
			}
			if report.ModelOverride != ref || len(report.Provenance) != 1 || report.Provenance[0].Endpoints[name] != upstream.URL+"/v1" {
				t.Fatalf("report model = %q, provenance = %+v", report.ModelOverride, report.Provenance)
			}
		})
	}
}

func TestEvalReportRedactsCustomProviderConnectionFailure(t *testing.T) {
	upstream := httptest.NewTLSServer(http.NotFoundHandler())
	upstream.Close()
	base := strings.Replace(upstream.URL, "https://", "https://fixture-user%2Ffixture-name:fixture-pass%2Ffixture-word@", 1)
	write := func(path, text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	config, agents, shots, suite, out := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	providers := filepath.Join(config, "providers.yaml")
	write(providers, "providers:\n  - name: gateway\n    base_url: "+base+"/v1?token=fixture-query\n")
	write(filepath.Join(agents, "assistant.yaml"), "name: assistant\nversion: '1'\nmodel: echo/chat\ninstructions: Test\n")
	write(filepath.Join(suite, "test.yaml"), "name: judge-error\nagent: assistant\ntrials: 1\nturns:\n  - input: hello\n    expect: {judge: judge the reply}\n")

	if err := evalCmd([]string{"-providers", providers, "-judge", "gateway/chat", "-agents", agents, "-oneshots", shots,
		"-suite", suite, "-out", out, "-sandbox=none", "-embedding-model=", "-parallel=1"}); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(out, "*", "report.json"))
	if err != nil || len(files) != 1 {
		t.Fatalf("report files = %v, %v", files, err)
	}
	payload, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(payload, []byte("judge error:")) || !bytes.Contains(payload, []byte("connection refused")) {
		t.Fatal("expected report.json to retain the scoring connection failure")
	}
	for _, fragment := range []string{"fixture-user", "fixture-name", "fixture-pass", "fixture-word", "fixture-query", "token="} {
		if bytes.Contains(payload, []byte(fragment)) {
			t.Fatal("report.json exposed a scoring endpoint credential fragment")
		}
	}
	if !bytes.Contains(payload, []byte(upstream.URL+"/v1/chat/completions")) {
		t.Fatal("report.json did not retain the sanitized scoring request address")
	}
}
