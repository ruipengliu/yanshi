package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"yanshi/internal/agent/agentdef"
	"yanshi/internal/commandconfig"
	"yanshi/internal/model"
)

const customProviderToolStream = `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"tool-1","type":"function","function":{"name":"clock_now","arguments":"{\"tz\":"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"UTC\"}"}}]},"finish_reason":"tool_calls"}]}

data: {"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3,"prompt_tokens_details":{"cached_tokens":5}}}

data: [DONE]

`

func TestCustomProvidersIndependentLimitsStreamingUsageAndCancellation(t *testing.T) {
	names := []string{"openrouter", "gemini-gw"}
	type endpoint struct {
		url                string
		started, cancelled chan struct{}
	}
	endpoints := make(map[string]endpoint)
	for _, name := range names {
		e := endpoint{started: make(chan struct{}, 8), cancelled: make(chan struct{}, 8)}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			wantAuth := ""
			if name == "openrouter" {
				wantAuth = "Bearer test-openrouter-key"
			}
			if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != wantAuth || r.Header.Get("X-Gateway") != name {
				t.Errorf("%s request: path=%q auth=%q header=%q", name, r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("X-Gateway"))
			}
			var req struct {
				Model           string `json:"model"`
				ReasoningEffort string `json:"reasoning_effort"`
				StreamOptions   struct {
					IncludeUsage bool `json:"include_usage"`
				} `json:"stream_options"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			switch req.Model {
			case "hold":
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"started\"}}]}\n\n")
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				e.cancelled <- struct{}{}
			case "vendor/chat":
				if req.ReasoningEffort != "minimal" || !req.StreamOptions.IncludeUsage {
					t.Errorf("%s request settings: %+v", name, req)
				}
				fmt.Fprint(w, customProviderToolStream)
			default:
				t.Errorf("%s received unexpected model %q", name, req.Model)
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		t.Cleanup(srv.Close)
		e.url = srv.URL
		endpoints[name] = e
	}
	path := customProvidersFile(t, endpoints[names[0]].url, endpoints[names[1]].url)
	providers, err := commandconfig.LoadProviders(path)
	if err != nil {
		t.Fatal(err)
	}
	fs := flag.NewFlagSet("model-limits", flag.ContinueOnError)
	var specs multiFlag
	fs.Var(&specs, "model-limit", "")
	if err := fs.Parse([]string{
		"-model-limit", "openrouter:concurrency=1,min-background=0",
		"-model-limit", "gemini-gw:concurrency=2",
	}); err != nil {
		t.Fatal(err)
	}
	defaults := commandconfig.DefaultModelLimits
	limits, err := providers.ModelLimits(defaults, false, specs)
	if err != nil {
		t.Fatal(err)
	}
	gw := providers.Gateway(slog.New(slog.DiscardHandler), defaults, limits, nil)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type call struct {
		cancel context.CancelFunc
		done   chan error
	}
	active := make(map[string][]call)
	for _, target := range []struct {
		name string
		max  int
	}{{"openrouter", 1}, {"gemini-gw", 2}} {
		e := endpoints[target.name]
		for range target.max {
			callCtx, stop := context.WithCancel(ctx)
			c := call{cancel: stop, done: make(chan error, 1)}
			active[target.name] = append(active[target.name], c)
			go func() {
				_, err := gw.Generate(callCtx, &model.Request{Model: target.name + "/hold"}, func(model.Delta) {
					e.started <- struct{}{}
				})
				c.done <- err
			}()
			select {
			case <-e.started:
			case err := <-c.done:
				t.Fatalf("%s failed before streaming: %v", target.name, err)
			case <-ctx.Done():
				t.Fatalf("%s stream did not start: %v", target.name, ctx.Err())
			}
		}
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			req := &model.Request{Model: name + "/vendor/chat:fast"}
			wait, stop := context.WithTimeout(ctx, 50*time.Millisecond)
			_, err := gw.Generate(wait, req, nil)
			stop()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("saturated %s limit: %v", name, err)
			}
			// 中途取消一条流，确认上游停止且同一供应商能立即重用名额。
			c := active[name][0]
			c.cancel()
			select {
			case err := <-c.done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled stream: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("client stream did not cancel")
			}
			select {
			case <-endpoints[name].cancelled:
			case <-ctx.Done():
				t.Fatal("upstream request did not cancel")
			}
			resp, err := gw.Generate(ctx, req, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].GetCallId() != "tool-1" ||
				resp.ToolCalls[0].GetCapability() != "clock_now" || resp.ToolCalls[0].GetArgumentsJson() != `{"tz":"UTC"}` {
				t.Fatalf("streamed tool calls: %v", resp.ToolCalls)
			}
			if resp.Usage.GetInputTokens() != 7 || resp.Usage.GetOutputTokens() != 3 || resp.Usage.GetCachedInputTokens() != 5 {
				t.Fatalf("reported usage: %v", resp.Usage)
			}
		})
	}
}

func TestServeListsCustomProvidersForUnknownModelLimit(t *testing.T) {
	path := customProvidersFile(t, "https://openrouter.example", "https://gemini.example")
	err := serve([]string{"-providers", path, "-model-limit=typo:rps=1", "-agents=" + invalidModelAgentsDir(t)})
	if err == nil || !strings.Contains(err.Error(), `unknown guarded provider "typo" (bench | ark | tokenhub | local | openrouter | gemini-gw)`) {
		t.Fatalf("serve error = %v, want available providers", err)
	}
}

func TestServeRequiresPricesForCustomProviderModels(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("startup must not call the upstream")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer upstream.Close()
	path := customProvidersFile(t, upstream.URL, upstream.URL)
	agents := t.TempDir()
	for _, name := range []string{"openrouter", "gemini-gw"} {
		writeProviderTestConfig(t, filepath.Join(agents, name+".yaml"),
			fmt.Sprintf("name: %s\nversion: \"1\"\nmodel: %s/vendor/chat:fast\ninstructions: test\n", name, name))
	}
	for _, missing := range []string{"openrouter", "gemini-gw", ""} {
		t.Run("missing="+missing, func(t *testing.T) {
			prices := "models:\n"
			for _, name := range []string{"openrouter", "gemini-gw"} {
				if name != missing {
					prices += fmt.Sprintf("  %s/vendor/chat: {input: 1, output: 2}\n", name)
				}
			}
			pricing := filepath.Join(t.TempDir(), "pricing.yaml")
			writeProviderTestConfig(t, pricing, prices)
			empty := t.TempDir()
			err := serve([]string{"-providers", path, "-agents", agents, "-pricing", pricing, "-oneshots", empty,
				"-mcp", empty, "-loops", empty, "-roles=gateway", "-auth=none", "-storage=memory", "-injection-check=stop-before-listen"})
			if missing == "" {
				if err == nil || !strings.HasPrefix(err.Error(), "-injection-check") {
					t.Fatalf("expected startup to pass pricing and reach injection setup: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "has no price") || !strings.Contains(err.Error(), missing+"/vendor/chat:fast") ||
				!strings.Contains(err.Error(), pricing) {
				t.Fatalf("expected missing price for %s: %v", missing, err)
			}
		})
	}
}

func customProvidersFile(t *testing.T, openrouter, gemini string) string {
	t.Helper()
	t.Setenv("YANSHI_TEST_OPENROUTER_KEY", "test-openrouter-key")
	file := filepath.Join(t.TempDir(), "providers.yaml")
	writeProviderTestConfig(t, file, fmt.Sprintf(`providers:
  - name: openrouter
    base_url: %s/v1
    api_key_env: YANSHI_TEST_OPENROUTER_KEY
    headers: {X-Gateway: openrouter}
    effort_suffixes: {fast: minimal}
    concurrency: 8
  - name: gemini-gw
    base_url: %s/v1
    headers: {X-Gateway: gemini-gw}
    effort_suffixes: {fast: minimal}
    concurrency: 8
`, openrouter, gemini))
	return file
}

func writeProviderTestConfig(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCustomProviderPricingSuffixes(t *testing.T) {
	providers, err := commandconfig.LoadProviders(customProvidersFile(t, "http://localhost", "http://localhost"))
	if err != nil {
		t.Fatal(err)
	}
	agents, err := agentdef.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	prices := filepath.Join(t.TempDir(), "pricing.yaml")
	const basePrices = "models:\n  openrouter/vendor/chat: {input: 2, output: 0}\n  ark/vendor/chat: {input: 3, output: 0}\n"
	for _, explicit := range []bool{false, true} {
		body := basePrices
		if explicit {
			body += "  openrouter/vendor/chat:free: {input: 5, output: 0}\n"
		}
		writeProviderTestConfig(t, prices, body)
		meter, _, err := metering(prices, nil, agents, nil, &storage{}, slog.New(slog.DiscardHandler), providers, "")
		if err != nil {
			t.Fatal(err)
		}
		var variantCost int64
		if explicit {
			variantCost = 5
		}
		for _, c := range []struct {
			ref  string
			has  bool
			cost int64
		}{
			{"openrouter/vendor/chat:free", explicit, variantCost},
			{"openrouter/vendor/chat:fast", true, 2},
			{"openrouter/vendor/chat:high", true, 2},
			{"ark/vendor/chat:free", true, 3},
			{"ark/vendor/chat:high", true, 3},
		} {
			if actual := meter.Prices.ModelCost(c.ref, 1, 0, 0); meter.Prices.Has(c.ref) != c.has || actual != c.cost {
				t.Errorf("%s explicit price=%v: got Has=%v cost=%d, want Has=%v cost=%d", c.ref, explicit, meter.Prices.Has(c.ref), actual, c.has, c.cost)
			}
		}
	}
}

func TestServeRequiresExactPriceForCustomModelVariant(t *testing.T) {
	args, dir := providerPricingFixture(t)
	const ref = "openrouter/vendor/chat:free"
	writeProviderTestConfig(t, filepath.Join(dir, "agents", "test.yaml"),
		"name: test\nversion: '1'\nmodel: "+ref+"\ninstructions: test\n")
	writeProviderTestConfig(t, filepath.Join(dir, "pricing.yaml"), "models:\n  openrouter/vendor/chat: {input: 1, output: 2}\n")
	assertProviderMissingPrice(t, serve(args), ref, false)
}

func TestServeRequiresPriceForCustomInjectionModel(t *testing.T) {
	args, dir := providerPricingFixture(t)
	const ref = "openrouter/vendor/judge"
	args = append(args, "-injection-check", ref)
	assertProviderMissingPrice(t, serve(args), ref, false)
	writeProviderTestConfig(t, filepath.Join(dir, "pricing.yaml"), "models:\n  "+ref+": {input: 1, output: 2}\n")
	assertProviderPricingPassed(t, serve(args))
}

func TestServeCustomProviderPricesWithQuotaAndAdditionalDeclarations(t *testing.T) {
	const ref = "openrouter/vendor/chat"
	for _, source := range []string{"business line quota", "oneshot", "loop.models"} {
		t.Run(source, func(t *testing.T) {
			args, dir := providerPricingFixture(t)
			switch source {
			case "business line quota":
				t.Setenv("YANSHI_SESSION_KEY_SECRET", strings.Repeat("fixture-", 4))
				declarations := filepath.Join(dir, "businesslines")
				if err := os.Mkdir(declarations, 0o700); err != nil {
					t.Fatal(err)
				}
				writeProviderTestConfig(t, filepath.Join(declarations, "bl.yaml"), "name: bl\nagents: {allow: ['*']}\nquota: {end_user_daily: 1}\n")
				writeProviderTestConfig(t, filepath.Join(dir, "agents", "test.yaml"), "name: test\nversion: '1'\nmodel: "+ref+"\ninstructions: test\n")
				args = append(args, "-auth=jwt", "-businesslines", declarations)
			case "oneshot":
				writeProviderTestConfig(t, filepath.Join(dir, "oneshots", "test.yaml"),
					"name: test\nversion: '1'\nmodel: "+ref+"\ninstructions: test\ninput: {max_chars: 100}\nmax_output_tokens: 20\nconcurrency: 1\n")
			case "loop.models":
				t.Setenv("YANSHI_TEST_LOOP_STEP_KEY", strings.Repeat("fixture-", 4))
				writeProviderTestConfig(t, filepath.Join(dir, "agents", "test.yaml"),
					"name: test\nversion: '1'\ninstructions: test\ncontext: {scope: run}\nloop: {server: plan, models: ["+ref+"]}\n")
				writeProviderTestConfig(t, filepath.Join(dir, "loops", "plan.yaml"),
					"name: plan\nbusiness_line: bl\nurl: http://localhost\ntoken_keys:\n  - kid: test\n    secret: '${YANSHI_TEST_LOOP_STEP_KEY}'\n")
			}
			const loopPrices = "loops:\n  bl/plan: {per_step: 1}\n"
			pricePath := filepath.Join(dir, "pricing.yaml")
			writeProviderTestConfig(t, pricePath, loopPrices)
			assertProviderMissingPrice(t, serve(args), ref, source == "business line quota")
			writeProviderTestConfig(t, pricePath, loopPrices+"models:\n  "+ref+": {input: 1, output: 2}\n")
			assertProviderPricingPassed(t, serve(args))
		})
	}
}

func providerPricingFixture(t *testing.T) ([]string, string) {
	t.Helper()
	dir := t.TempDir()
	providers := customProvidersFile(t, "http://localhost", "http://localhost")
	args := []string{"-providers", providers, "-pricing", filepath.Join(dir, "pricing.yaml"),
		"-roles=gateway", "-auth=none", "-storage=memory", "-moderation=stop-after-pricing"}
	for _, name := range []string{"agents", "oneshots", "mcp", "loops"} {
		path := filepath.Join(dir, name)
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
		args = append(args, "-"+name, path)
	}
	return args, dir
}

func assertProviderMissingPrice(t *testing.T, err error, ref string, quota bool) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "has no price") || !strings.Contains(err.Error(), ref) ||
		strings.Contains(err.Error(), "quotas are configured") != quota {
		t.Fatalf("expected startup to reject missing price for %s with quota=%v, got %v", ref, quota, err)
	}
}

func assertProviderPricingPassed(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "stop-after-pricing") {
		t.Fatalf("expected start to pass pricing validation and stop during moderation setup, got %v", err)
	}
}
