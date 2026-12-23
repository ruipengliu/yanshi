package gemini

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func TestProviderStreamsThoughtsTextAndFunctionCalls(t *testing.T) {
	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	var gotKey, gotTP, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-goog-api-key")
		gotTP = r.Header.Get(tracing.HeaderTraceparent)
		gotPath = r.URL.Path + "?" + r.URL.RawQuery
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"modelVersion\":\"gemini-2.5-flash\",\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hmm\",\"thought\":true}]}}]}\n\n")
		fmt.Fprint(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hello \"},{\"thoughtSignature\":\"sig_turn1\",\"functionCall\":{\"id\":\"fc_1\",\"name\":\"weather\",\"args\":{\"city\":\"SG\"}}}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":8,\"cachedContentTokenCount\":2,\"thoughtsTokenCount\":3}}\n\n")
	}))
	defer srv.Close()

	tc, _ := tracing.ParseTraceparent(incoming)
	ctx := tracing.ContextWithTraceContext(t.Context(), tc)
	var textDeltas, thoughtDeltas strings.Builder
	p := New("gem-key", srv.URL+"/v1beta")
	resp, err := p.Generate(ctx, &model.Request{
		Model:    "gemini-2.5-flash",
		System:   "helpful",
		Messages: []model.Message{{Role: model.RoleUser, Content: model.TextBlocks("weather")}},
		Tools:    []model.ToolSpec{{Name: "weather", InputSchema: []byte(`{"type":"object"}`)}},
	}, func(d model.Delta) {
		textDeltas.WriteString(d.Text)
		thoughtDeltas.WriteString(d.Reasoning)
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotKey != "gem-key" || gotTP != incoming || gotPath != "/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse" {
		t.Fatalf("unexpected request: key=%q tp=%q path=%q", gotKey, gotTP, gotPath)
	}
	if thoughtDeltas.String() != "hmm" || textDeltas.String() != "Hello " || resp.FinishReason != "stop" {
		t.Fatalf("unexpected output: thought=%q text=%q finish=%q", thoughtDeltas.String(), textDeltas.String(), resp.FinishReason)
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].GetCapability() != "weather" || resp.ToolCalls[0].GetArgumentsJson() != `{"city":"SG"}` {
		t.Fatalf("unexpected tool calls: %+v", resp.ToolCalls)
	}
	if resp.Usage.GetInputTokens() != 5 || resp.Usage.GetOutputTokens() != 11 || resp.Usage.GetCachedInputTokens() != 2 || resp.Usage.GetReasoningTokens() != 3 {
		t.Fatalf("unexpected usage: %+v", resp.Usage)
	}
	// 验证多轮调用会回传缓存的 thoughtSignature 并使用 parametersJsonSchema。
	rawReq, err := p.encodeRequest(&model.Request{
		Model: "gemini-2.5-flash",
		Messages: []model.Message{
			{Role: model.RoleAssistant, ToolCalls: resp.ToolCalls},
			{Role: model.RoleTool, ToolCallID: resp.ToolCalls[0].GetCallId(), Content: model.TextBlocks(`{"temp":30}`)},
		},
		Tools: []model.ToolSpec{{Name: "weather", InputSchema: []byte(`{"type":"object"}`)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawReq), `"thoughtSignature":"sig_turn1"`) {
		t.Fatalf("encoded follow-up missing thoughtSignature: %s", rawReq)
	}
	if !strings.Contains(string(rawReq), `"parametersJsonSchema":{"type":"object"}`) {
		t.Fatalf("encoded request missing parametersJsonSchema: %s", rawReq)
	}
}

func TestProviderDoesNotRetryAfterStreamDeltaAndDetectsOverflow(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("X-Mode") == "overflow" {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"code":400,"message":"input token count exceeds the maximum"}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"part\"}]}}]}\n\n")
		fmt.Fprint(w, "data: {\"error\":{\"code\":500,\"message\":\"stream failed\"}}\n\n")
	}))
	defer srv.Close()

	var seen strings.Builder
	_, err := New("k", srv.URL).Generate(t.Context(), &model.Request{Model: "gemini"}, func(d model.Delta) {
		seen.WriteString(d.Text)
	})
	if err == nil || seen.String() != "part" || hits.Load() != 1 {
		t.Fatalf("expected single attempt returning partial stream error, got hits=%d seen=%q err=%v", hits.Load(), seen.String(), err)
	}

	p := New("k", srv.URL)
	p.Headers = map[string]string{"X-Mode": "overflow"}
	_, err = p.Generate(t.Context(), &model.Request{Model: "gemini"}, nil)
	if !errors.Is(err, model.ErrContextOverflow) {
		t.Fatalf("expected ErrContextOverflow, got %v", err)
	}
}
