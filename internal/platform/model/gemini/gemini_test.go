package gemini

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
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

func TestProviderParamsMediaAndThoughtSigFallback(t *testing.T) {
	p := New("k", "https://example.test/v1beta")
	stream := "data: {\"candidates\":[{\"content\":{\"parts\":[{\"thoughtSignature\":\"sig_a\",\"functionCall\":{\"name\":\"lookup\",\"args\":{}}}]},\"finishReason\":\"STOP\"}]}\n\n"
	r1, err := p.decodeStream(strings.NewReader(stream), "gemini", nil)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := p.decodeStream(strings.NewReader(stream), "gemini", nil)
	if err != nil {
		t.Fatal(err)
	}
	if r1.ToolCalls[0].GetCallId() == r2.ToolCalls[0].GetCallId() {
		t.Fatalf("expected distinct random call IDs across streams, both got %q", r1.ToolCalls[0].GetCallId())
	}
	// FIFO 淘汰后，缺失签名的第 0 个函数调用应回退为 skip_thought_signature_validator，第 1 个不附加。
	for i := range maxThoughtSigs + 1 {
		p.recordThoughtSig(fmt.Sprintf("evict_%d", i), fmt.Sprintf("sig_%d", i))
	}
	if p.lookupThoughtSig(r1.ToolCalls[0].GetCallId()) != "" {
		t.Fatal("expected oldest thoughtSignature to be evicted")
	}
	temp, topP, seed := 0.25, 0.9, int64(7)
	raw, err := p.encodeRequest(&model.Request{
		Model:          "gemini",
		MaxTokens:      256,
		Temperature:    &temp,
		TopP:           &topP,
		Stop:           []string{"END"},
		Seed:           &seed,
		ToolChoice:     []byte(`{"type":"function","function":{"name":"lookup"}}`),
		ResponseFormat: []byte(`{"type":"json_schema","json_schema":{"schema":{"type":"object","properties":{"ok":{"type":"boolean"}}}}}`),
		Messages: []model.Message{
			{Role: model.RoleUser, Content: []*v2.ContentBlock{
				{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: "audio/wav", Data: []byte("WAV")}}},
				{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: "application/pdf", Data: []byte("PDF")}}},
			}},
			{Role: model.RoleAssistant, ToolCalls: []*model.ToolCall{
				{CallId: "missing_0", Capability: "lookup", ArgumentsJson: "{}"},
				{CallId: "missing_1", Capability: "lookup", ArgumentsJson: "{}"},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := string(raw)
	for _, want := range []string{
		`"temperature":0.25`,
		`"topP":0.9`,
		`"stopSequences":["END"]`,
		`"seed":7`,
		`"responseMimeType":"application/json"`,
		`"responseJsonSchema":{"type":"object","properties":{"ok":{"type":"boolean"}}}`,
		`"allowedFunctionNames":["lookup"]`,
		`"mimeType":"audio/wav"`,
		`"mimeType":"application/pdf"`,
		`"thoughtSignature":"skip_thought_signature_validator"`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("encoded request missing %s: %s", want, got)
		}
	}
	if strings.Count(got, `"thoughtSignature":"skip_thought_signature_validator"`) != 1 {
		t.Fatalf("expected skip sentinel only on first tool call: %s", got)
	}
}
