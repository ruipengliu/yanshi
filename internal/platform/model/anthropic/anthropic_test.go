package anthropic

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

func TestProviderStreamsThinkingTextAndToolCalls(t *testing.T) {
	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	var gotKey, gotVer, gotTP string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-api-key")
		gotVer = r.Header.Get("anthropic-version")
		gotTP = r.Header.Get(tracing.HeaderTraceparent)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-sonnet-4\",\"usage\":{\"input_tokens\":10,\"cache_read_input_tokens\":4,\"cache_creation_input_tokens\":2}}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"plan\"}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hi \"}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"there\"}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"tu_1\",\"name\":\"lookup\"}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"id\\\":\"}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"42}\"}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":7}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"message_stop\"}\n\n")
	}))
	defer srv.Close()

	tc, _ := tracing.ParseTraceparent(incoming)
	ctx := tracing.ContextWithTraceContext(t.Context(), tc)
	var textDeltas, thinkDeltas strings.Builder
	resp, err := New("ant-key", srv.URL).Generate(ctx, &model.Request{
		Model:    "claude-sonnet-4",
		System:   "be concise",
		Messages: []model.Message{{Role: model.RoleUser, Content: model.TextBlocks("hello")}},
	}, func(d model.Delta) {
		textDeltas.WriteString(d.Text)
		thinkDeltas.WriteString(d.Reasoning)
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotKey != "ant-key" || gotVer != APIVersion || gotTP != incoming {
		t.Fatalf("unexpected headers: key=%q ver=%q tp=%q", gotKey, gotVer, gotTP)
	}
	if textDeltas.String() != "Hi there" || thinkDeltas.String() != "plan" || resp.Reasoning != "plan" {
		t.Fatalf("unexpected deltas: text=%q think=%q", textDeltas.String(), thinkDeltas.String())
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].GetCallId() != "tu_1" || resp.ToolCalls[0].GetArgumentsJson() != `{"id":42}` {
		t.Fatalf("unexpected tool calls: %+v", resp.ToolCalls)
	}
	if resp.Usage.GetInputTokens() != 16 || resp.Usage.GetCachedInputTokens() != 4 || resp.Usage.GetOutputTokens() != 7 {
		t.Fatalf("unexpected usage: %+v", resp.Usage)
	}
}

func TestProviderDoesNotRetryAfterStreamDeltaAndDetectsOverflow(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("X-Mode") == "overflow" {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"type":"invalid_request_error","message":"prompt is too long"}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"partial\"}}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"boom\"}}\n\n")
	}))
	defer srv.Close()

	var seen strings.Builder
	_, err := New("k", srv.URL).Generate(t.Context(), &model.Request{Model: "claude"}, func(d model.Delta) {
		seen.WriteString(d.Text)
	})
	if err == nil || seen.String() != "partial" || hits.Load() != 1 {
		t.Fatalf("expected single attempt returning partial stream error, got hits=%d seen=%q err=%v", hits.Load(), seen.String(), err)
	}

	p := New("k", srv.URL)
	p.Headers = map[string]string{"X-Mode": "overflow"}
	_, err = p.Generate(t.Context(), &model.Request{Model: "claude"}, nil)
	if !errors.Is(err, model.ErrContextOverflow) {
		t.Fatalf("expected ErrContextOverflow, got %v", err)
	}
}

func TestEncodeRequestParamsAndDocuments(t *testing.T) {
	temp, topP := 0.3, 0.85
	raw, err := encodeRequest(&model.Request{
		Model:       "claude-sonnet-4",
		MaxTokens:   512,
		Temperature: &temp,
		TopP:        &topP,
		Stop:        []string{"STOP"},
		ToolChoice:  []byte(`{"type":"function","function":{"name":"lookup"}}`),
		Messages: []model.Message{
			{Role: model.RoleUser, Content: []*v2.ContentBlock{
				{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: "application/pdf", Data: []byte("PDF")}}},
				{Kind: &v2.ContentBlock_Media{Media: &v2.Media{MimeType: "text/plain", Data: []byte("hello doc")}}},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := string(raw)
	for _, want := range []string{
		`"temperature":0.3`,
		`"top_p":0.85`,
		`"stop_sequences":["STOP"]`,
		`"tool_choice":{"type":"tool","name":"lookup"}`,
		`"type":"document","source":{"type":"base64","media_type":"application/pdf"`,
		`"type":"document","source":{"type":"text","media_type":"text/plain","data":"hello doc"}`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("encoded request missing %s: %s", want, got)
		}
	}
}
