package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestModelGatewayClientUnaryAndStream(t *testing.T) {
	temp := 0.2
	seed := int64(7)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/model/chat/completions" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer step-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"code":"invalid_api_key","message":"bad token"}}`))
			return
		}
		if r.Header.Get("traceparent") != "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01" {
			t.Errorf("missing traceparent header: %q", r.Header.Get("traceparent"))
		}
		var req ChatCompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.Temperature == nil || *req.Temperature != 0.2 || req.Seed == nil || *req.Seed != 7 {
			t.Errorf("missing inference params: %+v", req)
		}
		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"cmpl-1","object":"chat.completion","model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`))
			return
		}
		if r.Header.Get("X-Yanshi-Stream-Generation") != "3" {
			t.Errorf("missing stream generation header: %q", r.Header.Get("X-Yanshi-Stream-Generation"))
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintln(w, `data: {"id":"cmpl-2","object":"chat.completion.chunk","model":"gpt-4o","choices":[{"index":0,"delta":{"role":"assistant","content":"he"}}]}`)
		_, _ = fmt.Fprintln(w, `data: {"id":"cmpl-2","object":"chat.completion.chunk","model":"gpt-4o","choices":[{"index":0,"delta":{"content":"llo"},"finish_reason":"stop"}]}`)
		_, _ = fmt.Fprintln(w, `data: [DONE]`)
	}))
	defer srv.Close()

	client := ModelGatewayClient{GatewayURL: srv.URL, HTTP: srv.Client()}
	opts := ModelCallOptions{
		Traceparent:      "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
		StreamGeneration: 3,
	}
	req := ChatCompletionRequest{
		Model:          "gpt-4o",
		Messages:       []ChatMessage{{Role: "user", Content: "hi"}},
		Temperature:    &temp,
		Seed:           &seed,
		ResponseFormat: json.RawMessage(`{"type":"json_object"}`),
	}
	resp, err := client.ChatCompletions(context.Background(), "step-secret", req, opts)
	if err != nil {
		t.Fatalf("ChatCompletions: %v", err)
	}
	if len(resp.Choices) != 1 || resp.Choices[0].Message == nil || resp.Choices[0].Message.Content == nil || *resp.Choices[0].Message.Content != "hello" {
		t.Fatalf("unexpected unary response: %+v", resp)
	}

	var buf strings.Builder
	err = client.StreamChatCompletions(context.Background(), "step-secret", req, func(chunk ChatCompletionChunk) error {
		if len(chunk.Choices) > 0 && chunk.Choices[0].Delta != nil && chunk.Choices[0].Delta.Content != nil {
			buf.WriteString(*chunk.Choices[0].Delta.Content)
		}
		return nil
	}, opts)
	if err != nil {
		t.Fatalf("StreamChatCompletions: %v", err)
	}
	if buf.String() != "hello" {
		t.Fatalf("stream text = %q, want hello", buf.String())
	}

	_, err = client.ChatCompletions(context.Background(), "wrong-token", req, opts)
	var gwErr *ModelGatewayError
	if !errors.As(err, &gwErr) || gwErr.Status != http.StatusUnauthorized || gwErr.Code != "invalid_api_key" {
		t.Fatalf("want unauthorized ModelGatewayError, got %v", err)
	}
}
