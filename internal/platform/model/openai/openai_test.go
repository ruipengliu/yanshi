package openai

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func TestProviderStreamsTextAndInjectsTraceparent(t *testing.T) {
	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	var gotAuth, gotTP string
	var gotPath string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotTP = r.Header.Get(tracing.HeaderTraceparent)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"model\":\"gpt-4o-mini\",\"choices\":[{\"delta\":{\"content\":\"Hello \"}}]}\n\n")
		fmt.Fprint(w, "data: {\"model\":\"gpt-4o-mini\",\"choices\":[{\"delta\":{\"content\":\"world\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2}}\n\n")
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	tc, _ := tracing.ParseTraceparent(incoming)
	ctx := tracing.ContextWithTraceContext(t.Context(), tc)
	p := New("sk-test", srv.URL+"/v1")
	var deltas []string
	resp, err := p.Generate(ctx, &model.Request{
		Model:    "gpt-4o-mini",
		Messages: []model.Message{{Role: model.RoleUser, Content: model.TextBlocks("hi")}},
	}, func(d model.Delta) {
		deltas = append(deltas, d.Text)
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v1/chat/completions" || gotAuth != "Bearer sk-test" || gotTP != incoming {
		t.Fatalf("unexpected request: path=%q auth=%q traceparent=%q", gotPath, gotAuth, gotTP)
	}
	if strings.Join(deltas, "") != "Hello world" || model.Text(resp.Content) != "Hello world" {
		t.Fatalf("unexpected output: deltas=%v text=%q", deltas, model.Text(resp.Content))
	}
	if resp.Usage.GetInputTokens() != 3 || resp.Usage.GetOutputTokens() != 2 {
		t.Fatalf("unexpected usage: %+v", resp.Usage)
	}
}

func TestProviderEmbedAndDefaultBaseURL(t *testing.T) {
	p := New("sk-test", "")
	if p.BaseURL != DefaultBaseURL {
		t.Fatalf("default BaseURL = %q, want %q", p.BaseURL, DefaultBaseURL)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/embeddings" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{"index": 0, "embedding": []float32{0.25, 0.75}}},
		})
	}))
	defer srv.Close()
	vecs, err := New("sk-test", srv.URL+"/v1").Embed(context.Background(), "text-embedding-3-small", []string{"hi"})
	if err != nil || len(vecs) != 1 || len(vecs[0]) != 2 || vecs[0][0] != 0.25 {
		t.Fatalf("unexpected embeddings: %v err=%v", vecs, err)
	}
}
