package ollama

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func TestNormalizeBaseURL(t *testing.T) {
	for in, want := range map[string]string{
		"":                         "http://127.0.0.1:11434/v1",
		"127.0.0.1:11434":          "http://127.0.0.1:11434/v1",
		"http://localhost:11434/":  "http://localhost:11434/v1",
		"https://ollama.local/v1/": "https://ollama.local/v1",
	} {
		if got := NormalizeBaseURL(in); got != want {
			t.Errorf("NormalizeBaseURL(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestProviderZeroKeyStreamingAndTraceparent(t *testing.T) {
	const incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	var gotAuth, gotTP, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotTP = r.Header.Get(tracing.HeaderTraceparent)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"model\":\"llama3.2\",\"choices\":[{\"delta\":{\"content\":\"local ok\"},\"finish_reason\":\"stop\"}]}\n\n")
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	tc, _ := tracing.ParseTraceparent(incoming)
	ctx := tracing.ContextWithTraceContext(t.Context(), tc)
	resp, err := New(srv.URL, "").Generate(ctx, &model.Request{
		Model:    "llama3.2",
		Messages: []model.Message{{Role: model.RoleUser, Content: model.TextBlocks("ping")}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v1/chat/completions" || gotAuth != "" || gotTP != incoming {
		t.Fatalf("unexpected request: path=%q auth=%q tp=%q", gotPath, gotAuth, gotTP)
	}
	if model.Text(resp.Content) != "local ok" {
		t.Fatalf("got %q, want local ok", model.Text(resp.Content))
	}
}
