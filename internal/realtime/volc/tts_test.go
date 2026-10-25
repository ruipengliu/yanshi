package volc

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type ttsTransport func(*http.Request) (*http.Response, error)

func (f ttsTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestSynthesizeRejectsEmptyCompletion(t *testing.T) {
	old := http.DefaultClient
	t.Cleanup(func() { http.DefaultClient = old })
	http.DefaultClient = &http.Client{Transport: ttsTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{\"code\":20000000}\n"))}, nil
	})}
	pcm, err := Synthesize(context.Background(), "test-key", "", "测试")
	if err == nil {
		t.Fatalf("empty synthesis was accepted as user speech: %d bytes", len(pcm))
	}
}
