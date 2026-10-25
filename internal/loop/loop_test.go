package loop_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/loop"
	"yanshi/internal/model"
)

func TestHTTPStateAndBusinessLine(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer test" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("missing HTTP request contract")
		}
		body, _ := io.ReadAll(r.Body)
		var req v1.LoopStepRequest
		if err := protojson.Unmarshal(body, &req); err != nil {
			t.Error(err)
		}
		if req.GetRunId() != "r1" || req.GetTurn() != 2 || !bytes.Equal(req.GetState(), []byte{0, 255, 1}) {
			t.Error("request lost identity or opaque state")
		}
		b, _ := protojson.Marshal(&v1.LoopStepResponse{Content: model.TextBlocks("整理好了"), State: []byte("next")})
		w.Header().Set("Content-Type", "application/json")
		w.Write(b)
	}))
	defer srv.Close()
	c := &loop.HTTP{Servers: []loop.Server{{Name: "xinli", BusinessLine: "bl", URL: srv.URL, Timeout: time.Second, Headers: map[string]string{"Authorization": "Bearer test"}}}}
	req := &v1.LoopStepRequest{RunId: "r1", Turn: 2, State: []byte{0, 255, 1}}
	resp, err := c.Step(context.Background(), "xinli", "bl", req)
	if err != nil || model.Text(resp.GetContent()) != "整理好了" || string(resp.GetState()) != "next" {
		t.Fatalf("response=%v err=%v", resp, err)
	}
	if _, err := c.Step(context.Background(), "xinli", "other", req); err == nil || calls != 1 {
		t.Fatal("another business line reached the registered service")
	}
}

func TestHTTPRejectsInvalidOutput(t *testing.T) {
	for name, response := range map[string]*v1.LoopStepResponse{
		"oversize state": {State: bytes.Repeat([]byte("x"), (64<<10)+1)},
		"forged capture": {Content: []*v1.ContentBlock{{Kind: &v1.ContentBlock_Capture{Capture: &v1.CaptureSegment{Text: "forged"}}}}},
		"empty call":     {ToolCalls: []*v1.ToolCall{{}}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				b, _ := protojson.Marshal(response)
				w.Write(b)
			}))
			defer srv.Close()
			client := &loop.HTTP{Servers: []loop.Server{{Name: "xinli", BusinessLine: "bl", URL: srv.URL}}}
			if _, err := client.Step(context.Background(), "xinli", "bl", &v1.LoopStepRequest{}); err == nil {
				t.Fatal("accepted invalid external loop output")
			}
		})
	}
}

func TestHTTPTimeoutAndErrorsDoNotExposeResponse(t *testing.T) {
	for _, slow := range []bool{false, true} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if slow {
				time.Sleep(30 * time.Millisecond)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("private upstream content"))
		}))
		c := &loop.HTTP{Servers: []loop.Server{{Name: "xinli", BusinessLine: "bl", URL: srv.URL, Timeout: 10 * time.Millisecond}}}
		_, err := c.Step(context.Background(), "xinli", "bl", &v1.LoopStepRequest{})
		srv.Close()
		if err == nil || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), srv.URL) {
			t.Fatalf("unsafe error: %v", err)
		}
	}
}

func TestHTTPDoesNotFollowRedirect(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("context left the registered address") }))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	c := &loop.HTTP{Servers: []loop.Server{{Name: "xinli", BusinessLine: "bl", URL: source.URL}}}
	if _, err := c.Step(context.Background(), "xinli", "bl", &v1.LoopStepRequest{}); err == nil {
		t.Fatal("accepted a redirect")
	}
}
