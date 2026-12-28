package openai_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/ruipengliu/yanshi/internal/platform/realtime"
	"github.com/ruipengliu/yanshi/internal/platform/realtime/openai"
)

func TestOpenAIRealtimeLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var mu sync.Mutex
	var gotAuth, gotQueryModel, gotBeta string
	received := make(chan map[string]any, 32)
	audioBytes := make(chan []byte, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		gotBeta = r.Header.Get("OpenAI-Beta")
		gotQueryModel = r.URL.Query().Get("model")
		mu.Unlock()

		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept websocket: %v", err)
			return
		}
		defer conn.CloseNow()
		conn.SetReadLimit(4 << 20)

		write := func(v any) {
			b, _ := json.Marshal(v)
			if err := conn.Write(r.Context(), websocket.MessageText, b); err != nil {
				t.Errorf("write event: %v", err)
			}
		}

		for {
			_, data, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var msg map[string]any
			if err := json.Unmarshal(data, &msg); err != nil {
				t.Errorf("decode client msg: %v", err)
				return
			}
			received <- msg
			switch msg["type"] {
			case "input_audio_buffer.append":
				raw, _ := base64.StdEncoding.DecodeString(msg["audio"].(string))
				audioBytes <- raw
				write(map[string]any{"type": "input_audio_buffer.speech_started"})
				write(map[string]any{"type": "conversation.item.input_audio_transcription.delta", "item_id": "it1", "delta": "hel"})
				write(map[string]any{"type": "conversation.item.input_audio_transcription.delta", "item_id": "it1", "delta": "lo"})
				write(map[string]any{"type": "conversation.item.input_audio_transcription.completed", "item_id": "it1", "transcript": "hello"})
				write(map[string]any{"type": "response.function_call_arguments.done", "response_id": "resp1", "call_id": "fc1", "name": "lookup", "arguments": `{"id":"42"}`})
			case "response.create":
				outPCM := base64.StdEncoding.EncodeToString([]byte{1, 0, 2, 0, 3, 0, 4, 0})
				write(map[string]any{"type": "response.audio_transcript.delta", "response_id": "resp2", "delta": "ok "})
				write(map[string]any{"type": "response.audio_transcript.done", "response_id": "resp2", "transcript": "ok done"})
				write(map[string]any{"type": "response.audio.delta", "response_id": "resp2", "delta": outPCM})
				write(map[string]any{
					"type": "response.done",
					"response": map[string]any{
						"id":     "resp2",
						"status": "completed",
						"usage": map[string]any{
							"input_token_details":  map[string]any{"text_tokens": 10, "audio_tokens": 20, "cached_tokens": 5},
							"output_token_details": map[string]any{"text_tokens": 3, "audio_tokens": 7},
						},
					},
				})
			case "response.cancel":
				// 先返回无害竞态错误，再返回真正取消证据。
				write(map[string]any{"type": "error", "error": map[string]any{"code": "response_cancel_not_active"}})
				write(map[string]any{"type": "response.done", "response": map[string]any{"id": "resp2", "status": "cancelled"}})
			}
		}
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/realtime"
	p := openai.New(wsURL, "sk-test")
	sess, err := p.Open(ctx, realtime.Config{
		Model:        "gpt-realtime",
		Instructions: "Be helpful",
		Voice:        "alloy",
		Tools:        []realtime.Tool{{Name: "lookup", Description: "lookup", ParametersJSON: `{"type":"object"}`}},
		History:      []realtime.Turn{{Role: "user", Text: "prev"}},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sess.Close()

	// 验证初始 session.update 和 history item。
	m1 := <-received
	if m1["type"] != "session.update" {
		t.Fatalf("first message = %v, want session.update", m1["type"])
	}
	m2 := <-received
	if m2["type"] != "conversation.item.create" {
		t.Fatalf("second message = %v, want conversation.item.create", m2["type"])
	}
	mu.Lock()
	if gotAuth != "Bearer sk-test" || gotBeta != "realtime=v1" || gotQueryModel != "gpt-realtime" {
		t.Fatalf("unexpected handshake headers/query: auth=%q beta=%q model=%q", gotAuth, gotBeta, gotQueryModel)
	}
	mu.Unlock()

	// 静音时不发送上行音频。
	if err := sess.Mute(true); err != nil {
		t.Fatal(err)
	}
	if err := sess.Audio(make([]byte, realtime.FrameBytes)); err != nil {
		t.Fatal(err)
	}
	if err := sess.Mute(false); err != nil {
		t.Fatal(err)
	}

	// 发送 20ms 16kHz PCM16，服务端应收到 20ms 24kHz PCM16（960 字节）。
	if err := sess.Audio(make([]byte, realtime.FrameBytes)); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-audioBytes:
		if len(got) != 960 {
			t.Fatalf("resampled audio len = %d, want 960", len(got))
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for resampled audio")
	}

	// 消费 SpeechStarted -> UserTranscript(partial accumulated) -> UserTranscript(final) -> ToolCall。
	readEvent := func() realtime.Event {
		t.Helper()
		select {
		case ev, ok := <-sess.Events():
			if !ok {
				t.Fatal("events channel closed unexpectedly")
			}
			return ev
		case <-ctx.Done():
			t.Fatal("timed out waiting for realtime event")
			return realtime.Event{}
		}
	}
	if ev := readEvent(); ev.Kind != realtime.SpeechStarted {
		t.Fatalf("ev1 = %+v, want SpeechStarted", ev)
	}
	if ev := readEvent(); ev.Kind != realtime.UserTranscript || ev.Final || ev.Text != "hel" {
		t.Fatalf("ev2 = %+v", ev)
	}
	if ev := readEvent(); ev.Kind != realtime.UserTranscript || ev.Final || ev.Text != "hello" {
		t.Fatalf("ev3 = %+v", ev)
	}
	if ev := readEvent(); ev.Kind != realtime.UserTranscript || !ev.Final || ev.Text != "hello" {
		t.Fatalf("ev4 = %+v", ev)
	}
	if ev := readEvent(); ev.Kind != realtime.ToolCall || ev.CallID != "fc1" || ev.Name != "lookup" || ev.Arguments != `{"id":"42"}` {
		t.Fatalf("ev5 = %+v", ev)
	}

	if err := sess.ToolResult("fc1", `{"ok":true}`); err != nil {
		t.Fatal(err)
	}
	if ev := readEvent(); ev.Kind != realtime.AssistantText || ev.Final || ev.Text != "ok " {
		t.Fatalf("ev6 = %+v", ev)
	}
	if ev := readEvent(); ev.Kind != realtime.AssistantText || !ev.Final || ev.Text != "ok done" {
		t.Fatalf("ev7 = %+v", ev)
	}
	if ev := readEvent(); ev.Kind != realtime.AssistantAudio || len(ev.Audio) != 8 {
		t.Fatalf("ev8 = %+v", ev)
	}
	if ev := readEvent(); ev.Kind != realtime.UsageReport || ev.Usage.InputText != 10 || ev.Usage.InputAudio != 20 || ev.Usage.CachedInput != 5 || ev.Usage.OutputText != 3 || ev.Usage.OutputAudio != 7 {
		t.Fatalf("ev9 = %+v", ev)
	}
	if ev := readEvent(); ev.Kind != realtime.ResponseDone || ev.ResponseID != "resp2" {
		t.Fatalf("ev10 = %+v", ev)
	}

	if err := sess.CancelResponse(); err != nil {
		t.Fatal(err)
	}
	if ev := readEvent(); ev.Kind != realtime.ResponseCancelled || ev.ResponseID != "resp2" {
		t.Fatalf("ev11 = %+v, want ResponseCancelled", ev)
	}
	if ev := readEvent(); ev.Kind != realtime.ResponseDone || ev.ResponseID != "resp2" {
		t.Fatalf("ev12 = %+v, want ResponseDone", ev)
	}

	if err := sess.Say("hello world"); err != nil {
		t.Fatal(err)
	}
	var respObj map[string]any
	for respObj == nil {
		msg := <-received
		if msg["type"] == "response.create" {
			if r, ok := msg["response"].(map[string]any); ok {
				respObj = r
			}
		}
	}
	if respObj["tool_choice"] != "none" {
		t.Fatalf("Say response.tool_choice = %v, want none", respObj["tool_choice"])
	}
	for {
		if ev := readEvent(); ev.Kind == realtime.ResponseDone {
			break
		}
	}
	if err := sess.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestOpenAIRealtimeSafetyChecks(t *testing.T) {
	// 1. 拨号失败不得泄漏查询串中的凭据。
	p := openai.New("ws://127.0.0.1:1/v1/realtime?api_key=super-secret-token", "sk-test")
	_, err := p.Open(t.Context(), realtime.Config{Model: "gpt-realtime"})
	if err == nil {
		t.Fatal("expected dial error")
	}
	if strings.Contains(err.Error(), "super-secret-token") {
		t.Fatalf("dial error leaked URL credential: %v", err)
	}

	// 2. 服务端错误码必须经过 model.SafeCode 清洗，去除空格、引号与敏感文本。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_, _, _ = conn.Read(r.Context()) // session.update
		b, _ := json.Marshal(map[string]any{
			"type":  "error",
			"error": map[string]any{"code": "bad code! secret=123\n"},
		})
		_ = conn.Write(r.Context(), websocket.MessageText, b)
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/realtime"
	sess, err := openai.New(wsURL, "sk-test").Open(t.Context(), realtime.Config{Model: "gpt-realtime"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sess.Close()

	select {
	case ev := <-sess.Events():
		if ev.Kind != realtime.Failed || ev.Err == nil {
			t.Fatalf("expected Failed event, got %+v", ev)
		}
		if strings.ContainsAny(ev.Err.Error(), "!\n") || strings.Contains(ev.Err.Error(), "bad code!") {
			t.Fatalf("error code was not sanitized: %v", ev.Err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Failed event")
	}
}
