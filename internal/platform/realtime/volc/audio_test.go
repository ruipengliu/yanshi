package volc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

type volcWire struct {
	ctx    context.Context
	t      *testing.T
	server *websocket.Conn
	client realtime.Session
}

func openVolcWire(t *testing.T, p Provider) *volcWire {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	ready := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.CloseNow()
		if _, _, err := ws.Read(ctx); err != nil {
			t.Error(err)
			return
		}
		if err := ws.Write(ctx, websocket.MessageText, []byte(`{"type":"session.created"}`)); err != nil {
			t.Error(err)
			return
		}
		ready <- ws
		<-ctx.Done()
	}))
	t.Cleanup(func() { cancel(); srv.Close() })
	p.URL, p.APIKey = "ws"+strings.TrimPrefix(srv.URL, "http"), "fake"
	s, err := p.Open(ctx, realtime.Config{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case ws := <-ready:
		t.Cleanup(func() { _ = ws.CloseNow(); _ = s.Close() })
		return &volcWire{ctx: ctx, t: t, server: ws, client: s}
	case <-ctx.Done():
		t.Fatal("测试服务未接通")
		return nil
	}
}

func (w *volcWire) send(frames ...string) {
	w.t.Helper()
	for _, f := range frames {
		if err := w.server.Write(w.ctx, websocket.MessageText, []byte(f)); err != nil {
			w.t.Fatal(err)
		}
	}
}

func (w *volcWire) receive(kind realtime.EventKind, id string) realtime.Event {
	w.t.Helper()
	select {
	case ev, ok := <-w.client.Events():
		if !ok || ev.Kind != kind || ev.ResponseID != id {
			w.t.Fatalf("收到事件 %+v，预期 kind=%d id=%q", ev, kind, id)
		}
		return ev
	case <-w.ctx.Done():
		w.t.Fatalf("缺少事件 kind=%d id=%q", kind, id)
		return realtime.Event{}
	}
}

func (w *volcWire) cancelResponse() {
	w.t.Helper()
	if err := w.client.CancelResponse(); err != nil {
		w.t.Fatal(err)
	}
	_, b, err := w.server.Read(w.ctx)
	var f wire
	if err != nil || json.Unmarshal(b, &f) != nil || f.Type != "response.cancel" {
		w.t.Fatalf("取消请求 = %q，错误 = %v", b, err)
	}
}

const untaggedAudio = `{"type":"response.output_audio.delta","delta":"AQI="}`

func TestVolcAudioResumesAfterInterrupts(t *testing.T) {
	w := openVolcWire(t, Provider{})
	w.send(untaggedAudio,
		`{"type":"response.output_audio.started","response_id":"one"}`, untaggedAudio)
	w.receive(realtime.AssistantAudio, "one")
	w.cancelResponse()
	w.send(untaggedAudio,
		`{"type":"response.output_audio.started","response_id":"two"}`, untaggedAudio,
		`{"type":"response.canceled","response_id":"one"}`, untaggedAudio)
	w.receive(realtime.ResponseCancelled, "one")
	w.receive(realtime.AssistantAudio, "two")

	w.cancelResponse()
	w.send(untaggedAudio,
		`{"type":"response.output_audio.started","response_id":"three"}`, untaggedAudio,
		`{"type":"response.canceled"}`, untaggedAudio,
		`{"type":"response.output_audio.done","response_id":"three"}`)
	// 无 ID 的取消只调整 PCM 归属，不能充当可归因的远端证据。
	w.receive(realtime.AssistantAudio, "three")
	w.receive(realtime.ResponseDone, "three")
}

func TestVolcCancelBeforeAudioBegins(t *testing.T) {
	w := openVolcWire(t, Provider{})
	if err := w.client.Say("待出声"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.server.Read(w.ctx); err != nil {
		t.Fatal(err)
	}
	w.cancelResponse()
	w.send(
		`{"type":"response.output_audio.started","response_id":"one"}`, untaggedAudio,
		`{"type":"response.canceled"}`,
		`{"type":"response.output_audio.started","response_id":"two"}`, untaggedAudio,
		`{"type":"response.output_audio.done","response_id":"two"}`)
	w.receive(realtime.AssistantAudio, "two")
	w.receive(realtime.ResponseDone, "two")
}

func TestVolcVADResumesAtAudioDone(t *testing.T) {
	w := openVolcWire(t, Provider{})
	const speechStarted = `{"type":"conversation.item.input_audio_transcription.started"}`
	w.send(speechStarted,
		`{"type":"conversation.item.input_audio_transcription.delta","delta":"换个问题"}`,
		`{"type":"response.output_audio.started","response_id":"one"}`, untaggedAudio)
	w.receive(realtime.SpeechStarted, "")
	w.receive(realtime.UserTranscript, "")
	w.receive(realtime.AssistantAudio, "one")

	w.send(speechStarted,
		`{"type":"conversation.item.input_audio_transcription.delta","delta":"换个问题"}`,
		`{"type":"response.output_audio.started","response_id":"two"}`, untaggedAudio,
		`{"type":"response.output_audio.done","response_id":"one"}`, untaggedAudio)
	w.receive(realtime.SpeechStarted, "")
	w.receive(realtime.UserTranscript, "")
	w.receive(realtime.ResponseDone, "one")
	w.receive(realtime.AssistantAudio, "two")
}

func TestVolcIDLessCancelWaitsForUniqueTarget(t *testing.T) {
	w := openVolcWire(t, Provider{})
	w.send(`{"type":"response.output_audio.started","response_id":"one"}`, untaggedAudio,
		`{"type":"response.output_audio.started","response_id":"two"}`, untaggedAudio,
		`{"type":"response.output_text.delta","response_id":"two","delta":"就绪"}`)
	w.receive(realtime.AssistantAudio, "one")
	w.receive(realtime.AssistantText, "two")
	w.cancelResponse()
	w.send(`{"type":"response.canceled"}`,
		`{"type":"response.output_audio.delta","response_id":"one","delta":"AQI="}`,
		`{"type":"response.output_audio.delta","response_id":"two","delta":"AQI="}`,
		`{"type":"response.output_audio.done","response_id":"one"}`, untaggedAudio,
		`{"type":"response.canceled"}`,
		`{"type":"response.output_audio.started","response_id":"three"}`, untaggedAudio)
	w.receive(realtime.ResponseDone, "one")
	w.receive(realtime.AssistantAudio, "three")
}

func TestVolcCancelTimeoutClosesSession(t *testing.T) {
	const timeout = 3 * time.Second
	timers := make(chan func(), 1)
	w := openVolcWire(t, Provider{CancelTimeout: timeout, afterFunc: func(d time.Duration, f func()) func() bool {
		if d != timeout {
			t.Errorf("取消超时 = %v，预期 %v", d, timeout)
		}
		timers <- f
		return func() bool { return true }
	}})
	w.send(`{"type":"response.output_audio.started","response_id":"one"}`, untaggedAudio)
	w.receive(realtime.AssistantAudio, "one")
	w.cancelResponse()
	w.send(untaggedAudio,
		`{"type":"response.done","response_id":"one"}`,
		`{"type":"response.output_audio.started","response_id":"two"}`, untaggedAudio,
		`{"type":"response.output_text.delta","response_id":"two","delta":"仍无终止"}`)
	w.receive(realtime.UsageReport, "")
	w.receive(realtime.AssistantText, "two")
	select {
	case fire := <-timers:
		fire()
	case <-w.ctx.Done():
		t.Fatal("未启用取消超时")
	}
	if ev := w.receive(realtime.Failed, ""); !errors.Is(ev.Err, errCancelTimeout) {
		t.Fatalf("失败原因 = %v", ev.Err)
	}
	select {
	case _, ok := <-w.client.Events():
		if ok {
			t.Fatal("失败后仍有输出")
		}
	case <-w.ctx.Done():
		t.Fatal("事件通道未关闭")
	}
	if _, _, err := w.server.Read(w.ctx); err == nil || w.ctx.Err() != nil {
		t.Fatalf("超时后没有主动断开提供方连接，错误 = %v", err)
	}
}

func TestVolcIdleInterruptKeepsSession(t *testing.T) {
	for _, afterDone := range []bool{false, true} {
		name := "idle"
		if afterDone {
			name = "after_done"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := openVolcWire(t, Provider{})
			if afterDone {
				w.send(`{"type":"response.output_audio.started","response_id":"one"}`, untaggedAudio,
					`{"type":"response.output_audio.done","response_id":"one"}`)
				w.receive(realtime.AssistantAudio, "one")
				w.receive(realtime.ResponseDone, "one")
			}
			if err := w.client.CancelResponse(); err != nil {
				t.Fatal(err)
			}
			silence := time.NewTimer(2100 * time.Millisecond)
			defer silence.Stop()
			select {
			case ev, ok := <-w.client.Events():
				t.Fatalf("空闲打断使会话意外退出，事件 %+v，通道打开 = %t", ev, ok)
			case <-silence.C:
			}
			w.send(`{"type":"response.output_audio.started","response_id":"two"}`, untaggedAudio,
				`{"type":"response.output_audio.done","response_id":"two"}`)
			w.receive(realtime.AssistantAudio, "two")
			w.receive(realtime.ResponseDone, "two")
		})
	}
}

func TestVolcVADNoiseKeepsReply(t *testing.T) {
	w := openVolcWire(t, Provider{afterFunc: func(time.Duration, func()) func() bool {
		t.Error("单次 VAD 开口为正常回复启用了取消超时")
		return func() bool { return true }
	}})
	w.send(`{"type":"response.output_audio.started","response_id":"one"}`, untaggedAudio,
		`{"type":"conversation.item.input_audio_transcription.started"}`, untaggedAudio,
		`{"type":"response.output_audio.done","response_id":"one"}`)
	w.receive(realtime.AssistantAudio, "one")
	w.receive(realtime.AssistantAudio, "one")
	w.receive(realtime.ResponseDone, "one")
}

func TestVolcToolAttributionAndCancellation(t *testing.T) {
	w := openVolcWire(t, Provider{})
	const tool = `{"type":"response.function_call_arguments.done","items":[{"call_id":"early","name":"run_task","arguments":"{}"}]}`
	w.send(tool)
	first := w.receive(realtime.ToolCall, "")
	if first.CallID != "early" || first.ToolTurn == 0 {
		t.Fatalf("未分配工具轮次：%+v", first)
	}
	if err := w.client.ToolResult(first.CallID, "done"); err != nil {
		t.Fatal(err)
	}
	w.checkToolResult("early", "done")
	w.send(`{"type":"response.output_audio.started","response_id":"one"}`, untaggedAudio)
	if audio := w.receive(realtime.AssistantAudio, "one"); audio.ToolTurn != first.ToolTurn {
		t.Fatalf("音频工具轮次 = %d，预期 %d", audio.ToolTurn, first.ToolTurn)
	}
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"during","name":"run_task","arguments":"{}"}]}`)
	if ev := w.receive(realtime.ToolCall, "one"); ev.CallID != "during" {
		t.Fatalf("唯一候选工具 = %q", ev.CallID)
	}

	w.cancelResponse()
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"late","name":"run_task","arguments":"{}"}]}`)
	w.checkToolResult("late", realtime.ToolCancelled)
	w.send(`{"type":"response.canceled","response_id":"one"}`)
	w.receive(realtime.ResponseCancelled, "one")

	w.send(`{"type":"response.output_audio.started","response_id":"two"}`,
		`{"type":"response.output_audio.started","response_id":"three"}`,
		`{"type":"response.function_call_arguments.done","items":[{"call_id":"ambiguous","name":"run_task","arguments":"{}"}]}`)
	w.checkToolResult("ambiguous", realtime.ToolCancelled)
	w.send(`{"type":"response.output_audio.done","response_id":"two"}`,
		`{"type":"response.function_call_arguments.done","items":[{"call_id":"resumed","name":"run_task","arguments":"{}"}]}`)
	w.receive(realtime.ResponseDone, "two")
	if ev := w.receive(realtime.ToolCall, "three"); ev.CallID != "resumed" {
		t.Fatalf("恢复后收到不应投递的工具 %q", ev.CallID)
	}
}

func TestVolcToolTurnDoesNotClaimUnrelatedMedia(t *testing.T) {
	w := openVolcWire(t, Provider{})
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"early","name":"run_task","arguments":"{}"}]}`)
	w.receive(realtime.ToolCall, "")
	w.send(`{"type":"response.output_audio.started","response_id":"unrelated"}`,
		`{"type":"response.output_text.delta","response_id":"unrelated","delta":"无关"}`)
	if ev := w.receive(realtime.AssistantText, "unrelated"); ev.ToolTurn != 0 {
		t.Fatalf("尚未回传工具结果时关联了无关媒体：%+v", ev)
	}
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"next","name":"run_task","arguments":"{}"}]}`)
	if ev := w.receive(realtime.ToolCall, "unrelated"); ev.CallID != "next" {
		t.Fatalf("新回复仍受旧工具占位阻塞：%+v", ev)
	}
}

func TestVolcToolTurnDoesNotClaimInsertedSpeech(t *testing.T) {
	w := openVolcWire(t, Provider{})
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"early","name":"run_task","arguments":"{}"}]}`)
	w.receive(realtime.ToolCall, "")
	if err := w.client.ToolResult("early", "done"); err != nil {
		t.Fatal(err)
	}
	w.checkToolResult("early", "done")
	if err := w.client.Say("后台任务结果"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.server.Read(w.ctx); err != nil {
		t.Fatal(err)
	}
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"overlap","name":"run_task","arguments":"{}"}]}`)
	w.checkToolResult("overlap", realtime.ToolCancelled)
	w.send(`{"type":"response.output_audio.started","response_id":"new"}`, untaggedAudio)
	if ev := w.receive(realtime.AssistantAudio, "new"); ev.ToolTurn != 0 {
		t.Fatalf("插播与工具回复重叠时沿用了工具轮次：%+v", ev)
	}
}

func (w *volcWire) checkToolResult(id, want string) {
	w.t.Helper()
	_, b, err := w.server.Read(w.ctx)
	var event struct {
		Type  string `json:"type"`
		Items []struct {
			CallID  string `json:"call_id"`
			Role    string `json:"role"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"items"`
	}
	if err != nil || json.Unmarshal(b, &event) != nil || event.Type != "conversation.item.create" || len(event.Items) != 1 {
		w.t.Fatalf("工具结果帧 = %s，错误 = %v", b, err)
	}
	item := event.Items[0]
	if item.CallID != id || item.Role != "tool" || len(item.Content) != 1 || item.Content[0].Text != want {
		w.t.Fatalf("工具结果帧 = %s，预期 %q %q", b, id, want)
	}
}

func TestVolcCancellingToolOnlyKeepsConnection(t *testing.T) {
	timers := make(chan func(), 2)
	w := openVolcWire(t, Provider{afterFunc: func(_ time.Duration, fire func()) func() bool {
		timers <- fire
		return func() bool { return true }
	}})
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"old","name":"run_task","arguments":"{}"}]}`)
	old := w.receive(realtime.ToolCall, "")
	if err := w.client.CancelResponse(); err != nil {
		t.Fatal(err)
	}
	if len(timers) != 0 {
		t.Fatal("纯工具轮不应等待提供方终止事件")
	}
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"next","name":"run_task","arguments":"{}"}]}`)
	next := w.receive(realtime.ToolCall, "")
	if next.CallID != "next" || next.ToolTurn <= old.ToolTurn {
		t.Fatalf("取消后仍复用工具轮 %d，旧轮 %d", next.ToolTurn, old.ToolTurn)
	}
}

func TestVolcStartsFreshToolRoundAfterVAD(t *testing.T) {
	w := openVolcWire(t, Provider{})
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"old","name":"run_task","arguments":"{}"}]}`)
	old := w.receive(realtime.ToolCall, "")
	w.send(`{"type":"conversation.item.input_audio_transcription.started"}`,
		`{"type":"conversation.item.input_audio_transcription.completed","text":"下一轮"}`,
		`{"type":"response.function_call_arguments.done","items":[{"call_id":"next","name":"run_task","arguments":"{}"}]}`)
	w.receive(realtime.SpeechStarted, "")
	w.receive(realtime.UserTranscript, "")
	next := w.receive(realtime.ToolCall, "")
	if next.CallID != "next" || next.ToolTurn <= old.ToolTurn {
		t.Fatalf("新工具轮 %d，预期独立于旧轮 %d", next.ToolTurn, old.ToolTurn)
	}
}

func TestVolcRejectsToolBeforeInsertedSpeechStarts(t *testing.T) {
	w := openVolcWire(t, Provider{})
	if err := w.client.Say("后台结果"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.server.Read(w.ctx); err != nil {
		t.Fatal(err)
	}
	w.send(`{"type":"response.function_call_arguments.done","items":[{"call_id":"overlap","name":"run_task","arguments":"{}"}]}`)
	w.checkToolResult("overlap", realtime.ToolCancelled)
}
