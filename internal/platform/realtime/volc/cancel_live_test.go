package volc

import (
	"context"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

// TestLiveCancelWire 只记录事件类型和 ID 的有无，核对取消与下一轮音频的线协议顺序。
func TestLiveCancelWire(t *testing.T) {
	key := os.Getenv("VOLC_SPEECH_API_KEY")
	if os.Getenv("YANSHI_TEST_VOLC") == "" || key == "" {
		t.Skip("YANSHI_TEST_VOLC and VOLC_SPEECH_API_KEY not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	h := http.Header{}
	h.Set("X-Api-Key", key)
	ws, _, err := websocket.Dial(ctx, DefaultURL, &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	ws.SetReadLimit(4 << 20)
	// 只使用适配器的帧读写方法，直接观察原始生命周期事件。
	s := &session{conn: ws, ctx: ctx}
	send := func(msg map[string]any) {
		t.Helper()
		if err := s.write(msg); err != nil {
			t.Fatal(err)
		}
	}
	read := func(kind string) wire {
		t.Helper()
		for {
			var ev wire
			if err := s.read(ctx, &ev); err != nil {
				t.Fatalf("等 %s：%v", kind, err)
			}
			switch ev.Type {
			case "error":
				t.Fatalf("等 %s 时提供方报错：%s", kind, model.ErrorCode(ev.Error))
			case kind:
				t.Logf("收到 %s，含回复 ID = %t", ev.Type, ev.ResponseID != "")
				return ev
			}
		}
	}
	send(map[string]any{"type": "session.create", "session": map[string]any{
		"model": "1.2.6.1", "instructions": "按请求原样播报。",
		"audio": map[string]any{
			"input":  map[string]any{"format": map[string]any{"type": "pcm", "rate": realtime.InputSampleRate}},
			"output": map[string]any{"format": map[string]any{"type": "pcm_s16le", "rate": realtime.OutputSampleRate}, "voice": DefaultVoice},
		},
	}})
	read("session.created")
	go func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		pcm := make([]byte, realtime.FrameBytes)
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if s.Audio(pcm) != nil {
					return
				}
			}
		}
	}()
	send(map[string]any{"type": "speech_text_buffer.commit", "text": strings.Repeat("这是一次音频取消边界的探测。", 24)})
	first := read("response.output_audio.started")
	read("response.output_audio.delta")
	send(map[string]any{"type": "response.cancel"})
	stopped := read("response.canceled")
	send(map[string]any{"type": "speech_text_buffer.commit", "text": "现在检查下一轮语音。"})
	next := read("response.output_audio.started")
	read("response.output_audio.delta")
	if first.ResponseID == "" || next.ResponseID == "" || first.ResponseID == next.ResponseID {
		t.Fatal("音频起始事件无法区分前后回复")
	}
	if stopped.ResponseID != "" && stopped.ResponseID != first.ResponseID {
		t.Fatal("带 ID 的取消事件与旧回复不匹配")
	}
}
