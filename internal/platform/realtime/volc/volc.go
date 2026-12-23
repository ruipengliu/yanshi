// Package volc 是豆包实时语音模型 3.0（Seeduplex，全双工版）的适配器。
//
// 协议：wss://openspeech.bytedance.com/api/v3/duplex/realtime/dialogue，鉴权头 X-Api-Key（新版控制台的 API Key），
// 每个事件是一条 JSON 文本帧，形态接近 OpenAI Realtime。实测（2026-10-11）的行为差异：
//   - 上行音频须严格按实时节奏发送（过快过慢都会报错），由调用方（internal/call）的节拍器保证；
//   - response.output_audio.delta 通常不带 response_id，仅从无歧义的音频起止边界归属；
//   - 函数调用挂起期间写入的上下文（conversation.item.create）会被忽略；回传结果可以延迟（实测 30 秒仍正常回复）；
//   - 被 response.cancel 中止的回复只有 response.canceled，没有 output_text.done / output_audio.done；
//   - 会话的第一轮约有 5K token 的内置文本输入（之后多数命中缓存）。
package volc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

const DefaultURL = "wss://openspeech.bytedance.com/api/v3/duplex/realtime/dialogue"

// DefaultVoice 是 AgentDef 未指定音色时使用的音色。
const DefaultVoice = "zh_female_vv_jupiter_bigtts"

type Provider struct {
	APIKey string
	Logger *slog.Logger
	// URL 为空时使用 DefaultURL。
	URL string
	// Relaxed 为 true 时使用普通审核。默认严格审核：语音边生成边播放，播出的内容只能依赖厂商的审核
	// （ADR-0023）。
	Relaxed bool
	// CancelTimeout 限制取消后等待回复终止的时间。非正值使用默认的 2 秒。
	CancelTimeout time.Duration
	afterFunc     func(time.Duration, func()) func() bool
}

func (p *Provider) url() string {
	if p.URL != "" {
		return p.URL
	}
	return DefaultURL
}

type session struct {
	conn   *websocket.Conn
	ctx    context.Context
	cancel context.CancelCauseFunc
	events chan realtime.Event

	wmu           sync.Mutex
	rmu           sync.Mutex
	responses     map[string]*audioResponse
	nextToolTurn  uint64
	logger        *slog.Logger
	cancelTimeout time.Duration
	afterFunc     func(time.Duration, func()) func() bool
	once          sync.Once
}

// Open 建立连接并创建会话，等到 session.created 后返回。
func (p *Provider) Open(ctx context.Context, cfg realtime.Config) (realtime.Session, error) {
	if p.APIKey == "" {
		return nil, errors.New("volc: API key is not configured")
	}
	h := http.Header{}
	h.Set("X-Api-Key", p.APIKey)
	dialCtx, cancelDial := context.WithTimeout(ctx, 15*time.Second)
	defer cancelDial()
	conn, resp, err := websocket.Dial(dialCtx, p.url(), &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("volc: dial: status %d: %w", resp.StatusCode, err)
		}
		return nil, fmt.Errorf("volc: dial: %w", err)
	}
	conn.SetReadLimit(4 << 20)
	sctx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	s := &session{conn: conn, ctx: sctx, cancel: cancel, events: make(chan realtime.Event, 256),
		responses: map[string]*audioResponse{}, logger: p.Logger, cancelTimeout: p.CancelTimeout, afterFunc: p.afterFunc}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if s.cancelTimeout <= 0 {
		s.cancelTimeout = 2 * time.Second
	}
	if s.afterFunc == nil {
		s.afterFunc = func(d time.Duration, f func()) func() bool { return time.AfterFunc(d, f).Stop }
	}

	voice := cfg.Voice
	if voice == "" {
		voice = DefaultVoice
	}
	tools := []map[string]any{}
	for _, t := range cfg.Tools {
		var params any
		if err := json.Unmarshal([]byte(t.ParametersJSON), &params); err != nil {
			conn.CloseNow()
			cancel(nil)
			return nil, fmt.Errorf("volc: tool %s parameters: %w", t.Name, err)
		}
		tools = append(tools, map[string]any{"type": "function", "name": t.Name, "description": t.Description, "parameters": params})
	}
	create := map[string]any{
		"type": "session.create",
		"session": map[string]any{
			"model":        cfg.Model,
			"instructions": cfg.Instructions,
			"audio": map[string]any{
				"input":  map[string]any{"format": map[string]any{"type": "pcm", "rate": realtime.InputSampleRate}},
				"output": map[string]any{"format": map[string]any{"type": "pcm_s16le", "rate": realtime.OutputSampleRate}, "voice": voice},
			},
			"tools": tools,
		},
		"extension": map[string]any{"dialog": map[string]any{"extra": map[string]any{"strict_audit": !p.Relaxed}}},
	}
	if err := s.write(create); err != nil {
		s.Close()
		return nil, err
	}
	// 等待 session.created；之后的事件交给读循环。
	for {
		var ev map[string]any
		if err := s.read(dialCtx, &ev); err != nil {
			s.Close()
			return nil, fmt.Errorf("volc: waiting for session.created: %w", err)
		}
		switch ev["type"] {
		case "session.created":
			go s.loop()
			if len(cfg.History) > 0 {
				if err := s.AddContext(cfg.History); err != nil {
					s.Close()
					return nil, err
				}
			}
			return s, nil
		case "error":
			s.Close()
			return nil, fmt.Errorf("volc: session.create: %s", errorText(ev))
		}
	}
}

// errorText 是厂商错误的错误码（model.ErrorCode）：错误消息可能回显对话内容，不进日志。
func errorText(ev map[string]any) string {
	b, _ := json.Marshal(ev["error"])
	if c := model.ErrorCode(b); c != "" {
		return "error " + c
	}
	return "error"
}

func (s *session) write(v any) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	return s.writeLocked(v)
}

func (s *session) writeLocked(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	if err := s.conn.Write(ctx, websocket.MessageText, b); err != nil {
		return fmt.Errorf("volc: write: %w", err)
	}
	return nil
}

func (s *session) read(ctx context.Context, v any) error {
	typ, b, err := s.conn.Read(ctx)
	if err != nil {
		return err
	}
	if typ != websocket.MessageText {
		return errors.New("volc: unexpected binary frame")
	}
	return json.Unmarshal(b, v)
}

// wire 是下行事件中用到的字段。
type wire struct {
	Type       string `json:"type"`
	Delta      string `json:"delta"`
	Text       string `json:"text"`
	ResponseID string `json:"response_id"`
	StatusCode string `json:"status_code"`
	Items      []struct {
		CallID    string `json:"call_id"`
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"items"`
	Response struct {
		ID    string `json:"id"`
		Usage struct {
			InputDetails struct {
				Audio  uint64 `json:"audio_tokens"`
				Text   uint64 `json:"text_tokens"`
				Cached uint64 `json:"cached_tokens"`
			} `json:"input_token_details"`
			OutputDetails struct {
				Audio uint64 `json:"audio_tokens"`
				Text  uint64 `json:"text_tokens"`
			} `json:"output_token_details"`
		} `json:"usage"`
	} `json:"response"`
	Error json.RawMessage `json:"error"`
}

func (s *session) emit(e realtime.Event) {
	select {
	case s.events <- e:
	case <-s.ctx.Done():
	}
}

func (s *session) loop() {
	defer s.finishEvents()
	var speechPending bool
	confirmSpeech := func(text string) {
		if speechPending && strings.TrimSpace(text) != "" {
			speechPending = false
			s.emit(realtime.Event{Kind: realtime.SpeechStarted})
		}
	}
	for s.ctx.Err() == nil {
		var w wire
		if err := s.read(s.ctx, &w); err != nil {
			if s.ctx.Err() == nil {
				s.emit(realtime.Event{Kind: realtime.Failed, Err: fmt.Errorf("volc: read: %w", err)})
			}
			return
		}
		switch w.Type {
		case "conversation.item.input_audio_transcription.started":
			s.noteSpeechStarted()
			speechPending = true
		case "conversation.item.input_audio_transcription.delta":
			confirmSpeech(w.Delta)
			// 实测增量是识别中的整句（随识别修正），不是新增的字：直接取用，累积会重叠成"帮帮我帮我查……"。
			s.emit(realtime.Event{Kind: realtime.UserTranscript, Text: w.Delta})
		case "conversation.item.input_audio_transcription.completed":
			confirmSpeech(w.Text)
			speechPending = false
			s.emit(realtime.Event{Kind: realtime.UserTranscript, Text: w.Text, Final: true})
		case "response.output_audio.started":
			s.expectAudio(w.ResponseID, true)
		case "response.output_text.delta":
			var turn uint64
			if w.ResponseID != "" {
				turn = s.expectAudio(w.ResponseID, false)
			}
			s.emit(realtime.Event{Kind: realtime.AssistantText, ResponseID: w.ResponseID, ToolTurn: turn, Text: w.Delta})
		case "response.output_text.done":
			s.emit(realtime.Event{Kind: realtime.AssistantText, ResponseID: w.ResponseID, ToolTurn: s.responseToolTurn(w.ResponseID), Text: w.Text, Final: true})
		case "response.output_audio.delta":
			id := s.audioID(w.ResponseID)
			if id == "" {
				metrics.CallOutputAudioDropped.WithLabelValues("unattributed").Inc()
				continue
			}
			pcm, err := base64.StdEncoding.DecodeString(w.Delta)
			if err != nil {
				s.emit(realtime.Event{Kind: realtime.Failed, Err: fmt.Errorf("volc: audio: %w", err)})
				return
			}
			s.emit(realtime.Event{Kind: realtime.AssistantAudio, ResponseID: id, ToolTurn: s.responseToolTurn(id), Audio: pcm})
		case "response.output_audio.done":
			if id := s.endAudio(w.ResponseID, false); id != "" {
				s.emit(realtime.Event{Kind: realtime.ResponseDone, ResponseID: id})
			}
		case "response.canceled":
			s.endAudio(w.ResponseID, true)
			// 从本地水位推定的 ID 只用于音频归属，不能充当远端终止证据。
			if w.ResponseID != "" {
				s.emit(realtime.Event{Kind: realtime.ResponseCancelled, ResponseID: w.ResponseID})
			}
		case "response.function_call_arguments.done":
			for _, it := range w.Items {
				if it.CallID == "" {
					continue
				}
				id, turn, rejected := s.attributeToolCall(it.CallID)
				if rejected != "" {
					metrics.CallToolCallbacksDropped.WithLabelValues(rejected).Inc()
					s.logger.Warn("volc tool callback dropped", "tool_call", it.CallID)
					if err := s.ToolResult(it.CallID, realtime.ToolCancelled); err != nil {
						s.emit(realtime.Event{Kind: realtime.Failed, Err: errors.New("volc: tool cancellation reply failed")})
						return
					}
					continue
				}
				s.emit(realtime.Event{Kind: realtime.ToolCall, ResponseID: id, ToolTurn: turn,
					CallID: it.CallID, Name: it.Name, Arguments: it.Arguments})
			}
		case "response.done":
			id := w.ResponseID
			if id == "" {
				id = w.Response.ID
			}
			s.endTextOnly(id)
			u := w.Response.Usage
			s.emit(realtime.Event{Kind: realtime.UsageReport, Usage: realtime.Usage{
				InputText: u.InputDetails.Text, InputAudio: u.InputDetails.Audio, CachedInput: u.InputDetails.Cached,
				OutputText: u.OutputDetails.Text, OutputAudio: u.OutputDetails.Audio}})
		case "session.closed":
			return
		case "error":
			s.emit(realtime.Event{Kind: realtime.Failed, Err: fmt.Errorf("volc: error %s", model.ErrorCode(w.Error))})
			return
		}
	}
}

func (s *session) Audio(pcm []byte) error {
	return s.write(map[string]any{"type": "input_audio_buffer.append", "audio": base64.StdEncoding.EncodeToString(pcm)})
}

func (s *session) Mute(muted bool) error {
	if muted {
		return s.write(map[string]any{"type": "input_audio_mute.commit"})
	}
	return s.write(map[string]any{"type": "input_audio_unmute.commit"})
}

func (s *session) CancelResponse() error {
	if !s.beginCancel() {
		return nil
	}
	return s.write(map[string]any{"type": "response.cancel"})
}

func (s *session) ToolResult(callID, output string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	s.toolResultStarting(callID)
	return s.writeLocked(map[string]any{"type": "conversation.item.create", "items": []any{map[string]any{
		"call_id": callID, "role": "tool", "content": []any{map[string]any{"type": "input_text", "text": output}}}}})
}

func (s *session) Say(text string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	s.noteSay()
	return s.writeLocked(map[string]any{"type": "speech_text_buffer.commit", "text": text})
}

// maxContextTurns 是一次补充上下文的上限（文档：每次最多 20 轮完整 QA）。
const maxContextTurns = 40

func (s *session) AddContext(turns []realtime.Turn) error {
	if len(turns) > maxContextTurns {
		turns = turns[len(turns)-maxContextTurns:]
	}
	var items []any
	for _, t := range turns {
		// 实测：两种角色的内容都须写成 input_text，写成 output_text 时 assistant 的内容为空。
		items = append(items, map[string]any{"type": "message", "role": t.Role,
			"content": []any{map[string]any{"type": "input_text", "text": t.Text}}})
	}
	if len(items) == 0 {
		return nil
	}
	return s.write(map[string]any{"type": "conversation.item.create", "items": items})
}

func (s *session) Events() <-chan realtime.Event { return s.events }

func (s *session) Close() error {
	s.once.Do(func() {
		_ = s.write(map[string]any{"type": "session.close"})
		s.cancel(nil)
		_ = s.conn.Close(websocket.StatusNormalClosure, "")
	})
	return nil
}
