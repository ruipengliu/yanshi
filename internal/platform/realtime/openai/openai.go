// Package openai 实现兼容 OpenAI Realtime API（WebSocket）的实时语音模型适配器。
//
// 上行音频按 16 kHz -> 24 kHz PCM16 小端线性重采样后以 Base64 编码发送；
// 下行音频与 OpenAI Realtime 默认输出格式一致（24 kHz PCM16 小端单声道）。
package openai

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/realtime"
)

const (
	// DefaultURL 是 OpenAI Realtime API 的默认 WebSocket 地址。
	DefaultURL = "wss://api.openai.com/v1/realtime"
	// DefaultTranscriptionModel 是未指定时用于用户语音转写的默认模型。
	DefaultTranscriptionModel = "gpt-4o-mini-transcribe"
	defaultMaxEventBytes      = 4 << 20
	writeTimeout              = 5 * time.Second
	eventBufferSize           = 256
)

// TurnDetection 配置服务端语音活动检测（VAD）策略。
type TurnDetection struct {
	Type              string  `json:"type"`
	Threshold         float64 `json:"threshold,omitempty"`
	PrefixPaddingMS   int     `json:"prefix_padding_ms,omitempty"`
	SilenceDurationMS int     `json:"silence_duration_ms,omitempty"`
}

// Provider 通过 WebSocket 连接兼容 OpenAI Realtime API 的端点。
type Provider struct {
	URL                string
	APIKey             string
	Headers            map[string]string
	HTTPClient         *http.Client
	DefaultVoice       string
	TurnDetection      *TurnDetection
	TranscriptionModel string
	MaxEventBytes      int64
	// SkipResample 为 true 时直接透传上行 PCM16 字节，否则按 16 kHz -> 24 kHz 重采样。
	SkipResample bool
}

// New 构造使用给定地址与密钥的 OpenAI Realtime Provider。
func New(endpoint, apiKey string) *Provider {
	return &Provider{URL: endpoint, APIKey: apiKey}
}

// Open 建立 WebSocket 连接并下发初始 session.update 与历史上下文。
func (p *Provider) Open(ctx context.Context, cfg realtime.Config) (realtime.Session, error) {
	if p == nil {
		return nil, errors.New("openai realtime: nil provider")
	}
	dialURL, err := p.dialURL(cfg.Model)
	if err != nil {
		return nil, err
	}
	hdr := make(http.Header)
	if p.APIKey != "" {
		hdr.Set("Authorization", "Bearer "+p.APIKey)
	}
	hdr.Set("OpenAI-Beta", "realtime=v1")
	for k, v := range p.Headers {
		hdr.Set(k, v)
	}
	conn, _, err := websocket.Dial(ctx, dialURL, &websocket.DialOptions{
		HTTPClient: p.HTTPClient,
		HTTPHeader: hdr,
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("openai realtime: dial failed: %w", ctxErr)
		}
		var urlErr *url.Error
		if errors.As(err, &urlErr) && urlErr.Timeout() {
			return nil, errors.New("openai realtime: dial timed out")
		}
		return nil, errors.New("openai realtime: dial failed")
	}
	maxBytes := p.MaxEventBytes
	if maxBytes <= 0 {
		maxBytes = defaultMaxEventBytes
	}
	conn.SetReadLimit(maxBytes)

	sctx, cancel := context.WithCancel(context.Background())
	s := &Session{
		conn:         conn,
		ctx:          sctx,
		cancel:       cancel,
		events:       make(chan realtime.Event, eventBufferSize),
		done:         make(chan struct{}),
		skipResample: p.SkipResample,
		userBuffers:  make(map[string]*strings.Builder),
	}

	if err := s.sendSessionUpdate(p, cfg); err != nil {
		_ = conn.CloseNow()
		cancel()
		return nil, err
	}
	if len(cfg.History) > 0 {
		if err := s.AddContext(cfg.History); err != nil {
			_ = conn.CloseNow()
			cancel()
			return nil, err
		}
	}
	go s.readLoop()
	return s, nil
}

func (p *Provider) dialURL(model string) (string, error) {
	base := strings.TrimSpace(p.URL)
	if base == "" {
		base = DefaultURL
	}
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("openai realtime: invalid url: %w", err)
	}
	if model != "" && !u.Query().Has("model") {
		q := u.Query()
		q.Set("model", model)
		u.RawQuery = q.Encode()
	}
	return u.String(), nil
}

// Session 表示与 OpenAI Realtime API 的一次全双工实时语音会话。
type Session struct {
	conn         *websocket.Conn
	ctx          context.Context
	cancel       context.CancelFunc
	events       chan realtime.Event
	done         chan struct{}
	skipResample bool

	writeMu sync.Mutex

	mu          sync.Mutex
	muted       bool
	closed      bool
	userBuffers map[string]*strings.Builder

	closeOnce sync.Once
}

func (s *Session) sendSessionUpdate(p *Provider, cfg realtime.Config) error {
	voice := cfg.Voice
	if voice == "" {
		voice = p.DefaultVoice
	}
	td := p.TurnDetection
	if td == nil {
		td = &TurnDetection{Type: "server_vad"}
	}
	txModel := strings.TrimSpace(p.TranscriptionModel)
	if txModel == "" {
		txModel = DefaultTranscriptionModel
	}
	tools := make([]map[string]any, 0, len(cfg.Tools))
	for _, t := range cfg.Tools {
		entry := map[string]any{
			"type":        "function",
			"name":        t.Name,
			"description": t.Description,
		}
		if raw := strings.TrimSpace(t.ParametersJSON); raw != "" {
			if !json.Valid([]byte(raw)) {
				return fmt.Errorf("openai realtime: invalid tool parameters json for %q", t.Name)
			}
			entry["parameters"] = json.RawMessage(raw)
		} else {
			entry["parameters"] = json.RawMessage(`{"type":"object"}`)
		}
		tools = append(tools, entry)
	}
	sess := map[string]any{
		"modalities":                []string{"audio", "text"},
		"input_audio_format":        "pcm16",
		"output_audio_format":       "pcm16",
		"input_audio_transcription": map[string]any{"model": txModel},
		"turn_detection":            td,
	}
	if cfg.Instructions != "" {
		sess["instructions"] = cfg.Instructions
	}
	if voice != "" {
		sess["voice"] = voice
	}
	if len(tools) > 0 {
		sess["tools"] = tools
	}
	return s.sendJSON(map[string]any{
		"type":    "session.update",
		"session": sess,
	})
}

func (s *Session) sendJSON(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.ctx.Err() != nil {
		return errors.New("openai realtime: session closed")
	}
	wctx, cancel := context.WithTimeout(s.ctx, writeTimeout)
	defer cancel()
	return s.conn.Write(wctx, websocket.MessageText, b)
}

// Audio 发送一帧上行 PCM16 小端音频；静音期间直接丢弃不发送。
func (s *Session) Audio(pcm []byte) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("openai realtime: session closed")
	}
	if s.muted || len(pcm) == 0 {
		s.mu.Unlock()
		return nil
	}
	out := pcm
	if !s.skipResample {
		out = resample16to24(pcm)
	}
	s.mu.Unlock()
	return s.sendJSON(map[string]any{
		"type":  "input_audio_buffer.append",
		"audio": base64.StdEncoding.EncodeToString(out),
	})
}

// Mute 切换麦克风静音状态。
func (s *Session) Mute(muted bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("openai realtime: session closed")
	}
	s.muted = muted
	return nil
}

// CancelResponse 请求服务端取消当前回复；终止证据由服务端 response.done(status=cancelled) 回传。
func (s *Session) CancelResponse() error {
	return s.sendJSON(map[string]any{"type": "response.cancel"})
}

// ToolResult 回传函数调用结果并触发模型继续生成回复。
func (s *Session) ToolResult(callID, output string) error {
	if err := s.sendJSON(map[string]any{
		"type": "conversation.item.create",
		"item": map[string]any{
			"type":    "function_call_output",
			"call_id": callID,
			"output":  output,
		},
	}); err != nil {
		return err
	}
	return s.sendJSON(map[string]any{"type": "response.create"})
}

// Say 请求模型原样播报指定文本。
func (s *Session) Say(text string) error {
	return s.sendJSON(map[string]any{
		"type": "response.create",
		"response": map[string]any{
			"modalities":   []string{"audio", "text"},
			"tool_choice":  "none",
			"instructions": "Repeat verbatim without adding or altering any words: " + text,
		},
	})
}

// AddContext 将历史对话写入会话上下文而不触发回复。
func (s *Session) AddContext(turns []realtime.Turn) error {
	for _, turn := range turns {
		role := turn.Role
		if role != "assistant" {
			role = "user"
		}
		contentType := "input_text"
		if role == "assistant" {
			contentType = "text"
		}
		if err := s.sendJSON(map[string]any{
			"type": "conversation.item.create",
			"item": map[string]any{
				"type": "message",
				"role": role,
				"content": []map[string]any{
					{"type": contentType, "text": turn.Text},
				},
			},
		}); err != nil {
			return err
		}
	}
	return nil
}

// Events 返回实时事件通道，会话结束时关闭。
func (s *Session) Events() <-chan realtime.Event { return s.events }

// Close 幂等关闭会话与底层 WebSocket 连接。
func (s *Session) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		s.cancel()
		err = s.conn.Close(websocket.StatusNormalClosure, "")
		<-s.done
	})
	return err
}

func (s *Session) emit(ev realtime.Event) {
	select {
	case <-s.ctx.Done():
	case s.events <- ev:
	}
}

func (s *Session) readLoop() {
	defer func() {
		close(s.events)
		close(s.done)
	}()
	for {
		_, data, err := s.conn.Read(s.ctx)
		if err != nil {
			if s.ctx.Err() == nil {
				s.emit(realtime.Event{Kind: realtime.Failed, Err: errors.New("openai realtime: connection closed")})
			}
			return
		}
		if fatalErr := s.handleEvent(data); fatalErr != nil {
			s.emit(realtime.Event{Kind: realtime.Failed, Err: fatalErr})
			return
		}
	}
}

type serverEvent struct {
	Type       string `json:"type"`
	ItemID     string `json:"item_id"`
	ResponseID string `json:"response_id"`
	Delta      string `json:"delta"`
	Transcript string `json:"transcript"`
	Text       string `json:"text"`
	CallID     string `json:"call_id"`
	Name       string `json:"name"`
	Arguments  string `json:"arguments"`
	Response   *struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Usage  *struct {
			InputTokens       uint64 `json:"input_tokens"`
			OutputTokens      uint64 `json:"output_tokens"`
			InputTokenDetails *struct {
				TextTokens   uint64 `json:"text_tokens"`
				AudioTokens  uint64 `json:"audio_tokens"`
				CachedTokens uint64 `json:"cached_tokens"`
			} `json:"input_token_details"`
			OutputTokenDetails *struct {
				TextTokens  uint64 `json:"text_tokens"`
				AudioTokens uint64 `json:"audio_tokens"`
			} `json:"output_token_details"`
		} `json:"usage"`
	} `json:"response"`
	Error *struct {
		Code string `json:"code"`
		Type string `json:"type"`
	} `json:"error"`
}

func (s *Session) handleEvent(raw []byte) error {
	var ev serverEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return errors.New("openai realtime: malformed server event")
	}
	switch ev.Type {
	case "input_audio_buffer.speech_started":
		s.emit(realtime.Event{Kind: realtime.SpeechStarted})
	case "conversation.item.input_audio_transcription.delta":
		// realtime.UserTranscript 在 Final=false 时约定为当前识别中的整句文本。
		s.mu.Lock()
		b := s.userBuffers[ev.ItemID]
		if b == nil {
			b = &strings.Builder{}
			s.userBuffers[ev.ItemID] = b
		}
		b.WriteString(ev.Delta)
		full := b.String()
		s.mu.Unlock()
		s.emit(realtime.Event{Kind: realtime.UserTranscript, Text: full, Final: false})
	case "conversation.item.input_audio_transcription.completed":
		s.mu.Lock()
		delete(s.userBuffers, ev.ItemID)
		s.mu.Unlock()
		s.emit(realtime.Event{Kind: realtime.UserTranscript, Text: ev.Transcript, Final: true})
	case "response.audio_transcript.delta", "response.output_audio_transcript.delta",
		"response.text.delta", "response.output_text.delta":
		s.emit(realtime.Event{Kind: realtime.AssistantText, ResponseID: ev.ResponseID, Text: ev.Delta, Final: false})
	case "response.audio_transcript.done", "response.output_audio_transcript.done":
		s.emit(realtime.Event{Kind: realtime.AssistantText, ResponseID: ev.ResponseID, Text: ev.Transcript, Final: true})
	case "response.text.done", "response.output_text.done":
		s.emit(realtime.Event{Kind: realtime.AssistantText, ResponseID: ev.ResponseID, Text: ev.Text, Final: true})
	case "response.audio.delta", "response.output_audio.delta":
		if ev.Delta == "" {
			return nil
		}
		pcm, err := base64.StdEncoding.DecodeString(ev.Delta)
		if err != nil {
			return errors.New("openai realtime: invalid audio base64")
		}
		s.emit(realtime.Event{Kind: realtime.AssistantAudio, ResponseID: ev.ResponseID, Audio: pcm})
	case "response.function_call_arguments.done":
		s.emit(realtime.Event{
			Kind:       realtime.ToolCall,
			ResponseID: ev.ResponseID,
			CallID:     ev.CallID,
			Name:       ev.Name,
			Arguments:  ev.Arguments,
		})
	case "response.done":
		if ev.Response == nil {
			return nil
		}
		id := ev.Response.ID
		if id == "" {
			id = ev.ResponseID
		}
		if u := ev.Response.Usage; u != nil {
			var ru realtime.Usage
			if u.InputTokenDetails != nil {
				ru.InputText = u.InputTokenDetails.TextTokens
				ru.InputAudio = u.InputTokenDetails.AudioTokens
				ru.CachedInput = u.InputTokenDetails.CachedTokens
			} else {
				ru.InputAudio = u.InputTokens
			}
			if u.OutputTokenDetails != nil {
				ru.OutputText = u.OutputTokenDetails.TextTokens
				ru.OutputAudio = u.OutputTokenDetails.AudioTokens
			} else {
				ru.OutputAudio = u.OutputTokens
			}
			s.emit(realtime.Event{Kind: realtime.UsageReport, ResponseID: id, Usage: ru})
		}
		if ev.Response.Status == "cancelled" {
			s.emit(realtime.Event{Kind: realtime.ResponseCancelled, ResponseID: id})
		}
		s.emit(realtime.Event{Kind: realtime.ResponseDone, ResponseID: id})
	case "error":
		// 取消已完成或不存在的回复属于竞态无害错误，不终止整个通话会话。
		if ev.Error != nil && ev.Error.Code == "response_cancel_not_active" {
			return nil
		}
		code := "unknown"
		if ev.Error != nil {
			if ev.Error.Code != "" {
				code = model.SafeCode(ev.Error.Code)
			} else if ev.Error.Type != "" {
				code = model.SafeCode(ev.Error.Type)
			}
			if code == "" {
				code = "unknown"
			}
		}
		return fmt.Errorf("openai realtime: server error code=%s", code)
	}
	return nil
}

// resample16to24 将 16 kHz PCM16 小端单声道按 2:3 线性插值重采样为 24 kHz PCM16。
func resample16to24(pcm []byte) []byte {
	n := len(pcm) / 2
	if n == 0 {
		return nil
	}
	in := make([]int32, n)
	for i := range n {
		lo := int32(pcm[i*2])
		hi := int32(pcm[i*2+1])
		v := (hi << 8) | lo
		if v >= 32768 {
			v -= 65536
		}
		in[i] = v
	}
	outCount := (n * 3) / 2
	if outCount == 0 {
		outCount = 1
	}
	out := make([]byte, outCount*2)
	for oi := range outCount {
		// 输入位置 pos = oi * 2 / 3，按 3 分相精确线性插值避免浮点误差。
		idx := (oi * 2) / 3
		rem := (oi * 2) % 3
		var sample int32
		if rem == 0 {
			sample = in[idx]
		} else {
			a := in[idx]
			b := a
			if idx+1 < n {
				b = in[idx+1]
			}
			sample = (a*(3-int32(rem)) + b*int32(rem)) / 3
		}
		if sample > 32767 {
			sample = 32767
		} else if sample < -32768 {
			sample = -32768
		}
		out[oi*2] = byte(sample & 0xff)
		out[oi*2+1] = byte((sample >> 8) & 0xff)
	}
	return out
}
