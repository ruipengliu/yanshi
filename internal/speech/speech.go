// Package speech 是按住说话的语音识别与播报（docs/guides/speech.md）：录音经识别成为普通的文字输入，Run 的回复
// 经合成读给用户。模型只看到文字，音频既不交给模型，也不进日志或工件：识别与合成是无状态的转换，结果只返回给
// 发起的客户端。识别出的文字由客户端提交。朗读策略选择已持久化的回复，网关核对来源并检查送往提供商的文字。
package speech

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/model"
	"yanshi/internal/modelgw"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/usage"
)

// Provider 是语音识别与合成的提供商。
type Provider interface {
	// Recognize 识别一段音频，返回文字与音频时长；没有话语时返回空文字。
	Recognize(ctx context.Context, audio []byte) (string, time.Duration, error)
	// Synthesize 把 text 合成为 PCM 16 位单声道语音，返回采样率。
	Synthesize(ctx context.Context, text string) ([]byte, int, error)
}

var (
	// ErrNotConfigured 表示部署没有配置语音提供商。
	ErrNotConfigured = errors.New("speech is not configured")
	// ErrProvider 表示语音提供商调用失败。
	ErrProvider = errors.New("speech provider unavailable")
	// ErrUnavailable 表示语音准入所需的删除或配额检查不可用。
	ErrUnavailable = errors.New("speech admission unavailable")
	// ErrTimeout 表示语音调用已过期、超时或取消。
	ErrTimeout = errors.New("speech call timed out")
)

// MaxAudioBytes 是一段录音的上限，相当于约两分钟的 16 kHz WAV。
const MaxAudioBytes = 4 << 20

type Selector interface {
	SelectSpeech(events []*v1.Event, runID string) (eventID, text string)
}

// DefaultSelector 是领域中性的 L0 默认朗读选择器：选取同一执行中最后一条非空回复，不嵌入产品 Markdown 清洗规则。
type DefaultSelector struct{}

func (DefaultSelector) SelectSpeech(events []*v1.Event, runID string) (eventID, text string) {
	for i := len(events) - 1; i >= 0; i-- {
		m := events[i].GetAssistantMessage()
		if m.GetRunId() == runID {
			if t := strings.TrimSpace(model.Text(m.GetContent())); t != "" {
				return events[i].GetId(), t
			}
		}
	}
	return "", ""
}

// DefaultDeliveredText 从 OutputDelivered 载荷提取领域中性朗读文本：优先 speech_text，其次 text。
func DefaultDeliveredText(out *v1.OutputDelivered) string {
	if out == nil || len(out.GetParamsJson()) == 0 {
		return ""
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(out.GetParamsJson(), &fields) != nil {
		return ""
	}
	for _, key := range []string{"speech_text", "text"} {
		var text string
		if json.Unmarshal(fields[key], &text) == nil && strings.TrimSpace(text) != "" {
			return text
		}
	}
	return ""
}

type Service struct {
	DeliveredText func(*v1.OutputDelivered) string
	Gateway       *modelgw.Gateway
	Selector      Selector
	Logger        *slog.Logger
}

func (s *Service) log() *slog.Logger {
	if s.Logger == nil {
		return slog.Default()
	}
	return s.Logger
}

// Transcribe 识别一段录音。调用方须已确认请求方有权访问 st 所属的 Session。与 Call 一样，配额用尽时拒绝。
func (s *Service) Transcribe(ctx context.Context, st *session.State, audio []byte) (string, error) {
	if s == nil || s.Gateway == nil || s.Gateway.Speech == nil {
		return "", ErrNotConfigured
	}
	if len(audio) == 0 || len(audio) > MaxAudioBytes {
		return "", fmt.Errorf("%w: audio must be 1 to %d bytes", service.ErrInvalid, MaxAudioBytes)
	}
	text, err := s.Gateway.Transcribe(ctx, admission(st, s.Gateway.ASRModel), audio)
	if errors.Is(err, modelgw.ErrSpeechProvider) {
		s.log().Warn("speech recognize failed", "session", st.SessionID, "err", err)
	}
	return text, GatewayError(err)
}

// Speak 把 Run 的回复合成为 WAV。Run 不在投影中时返回 ErrNotFound，被替代或没有文字回复时返回 ErrConflict。
// 音色是提供商的默认音色：AgentDef 的通话音色属于实时语音模型，语音合成不一定有。
func (s *Service) Speak(ctx context.Context, st *session.State, runID string) ([]byte, error) {
	if s == nil || s.Gateway == nil || s.Gateway.Speech == nil {
		return nil, ErrNotConfigured
	}
	selector := s.Selector
	if selector == nil {
		selector = DefaultSelector{}
	}
	deliveredText := s.DeliveredText
	if deliveredText == nil {
		deliveredText = DefaultDeliveredText
	}
	if st.Run(runID) == nil {
		return nil, fmt.Errorf("%w: run %s", service.ErrNotFound, runID)
	}
	if st.SupersededRuns[runID] {
		return nil, fmt.Errorf("%w: run %s has been superseded", service.ErrConflict, runID)
	}
	var replies []*v1.Event
	sources := make(map[string]struct{})
	for _, e := range st.History {
		var text string
		if m := e.GetAssistantMessage(); m.GetRunId() == runID {
			text = model.Text(m.GetContent())
		} else if out := e.GetOutputDelivered(); out.GetRunId() == runID {
			text = deliveredText(out)
		}
		if strings.TrimSpace(text) == "" {
			continue
		}
		replies = append(replies, &v1.Event{Id: e.GetId(), Payload: &v1.Event_AssistantMessage{
			AssistantMessage: &v1.AssistantMessage{RunId: runID, Content: model.TextBlocks(text)},
		}})
		sources[e.GetId()] = struct{}{}
	}
	source, text := selector.SelectSpeech(replies, runID)
	if text == "" {
		return nil, fmt.Errorf("%w: run %s has no reply to speak", service.ErrConflict, runID)
	}
	if _, ok := sources[source]; source == "" || !ok {
		return nil, fmt.Errorf("%w: reply source for run %s", service.ErrNotFound, runID)
	}
	pcm, rate, err := s.Gateway.SynthesizeReply(ctx, admission(st, s.Gateway.TTSModel), text)
	if err != nil {
		if errors.Is(err, modelgw.ErrSpeechProvider) {
			s.log().Warn("speech synthesize failed", "session", st.SessionID, "run", runID, "err", err)
		}
		return nil, GatewayError(err)
	}
	return WAV(pcm, rate), nil
}

func admission(st *session.State, ref string) modelgw.Admission {
	return modelgw.Admission{
		Scope: usage.Scope{SessionID: st.SessionID, BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()},
		Agent: st.Agent.GetName() + "@" + st.Agent.GetVersion(), AllowedModels: []string{ref},
	}
}

// GatewayError 沿用语音 HTTP 接口的错误分类。
func GatewayError(err error) error {
	switch {
	case errors.Is(err, modelgw.ErrDeletionCheck), errors.Is(err, modelgw.ErrQuotaCheck):
		return ErrUnavailable
	case errors.Is(err, modelgw.ErrExpired), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return ErrTimeout
	case errors.Is(err, modelgw.ErrNotConfigured):
		return ErrNotConfigured
	case errors.Is(err, modelgw.ErrSpeechProvider):
		return ErrProvider
	case errors.Is(err, modelgw.ErrDeleted):
		return service.ErrNotFound
	}
	return err
}

// WAV 给 PCM 16 位单声道加上 WAV 头，浏览器可以直接播放。
func WAV(pcm []byte, rate int) []byte {
	b := make([]byte, 44, 44+len(pcm))
	copy(b[0:], "RIFF")
	binary.LittleEndian.PutUint32(b[4:], uint32(36+len(pcm)))
	copy(b[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(b[16:], 16)
	binary.LittleEndian.PutUint16(b[20:], 1) // PCM
	binary.LittleEndian.PutUint16(b[22:], 1) // 单声道
	binary.LittleEndian.PutUint32(b[24:], uint32(rate))
	binary.LittleEndian.PutUint32(b[28:], uint32(rate*2))
	binary.LittleEndian.PutUint16(b[32:], 2)
	binary.LittleEndian.PutUint16(b[34:], 16)
	copy(b[36:], "data")
	binary.LittleEndian.PutUint32(b[40:], uint32(len(pcm)))
	return append(b, pcm...)
}
