// Package speech 是按住说话的语音识别与播报：录音经识别成为普通的文字输入，Run 的回复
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
	"math"
	"strings"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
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
	SelectSpeech(events []*v2.Event, execID string) (eventID, text string)
}

// DefaultSelector 是领域中性的 L0 默认朗读选择器：选取同一执行中最后一条非空 OutputDelivered 文本，不嵌入产品 Markdown 清洗规则。
type DefaultSelector struct{}

func (DefaultSelector) SelectSpeech(events []*v2.Event, execID string) (eventID, text string) {
	for i := len(events) - 1; i >= 0; i-- {
		out := events[i].GetOutputDelivered()
		if out != nil && out.GetExecId() == execID {
			if t := strings.TrimSpace(DefaultDeliveredText(out)); t != "" {
				return events[i].GetId(), t
			}
		}
	}
	return "", ""
}

// DefaultDeliveredText 从 OutputDelivered 载荷提取领域中性朗读文本：优先 SpeechText 字段，其次 params_json 中的 speech_text、text。
func DefaultDeliveredText(out *v2.OutputDelivered) string {
	if out == nil {
		return ""
	}
	if t := strings.TrimSpace(out.GetSpeechText()); t != "" {
		return t
	}
	if len(out.GetParamsJson()) == 0 {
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
	Sessions      *service.Service
	DeliveredText func(*v2.OutputDelivered) string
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
		s.log().Warn("speech recognize failed", "session", st.SessionID, "err_code", tracing.ErrorCode(err))
	}
	return text, GatewayError(err)
}

// Speak 把指定执行的已交付输出合成为 WAV。执行不在投影中时返回 ErrNotFound，被替代或没有可朗读输出时返回 ErrConflict。
// 音色是提供商的默认音色。
func (s *Service) Speak(ctx context.Context, st *session.State, execID string) ([]byte, error) {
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
	if st.Executions.Get(execID) == nil {
		return nil, fmt.Errorf("%w: execution %s", service.ErrNotFound, execID)
	}
	if st.SupersededExecs[execID] {
		return nil, fmt.Errorf("%w: execution %s has been superseded", service.ErrConflict, execID)
	}
	var replies []*v2.Event
	sources := make(map[string]struct{})
	history, err := s.Sessions.Conversation(ctx, st, execID)
	if err != nil {
		return nil, err
	}
	for _, e := range history {
		out := e.GetOutputDelivered()
		if out == nil || out.GetExecId() != execID {
			continue
		}
		text := strings.TrimSpace(deliveredText(out))
		if text == "" {
			continue
		}
		replies = append(replies, &v2.Event{
			Id: e.GetId(),
			Payload: &v2.Event_OutputDelivered{
				OutputDelivered: &v2.OutputDelivered{
					ExecId:     execID,
					SpeechText: text,
				},
			},
		})
		sources[e.GetId()] = struct{}{}
	}
	source, text := selector.SelectSpeech(replies, execID)
	if strings.TrimSpace(text) == "" {
		return nil, fmt.Errorf("%w: execution %s has no output to speak", service.ErrConflict, execID)
	}
	if _, ok := sources[source]; source == "" || !ok {
		return nil, fmt.Errorf("%w: output source for execution %s", service.ErrNotFound, execID)
	}
	pcm, rate, err := s.Gateway.SynthesizeReply(ctx, admission(st, s.Gateway.TTSModel), text)
	if err != nil {
		if errors.Is(err, modelgw.ErrSpeechProvider) {
			s.log().Warn("speech synthesize failed", "session", st.SessionID, "exec", execID, "err_code", tracing.ErrorCode(err))
		}
		return nil, GatewayError(err)
	}
	return WAV(pcm, rate), nil
}

func admission(st *session.State, ref string) modelgw.Admission {
	targetRef := st.Target.GetTargetId()
	if v := st.Target.GetVersion(); v != "" {
		targetRef += "@" + v
	}
	return modelgw.Admission{
		Scope:         usage.Scope{SessionID: st.SessionID, BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser()},
		TargetID:      targetRef,
		AllowedModels: []string{ref},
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
	n := int64(len(pcm))
	if rate < 0 || int64(rate) > math.MaxUint32/2 || n < 0 || n > math.MaxUint32-36 {
		panic("speech: WAV header size out of range")
	}
	b := make([]byte, 44, 44+len(pcm))
	copy(b[0:], "RIFF")
	binary.LittleEndian.PutUint32(b[4:], uint32(n)+36)
	copy(b[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(b[16:], 16)
	binary.LittleEndian.PutUint16(b[20:], 1) // PCM
	binary.LittleEndian.PutUint16(b[22:], 1) // 单声道
	binary.LittleEndian.PutUint32(b[24:], uint32(rate))
	binary.LittleEndian.PutUint32(b[28:], uint32(rate*2))
	binary.LittleEndian.PutUint16(b[32:], 2)
	binary.LittleEndian.PutUint16(b[34:], 16)
	copy(b[36:], "data")
	binary.LittleEndian.PutUint32(b[40:], uint32(n))
	return append(b, pcm...)
}
