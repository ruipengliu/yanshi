package openaicompat

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/model"
)

const (
	defaultTTSVoice      = "alloy"
	defaultPCMRate       = 24000
	defaultSpeechTimeout = 60 * time.Second
	maxSpeechPayload     = 16 << 20
)

// SpeechProvider 实现与 OpenAI 兼容的 ASR（/audio/transcriptions）与 TTS（/audio/speech）接口。
type SpeechProvider struct {
	ASRBaseURL string
	ASRAPIKey  string
	ASRHeaders map[string]string
	ASRModel   string

	TTSBaseURL string
	TTSAPIKey  string
	TTSHeaders map[string]string
	TTSModel   string
	TTSVoice   string

	Client *http.Client
	Guard  *model.Guard
}

func (p *SpeechProvider) withDefaultTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if p.Client != nil && p.Client.Timeout > 0 {
		return ctx, func() {}
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultSpeechTimeout)
}

func (p *SpeechProvider) Recognize(ctx context.Context, audio []byte) (string, time.Duration, error) {
	if p == nil || p.ASRBaseURL == "" || p.ASRModel == "" {
		return "", 0, errors.New("openaicompat: ASR provider is not configured")
	}
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	if err := mw.WriteField("model", p.ASRModel); err != nil {
		return "", 0, err
	}
	if err := mw.WriteField("response_format", "verbose_json"); err != nil {
		return "", 0, err
	}
	fw, err := mw.CreateFormFile("file", "audio.wav")
	if err != nil {
		return "", 0, err
	}
	if _, err := fw.Write(audio); err != nil {
		return "", 0, err
	}
	if err := mw.Close(); err != nil {
		return "", 0, err
	}
	payload := body.Bytes()
	headers := make(http.Header)
	headers.Set("Content-Type", mw.FormDataContentType())
	applySpeechHeaders(headers, p.ASRAPIKey, p.ASRHeaders)
	var text string
	var dur time.Duration
	err = p.Guard.Do(ctx, p.ASRModel, func(attemptCtx context.Context) (bool, error) {
		callCtx, cancel := p.withDefaultTimeout(attemptCtx)
		defer cancel()
		endpoint := model.HTTPEndpoint{BaseURL: p.ASRBaseURL, Client: p.Client}
		resp, err := endpoint.Post(callCtx, "/audio/transcriptions", p.ASRModel, headers, bytes.NewReader(payload))
		if err != nil {
			return true, err
		}
		defer func() { _ = resp.Body.Close() }()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSpeechPayload+1))
		if err != nil || len(raw) > maxSpeechPayload {
			return true, errors.New("openaicompat: ASR response read failed")
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return true, &model.ProviderError{
				Model:      p.ASRModel,
				Status:     resp.StatusCode,
				Code:       model.ErrorCode(raw),
				RetryAfter: model.RetryAfter(resp.Header, time.Now()),
			}
		}
		var parsed struct {
			Text     string  `json:"text"`
			Duration float64 `json:"duration"`
		}
		if err := json.Unmarshal(raw, &parsed); err != nil {
			return false, err
		}
		dur = time.Duration(parsed.Duration * float64(time.Second))
		if dur <= 0 {
			dur = estimateWAVDuration(audio)
		}
		text = strings.TrimSpace(parsed.Text)
		return false, nil
	})
	if err != nil {
		return "", 0, err
	}
	return text, dur, nil
}

func (p *SpeechProvider) Synthesize(ctx context.Context, text string) ([]byte, int, error) {
	if p == nil || p.TTSBaseURL == "" || p.TTSModel == "" {
		return nil, 0, errors.New("openaicompat: TTS provider is not configured")
	}
	voice := p.TTSVoice
	if voice == "" {
		voice = defaultTTSVoice
	}
	payload, err := json.Marshal(map[string]string{
		"model":           p.TTSModel,
		"input":           text,
		"voice":           voice,
		"response_format": "pcm",
	})
	if err != nil {
		return nil, 0, err
	}
	headers := make(http.Header)
	headers.Set("Content-Type", "application/json")
	applySpeechHeaders(headers, p.TTSAPIKey, p.TTSHeaders)
	var outPCM []byte
	var outRate int
	err = p.Guard.Do(ctx, p.TTSModel, func(attemptCtx context.Context) (bool, error) {
		callCtx, cancel := p.withDefaultTimeout(attemptCtx)
		defer cancel()
		endpoint := model.HTTPEndpoint{BaseURL: p.TTSBaseURL, Client: p.Client}
		resp, err := endpoint.Post(callCtx, "/audio/speech", p.TTSModel, headers, bytes.NewReader(payload))
		if err != nil {
			return true, err
		}
		defer func() { _ = resp.Body.Close() }()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSpeechPayload+1))
		if err != nil || len(raw) > maxSpeechPayload {
			return true, errors.New("openaicompat: TTS response read failed")
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return true, &model.ProviderError{
				Model:      p.TTSModel,
				Status:     resp.StatusCode,
				Code:       model.ErrorCode(raw),
				RetryAfter: model.RetryAfter(resp.Header, time.Now()),
			}
		}
		if pcm, rate, ok := parseWAVPCM(raw); ok {
			outPCM, outRate = pcm, rate
			return false, nil
		}
		if len(raw)%2 != 0 {
			raw = raw[:len(raw)-1]
		}
		outPCM, outRate = raw, defaultPCMRate
		return false, nil
	})
	if err != nil {
		return nil, 0, err
	}
	return outPCM, outRate, nil
}

func applySpeechHeaders(dst http.Header, apiKey string, headers map[string]string) {
	if apiKey != "" {
		dst.Set("Authorization", "Bearer "+apiKey)
	}
	for k, v := range headers {
		dst.Set(k, v)
	}
}

func parseWAVPCM(data []byte) ([]byte, int, bool) {
	if len(data) < 44 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WAVE" {
		return nil, 0, false
	}
	rate := int(binary.LittleEndian.Uint32(data[24:28]))
	pos := 12
	for pos+8 <= len(data) {
		chunkID := string(data[pos : pos+4])
		size := int(binary.LittleEndian.Uint32(data[pos+4 : pos+8]))
		pos += 8
		if size < 0 || pos+size > len(data) {
			break
		}
		if chunkID == "data" && rate > 0 {
			return data[pos : pos+size], rate, true
		}
		pos += size
		if size%2 == 1 {
			pos++
		}
	}
	return nil, 0, false
}

func estimateWAVDuration(data []byte) time.Duration {
	if len(data) < 44 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WAVE" {
		return 0
	}
	byteRate := binary.LittleEndian.Uint32(data[28:32])
	pcm, _, ok := parseWAVPCM(data)
	if !ok || byteRate == 0 {
		return 0
	}
	return time.Duration(len(pcm)) * time.Second / time.Duration(byteRate)
}
