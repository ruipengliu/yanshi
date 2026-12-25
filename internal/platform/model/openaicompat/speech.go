package openaicompat

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"time"
)

const (
	defaultTTSVoice  = "alloy"
	defaultPCMRate   = 24000
	maxSpeechPayload = 16 << 20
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
}

func (p *SpeechProvider) httpClient() *http.Client {
	if p.Client != nil {
		return p.Client
	}
	return &http.Client{Timeout: 60 * time.Second}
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
	endpoint := strings.TrimRight(p.ASRBaseURL, "/") + "/audio/transcriptions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &body)
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	applySpeechHeaders(req, p.ASRAPIKey, p.ASRHeaders)
	resp, err := p.httpClient().Do(req)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSpeechPayload+1))
	if err != nil || len(raw) > maxSpeechPayload {
		return "", 0, errors.New("openaicompat: ASR response read failed")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", 0, fmt.Errorf("openaicompat: ASR HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		Text     string  `json:"text"`
		Duration float64 `json:"duration"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", 0, err
	}
	dur := time.Duration(parsed.Duration * float64(time.Second))
	if dur <= 0 {
		dur = estimateWAVDuration(audio)
	}
	return strings.TrimSpace(parsed.Text), dur, nil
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
	endpoint := strings.TrimRight(p.TTSBaseURL, "/") + "/audio/speech"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	applySpeechHeaders(req, p.TTSAPIKey, p.TTSHeaders)
	resp, err := p.httpClient().Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSpeechPayload+1))
	if err != nil || len(raw) > maxSpeechPayload {
		return nil, 0, errors.New("openaicompat: TTS response read failed")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, 0, fmt.Errorf("openaicompat: TTS HTTP %d", resp.StatusCode)
	}
	if pcm, rate, ok := parseWAVPCM(raw); ok {
		return pcm, rate, nil
	}
	if len(raw)%2 != 0 {
		raw = raw[:len(raw)-1]
	}
	return raw, defaultPCMRate, nil
}

func applySpeechHeaders(req *http.Request, apiKey string, headers map[string]string) {
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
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
