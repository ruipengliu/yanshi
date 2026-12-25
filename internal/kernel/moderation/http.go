package moderation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

const (
	// DefaultHTTPTimeout 是外部审核 Webhook 的默认超时时间。
	DefaultHTTPTimeout = 3 * time.Second
	maxHTTPResponse    = 64 << 10
)

// HTTP 调用外部内容安全 Webhook 进行审核：任何网络故障、超时、非 200 响应或畸形响应均返回错误，
// 由 Check 包装为 ErrUnavailable 挂起重试；错误信息不携带登记 URL 与送审原文。
type HTTP struct {
	URL     string
	Headers map[string]string
	Timeout time.Duration
	Client  *http.Client
	// AllowMedia 为 true 时将图片/音频的结构化元数据（MIME、大小、SHA-256）转发给审核服务，默认仍按 fail-closed 拒绝。
	AllowMedia bool
}

type httpMedia struct {
	MimeType string `json:"mime_type"`
	Size     int64  `json:"size,omitempty"`
	SHA256   string `json:"sha256,omitempty"`
}

type httpRequest struct {
	Stage        Stage       `json:"stage"`
	BusinessLine string      `json:"business_line,omitempty"`
	Text         string      `json:"text"`
	Images       []httpMedia `json:"images,omitempty"`
	Audio        []httpMedia `json:"audio,omitempty"`
}

type httpResponse struct {
	Block  *bool    `json:"block"`
	Labels []string `json:"labels"`
}

func (h HTTP) Check(ctx context.Context, req Request) (Verdict, error) {
	if h.URL == "" {
		return Verdict{}, errors.New("moderation http: empty endpoint")
	}
	if (len(req.Images) > 0 || len(req.Audio) > 0) && !h.AllowMedia {
		return Verdict{}, errors.New("moderation http: media moderation unsupported")
	}
	body := httpRequest{
		Stage:        req.Stage,
		BusinessLine: req.BusinessLine,
		Text:         req.Text,
	}
	for _, img := range req.Images {
		body.Images = append(body.Images, httpMedia{
			MimeType: img.MimeType,
			Size:     img.Size,
			SHA256:   img.SHA256,
		})
	}
	for _, aud := range req.Audio {
		body.Audio = append(body.Audio, httpMedia{
			MimeType: aud.MimeType,
			Size:     aud.Size,
			SHA256:   aud.SHA256,
		})
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return Verdict{}, err
	}
	timeout := h.Timeout
	if timeout <= 0 {
		timeout = DefaultHTTPTimeout
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, h.URL, bytes.NewReader(payload))
	if err != nil {
		return Verdict{}, errors.New("moderation http: invalid request")
	}
	for k, v := range h.Headers {
		httpReq.Header.Set(k, v)
	}
	tracing.InjectHTTP(callCtx, httpReq.Header)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")

	hc := h.Client
	if hc == nil {
		hc = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	resp, err := hc.Do(httpReq)
	if err != nil {
		return Verdict{}, errors.New("moderation http: request failed")
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return Verdict{}, fmt.Errorf("moderation http: status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponse+1))
	if err != nil || len(raw) > maxHTTPResponse {
		return Verdict{}, errors.New("moderation http: invalid response size")
	}
	var out httpResponse
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil {
		return Verdict{}, errors.New("moderation http: unparsable response")
	}
	if dec.More() {
		return Verdict{}, errors.New("moderation http: trailing data")
	}
	if out.Block == nil {
		return Verdict{}, errors.New("moderation http: missing block verdict")
	}
	return Verdict{Block: *out.Block, Labels: out.Labels}, nil
}
