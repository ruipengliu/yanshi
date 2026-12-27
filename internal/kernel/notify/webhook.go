package notify

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrWebhookPush 表示签名推送 Webhook 返回了非成功状态或传输失败。
var ErrWebhookPush = errors.New("notify: webhook push failed")

// WebhookPusher 通过带 HMAC-SHA256 签名的 HTTP Webhook 投递零 PII 提醒载荷。
// 载荷只含事件种类、设备令牌与不透明 ID，不含任何用户输入或模型输出。
type WebhookPusher struct {
	URL     string
	Secret  string
	Timeout time.Duration
	Client  *http.Client
	Clock   clock.Clock
}

type webhookPushPayload struct {
	Kind         Kind   `json:"kind"`
	BusinessLine string `json:"business_line"`
	DeviceID     string `json:"device_id"`
	Platform     string `json:"platform"`
	PushToken    string `json:"push_token"`
	SessionID    string `json:"session_id"`
	ExecID       string `json:"exec_id,omitempty"`
	CallID       string `json:"call_id,omitempty"`
	Failed       bool   `json:"failed,omitempty"`
	Timestamp    int64  `json:"timestamp"`
}

func (p *WebhookPusher) Push(ctx context.Context, d *Device, m Message) error {
	if p == nil || p.URL == "" || d == nil {
		return ErrWebhookPush
	}
	now := time.Now()
	if p.Clock != nil {
		now = p.Clock.Now()
	}
	ts := strconv.FormatInt(now.Unix(), 10)
	body, err := json.Marshal(webhookPushPayload{
		Kind:         m.Kind,
		BusinessLine: d.BusinessLine,
		DeviceID:     d.DeviceID,
		Platform:     d.Platform,
		PushToken:    d.Token,
		SessionID:    m.SessionID,
		ExecID:       m.ExecID,
		CallID:       m.CallID,
		Failed:       m.Failed,
		Timestamp:    now.Unix(),
	})
	if err != nil {
		return err
	}
	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, p.URL, bytes.NewReader(body))
	if err != nil {
		return ErrWebhookPush
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Yanshi-Timestamp", ts)
	if p.Secret != "" {
		req.Header.Set("X-Yanshi-Signature", SignWebhookPayload(p.Secret, ts, body))
	}
	tracing.InjectHTTP(callCtx, req.Header)
	client := webhookHTTPClient(p.Client, timeout)
	resp, err := client.Do(req)
	if err != nil {
		return ErrWebhookPush
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode == http.StatusGone {
		return ErrInvalidToken
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%w: status %d", ErrWebhookPush, resp.StatusCode)
	}
	return nil
}

// SignWebhookPayload 计算 X-Yanshi-Signature 请求头的 HMAC-SHA256 签名值。
func SignWebhookPayload(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte{'.'})
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func webhookHTTPClient(base *http.Client, timeout time.Duration) *http.Client {
	var h http.Client
	if base != nil {
		h = *base
	}
	if h.Timeout == 0 || h.Timeout > timeout {
		h.Timeout = timeout
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &h
}
