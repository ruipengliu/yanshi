package node

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// WebhookWaker 通过带 HMAC-SHA256 签名的 HTTP Webhook 唤醒离线设备所在的 HostApp。
type WebhookWaker struct {
	URL     string
	Secret  string
	Timeout time.Duration
	Client  *http.Client
	Clock   clock.Clock
	Logger  *slog.Logger
}

type wakePayload struct {
	NodeID    string `json:"node_id"`
	Kind      string `json:"kind,omitempty"`
	Label     string `json:"label,omitempty"`
	Timestamp int64  `json:"timestamp"`
}

// Wake 发送零 PII 设备唤醒通知；失败只记录受控错误码。
func (w *WebhookWaker) Wake(ctx context.Context, info *Info) {
	if w == nil || w.URL == "" || info == nil {
		return
	}
	now := time.Now()
	if w.Clock != nil {
		now = w.Clock.Now()
	}
	ts := strconv.FormatInt(now.Unix(), 10)
	body, err := json.Marshal(wakePayload{
		NodeID:    info.NodeID,
		Kind:      info.Kind,
		Label:     info.Label,
		Timestamp: now.Unix(),
	})
	if err != nil {
		return
	}
	timeout := w.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, w.URL, bytes.NewReader(body))
	if err != nil {
		w.logWarn(info.NodeID, err)
		return
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Yanshi-Timestamp", ts)
	if w.Secret != "" {
		req.Header.Set("X-Yanshi-Signature", notify.SignWebhookPayload(w.Secret, ts, body))
	}
	tracing.InjectHTTP(callCtx, req.Header)
	var client http.Client
	if w.Client != nil {
		client = *w.Client
	}
	if client.Timeout == 0 || client.Timeout > timeout {
		client.Timeout = timeout
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		w.logWarn(info.NodeID, err)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if w.Logger != nil {
			w.Logger.Warn("node wake webhook rejected", "node", info.NodeID, "status", resp.StatusCode)
		}
	}
}

func (w *WebhookWaker) logWarn(nodeID string, err error) {
	if w.Logger != nil {
		w.Logger.Warn("node wake webhook failed", "node", nodeID, "err_code", tracing.ErrorCode(err))
	}
}
