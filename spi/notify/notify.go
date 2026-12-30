// Package notify defines the public outbound notification and device-wakeup
// SPIs for Yanshi. Built-in implementations include log and HMAC-signed webhooks;
// company-cloud builds can register internal push/IM/APNs/FCM gateways.
package notify

import (
	"context"
	"log/slog"
	"time"

	"github.com/ruipengliu/yanshi/spi"
)

// ErrInvalidToken indicates the push channel permanently rejected the device token.
var ErrInvalidToken = spi.NewError("notify_invalid_token", "notify: invalid push token", nil)

// Device identifies a registered push endpoint for an end user.
type Device struct {
	Tenant   spi.TenantContext
	DeviceID string
	Platform string
	Token    string
}

// Message carries zero-PII notification metadata (kinds and opaque IDs only).
type Message struct {
	Kind      string `json:"kind"`
	SessionID string `json:"session_id"`
	ExecID    string `json:"exec_id,omitempty"`
	CallID    string `json:"call_id,omitempty"`
	Failed    bool   `json:"failed,omitempty"`
}

// Pusher delivers a zero-PII push notification to a registered user device.
type Pusher interface {
	Push(ctx context.Context, device Device, msg Message) error
}

// DeviceWaker wakes an offline node/device so it reconnects to claim pending calls.
type DeviceWaker interface {
	Wake(ctx context.Context, tenant spi.TenantContext, nodeID, sessionID string) error
}

// BuildOptions supplies runtime context to Pusher and Waker factories.
type BuildOptions struct {
	Production spi.ProductionMode
	Now        func() time.Time
	Logger     *slog.Logger
}

type (
	PusherFactory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Pusher, error)
	WakerFactory  func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (DeviceWaker, error)
)
