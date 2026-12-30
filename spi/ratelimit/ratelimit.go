// Package ratelimit defines the public gateway rate-limiting SPI for Yanshi.
// Built-in deployments use the sharded in-process memory limiter; company cloud
// deployments can plug in distributed Redis or cloud gateway limiters.
package ratelimit

import (
	"context"
	"log/slog"
	"time"

	"github.com/ruipengliu/yanshi/spi"
)

// Limiter enforces per-tenant request-rate limits and concurrent persistent
// stream caps (SSE / WebSocket).
type Limiter interface {
	// AllowRequest checks whether a single non-streaming request for tenant is allowed.
	// Returning allowed=false or a non-nil error causes the gateway to fail closed with HTTP 429.
	AllowRequest(ctx context.Context, tenant spi.TenantContext) (allowed bool, err error)

	// AcquireStream acquires a concurrent stream slot (and optionally checks request rate)
	// for tenant. The returned release func must be called when the stream ends.
	AcquireStream(ctx context.Context, tenant spi.TenantContext) (release func(), allowed bool, err error)
}

// BuildOptions supplies runtime context to a RateLimit Factory.
type BuildOptions struct {
	Production spi.ProductionMode
	Now        func() time.Time
	Logger     *slog.Logger
}

// Factory constructs a Limiter from YAML v2 strategies.ratelimit configuration.
type Factory func(ctx context.Context, cfg spi.RawConfig, opts BuildOptions) (Limiter, error)
