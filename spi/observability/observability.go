// Package observability defines the public structured-logging, distributed
// tracing, and metrics-export SPIs for Yanshi.
//
// All contracts strictly preserve Yanshi's zero-PII observability guarantee:
// SpanRecord carries only strongly-typed opaque IDs, durations, and controlled
// error codes, never user text, prompts, tool arguments, or secrets.
package observability

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/ruipengliu/yanshi/spi"
)

// LogHandlerFactory builds an slog.Handler from YAML v2 strategies.observability.logging.
type LogHandlerFactory func(ctx context.Context, cfg spi.RawConfig, out io.Writer) (slog.Handler, error)

// SpanRecord is a zero-PII completed execution span delivered to a SpanExporter.
type SpanRecord struct {
	TraceID      string
	SpanID       string
	ParentSpanID string
	LinkTraceID  string
	Name         string
	Start        time.Time
	Duration     time.Duration
	Outcome      string
	ErrorCode    string
	SessionID    string
	ExecID       string
	CallID       string
	Worker       string
	EffectID     string
	Kind         string
	BizVersion   string
	ExecEpoch    uint64
	Turn         int
	Retries      int
	Deltas       int
	FirstTokenMS int64
	QueueWaitMS  int64
	FirstDeltaMS int64
}

// SpanExporter exports zero-PII completed spans to an external tracing backend
// (such as OTLP/HTTP or a proprietary company tracing collector).
type SpanExporter interface {
	ExportSpan(span SpanRecord)
	Shutdown(ctx context.Context) error
}

// TracingOptions provides service identity metadata when constructing a SpanExporter.
type TracingOptions struct {
	Production spi.ProductionMode
	Roles      []string
	Logger     *slog.Logger
}

// SpanExporterFactory constructs a SpanExporter from YAML v2 strategies.observability.tracing.
// Returning (nil, nil) disables remote span export (e.g. provider: noop).
type SpanExporterFactory func(ctx context.Context, cfg spi.RawConfig, opts TracingOptions) (SpanExporter, error)

// MetricsExporter exposes or pushes process metrics (default prometheus-http).
type MetricsExporter interface {
	// Handler returns an optional HTTP handler mounted at /metrics (nil for push-only exporters).
	Handler() http.Handler
	// Shutdown flushes and stops any background push loops.
	Shutdown(ctx context.Context) error
}

// MetricsOptions provides runtime context to a MetricsExporterFactory.
type MetricsOptions struct {
	Production spi.ProductionMode
	Logger     *slog.Logger
}

// MetricsExporterFactory constructs a MetricsExporter from YAML v2 strategies.observability.metrics.
type MetricsExporterFactory func(ctx context.Context, cfg spi.RawConfig, opts MetricsOptions) (MetricsExporter, error)
