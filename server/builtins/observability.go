package builtins

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"github.com/ruipengliu/yanshi/internal/platform/tracing/otlp"
	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
)

// --- Built-in Logging factories (slog-text, slog-json) ---

func slogTextFactory(_ context.Context, _ spi.RawConfig, out io.Writer) (slog.Handler, error) {
	return slog.NewTextHandler(out, nil), nil
}

func slogJSONFactory(_ context.Context, _ spi.RawConfig, out io.Writer) (slog.Handler, error) {
	return slog.NewJSONHandler(out, nil), nil
}

// --- Built-in Tracing factories (noop, otlp-http) ---

func noopTracingFactory(context.Context, spi.RawConfig, spiobs.TracingOptions) (spiobs.SpanExporter, error) {
	return nil, nil
}

func otlpHTTPTracingFactory(_ context.Context, raw spi.RawConfig, opts spiobs.TracingOptions) (spiobs.SpanExporter, error) {
	var cfg OTLPTracingConfig
	if err := raw.Decode(&cfg); err != nil {
		return nil, err
	}
	timeout, err := server.ParseDuration(cfg.Timeout, 0)
	if err != nil {
		return nil, err
	}
	flushInterval, err := server.ParseDuration(cfg.FlushInterval, 0)
	if err != nil {
		return nil, err
	}
	var token string
	if tokEnv := strings.TrimSpace(cfg.TokenEnv); tokEnv != "" {
		token = os.Getenv(tokEnv)
	}
	return otlp.New(otlp.Config{
		Endpoint:      cfg.Endpoint,
		ServiceName:   cfg.ServiceName,
		Roles:         opts.Roles,
		BearerToken:   token,
		Timeout:       timeout,
		BatchSize:     cfg.BatchSize,
		FlushInterval: flushInterval,
		QueueSize:     cfg.QueueSize,
		Logger:        opts.Logger,
	})
}

// --- Built-in Metrics factory (prometheus-http) ---

type prometheusMetricsExporter struct{ source http.Handler }

func (e prometheusMetricsExporter) Handler() http.Handler        { return e.source }
func (prometheusMetricsExporter) Shutdown(context.Context) error { return nil }

func prometheusMetricsFactory(_ context.Context, _ spi.RawConfig, opts spiobs.MetricsOptions) (spiobs.MetricsExporter, error) {
	if opts.Source == nil {
		return nil, errors.New("missing metrics source")
	}
	return prometheusMetricsExporter{source: opts.Source}, nil
}
