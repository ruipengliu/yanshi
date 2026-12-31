package builtins

import (
	"context"
	"io"
	"log/slog"
	"net/http"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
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

// --- Built-in Tracing factory (noop) ---

func noopTracingFactory(context.Context, spi.RawConfig, spiobs.TracingOptions) (spiobs.SpanExporter, error) {
	return nil, nil
}

// --- Built-in Metrics factory (prometheus-http) ---

type prometheusMetricsExporter struct{}

func (prometheusMetricsExporter) Handler() http.Handler          { return metrics.Handler() }
func (prometheusMetricsExporter) Shutdown(context.Context) error { return nil }

func prometheusMetricsFactory(context.Context, spi.RawConfig, spiobs.MetricsOptions) (spiobs.MetricsExporter, error) {
	return prometheusMetricsExporter{}, nil
}
