package builtins

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/ruipengliu/yanshi/internal/extensions/cli"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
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
	var tc OTLPTracingConfig
	if err := raw.Decode(&tc); err != nil {
		return nil, err
	}
	ep := strings.TrimSpace(tc.Endpoint)
	if ep == "" {
		ep = cli.EnvOr("YANSHI_OTEL_EXPORTER_OTLP_ENDPOINT",
			cli.EnvOr("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")))
	}
	if ep == "" {
		return nil, nil
	}
	instanceID := tc.InstanceID
	if instanceID == "" {
		instanceID, _ = os.Hostname()
	}
	if instanceID == "" {
		instanceID = fmt.Sprintf("pid-%d", os.Getpid())
	}
	svcName := tc.ServiceName
	if svcName == "" {
		svcName = cli.EnvOr("OTEL_SERVICE_NAME", "yanshi")
	}
	headers := tc.Headers
	if len(headers) == 0 {
		headers = parseOTLPHeaders(cli.EnvOr("OTEL_EXPORTER_OTLP_TRACES_HEADERS", os.Getenv("OTEL_EXPORTER_OTLP_HEADERS")))
	}
	exp, err := tracing.NewExporter(tracing.ExporterConfig{
		Endpoint:    ep,
		ServiceName: svcName,
		InstanceID:  cli.EnvOr("OTEL_SERVICE_INSTANCE_ID", instanceID),
		Roles:       strings.Join(opts.Roles, ","),
		Headers:     headers,
	})
	if err != nil {
		return nil, fmt.Errorf("otlp trace exporter: %w", err)
	}
	if opts.Logger != nil {
		opts.Logger.Info("otlp trace exporter configured", "service", svcName)
	}
	return exp, nil
}

func parseOTLPHeaders(raw string) map[string]string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if k == "" {
			continue
		}
		if dec, err := url.PathUnescape(v); err == nil {
			v = dec
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// --- Built-in Metrics factory (prometheus-http) ---

type prometheusMetricsExporter struct{}

func (prometheusMetricsExporter) Handler() http.Handler          { return metrics.Handler() }
func (prometheusMetricsExporter) Shutdown(context.Context) error { return nil }

func prometheusMetricsFactory(context.Context, spi.RawConfig, spiobs.MetricsOptions) (spiobs.MetricsExporter, error) {
	return prometheusMetricsExporter{}, nil
}
