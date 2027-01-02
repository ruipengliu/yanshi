package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ruipengliu/yanshi/server"
	"github.com/ruipengliu/yanshi/spi"
	spiobs "github.com/ruipengliu/yanshi/spi/observability"
)

type pushOnlyExporter struct{}

func (pushOnlyExporter) Handler() http.Handler       { return nil }
func (pushOnlyExporter) Close(context.Context) error { return nil }

func TestMetricsExposure(t *testing.T) {
	for _, provider := range []string{"push-only", "prometheus-http"} {
		t.Run(provider, func(t *testing.T) {
			reg := newDefaultServerRegistry()
			source := make(chan http.Handler, 1)
			server.Metrics.MustRegister(reg, "push-only", server.StrategyMeta{}, func(_ context.Context, _ spi.RawConfig, opts spiobs.MetricsOptions) (spiobs.MetricsExporter, error) {
				source <- opts.Source
				return pushOnlyExporter{}, nil
			})
			addr := allocLoopbackAddr(t)
			_, stop := startTestServer(t, reg, `
version: 1
profile: local
runtime:
  addr: "`+allocLoopbackAddr(t)+`"
  metrics_addr: "`+addr+`"
strategies:
  observability:
    metrics:
      provider: `+provider+`
`)
			defer stop()
			base := "http://" + addr
			if r, _ := doTestJSON(t, http.MethodGet, base+"/readyz", ""); r.StatusCode != http.StatusOK {
				t.Fatalf("ready status = %d", r.StatusCode)
			}
			r, body := doTestJSON(t, http.MethodGet, base+"/metrics", "")
			if provider == "push-only" {
				if r.StatusCode != http.StatusNotFound {
					t.Fatalf("push-only /metrics status = %d", r.StatusCode)
				}
				var handler http.Handler
				select {
				case handler = <-source:
				default:
					t.Fatal("metrics factory not called")
				}
				if handler == nil {
					t.Fatal("missing metrics source")
				}
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
				if w.Code != http.StatusOK {
					t.Fatalf("source status = %d", w.Code)
				}
				body = w.Body.String()
			} else if r.StatusCode != http.StatusOK {
				t.Fatalf("prometheus /metrics status = %d", r.StatusCode)
			}
			if !strings.Contains(body, "yanshi_event_relay_unavailable ") {
				t.Fatal("kernel gauge missing from scrape")
			}
		})
	}
}
