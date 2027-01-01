package metrics_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

type metricMeta struct {
	isHistogram bool
	labels      map[string]bool
}

var (
	descFQNameRE     = regexp.MustCompile(`fqName:\s*"([^"]+)"`)
	descVarLabelsRE  = regexp.MustCompile(`variableLabels:\s*\{([^}]*)\}`)
	promMetricRE     = regexp.MustCompile(`\byanshi_[a-z0-9_]+\b`)
	promSelectorRE   = regexp.MustCompile(`\b(yanshi_[a-z0-9_]+)\s*\{([^}]*)\}`)
	promLabelMatchRE = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:=|!=|=~|!~)`)
)

func registeredMetricCatalog(t *testing.T) map[string]metricMeta {
	t.Helper()
	// 收集 Registry 中全部已注册的 Desc（包含尚未产生样本的 Vec 与 poolCollector）。
	descCh := make(chan *prometheus.Desc, 256)
	go func() {
		metrics.Registry.Describe(descCh)
		close(descCh)
	}()

	catalog := map[string]metricMeta{}
	for d := range descCh {
		raw := d.String()
		m := descFQNameRE.FindStringSubmatch(raw)
		if len(m) != 2 {
			continue
		}
		name := m[1]
		if !strings.HasPrefix(name, "yanshi_") {
			continue
		}
		labels := map[string]bool{}
		if lm := descVarLabelsRE.FindStringSubmatch(raw); len(lm) == 2 {
			for _, part := range strings.Split(lm[1], ",") {
				lbl := strings.TrimSpace(part)
				if lbl != "" {
					labels[lbl] = true
				}
			}
		}
		// Histogram 指标名以 _seconds 或 _events 结尾且并非 _total 计数器（再结合已知 Histogram 注册情况）。
		catalog[name] = metricMeta{
			isHistogram: isRegisteredHistogram(name),
			labels:      labels,
		}
	}
	if len(catalog) == 0 {
		t.Fatal("failed to discover registered yanshi_* metrics from metrics.Registry")
	}
	return catalog
}

func isRegisteredHistogram(name string) bool {
	switch name {
	case "yanshi_event_relay_delay_seconds",
		"yanshi_execution_duration_seconds",
		"yanshi_session_load_events",
		"yanshi_session_load_seconds",
		"yanshi_queue_wait_seconds",
		"yanshi_http_request_duration_seconds",
		"yanshi_stream_cancel_gateway_seconds",
		"yanshi_controlled_execution_check_duration_seconds",
		"yanshi_archive_compaction_duration_seconds":
		return true
	default:
		return false
	}
}

func assertPromQLExprValid(t *testing.T, source, expr string, catalog map[string]metricMeta) {
	t.Helper()
	refs := promMetricRE.FindAllString(expr, -1)
	if len(refs) == 0 {
		t.Fatalf("%s: PromQL expression references no yanshi_* metric: %q", source, expr)
	}
	for _, ref := range refs {
		if _, ok := resolveMetric(ref, catalog); !ok {
			t.Errorf("%s: unknown metric %q in expr %q", source, ref, expr)
		}
	}
	for _, match := range promSelectorRE.FindAllStringSubmatch(expr, -1) {
		ref, body := match[1], match[2]
		meta, ok := resolveMetric(ref, catalog)
		if !ok {
			continue
		}
		for _, lm := range promLabelMatchRE.FindAllStringSubmatch(body, -1) {
			lbl := lm[1]
			if lbl == "job" || lbl == "instance" {
				continue
			}
			if lbl == "le" && strings.HasSuffix(ref, "_bucket") && meta.isHistogram {
				continue
			}
			if !meta.labels[lbl] {
				t.Errorf("%s: metric %q does not register label %q (expr=%q)", source, ref, lbl, expr)
			}
		}
	}
}

func resolveMetric(ref string, catalog map[string]metricMeta) (metricMeta, bool) {
	if meta, ok := catalog[ref]; ok {
		return meta, true
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		if base, cut := strings.CutSuffix(ref, suffix); cut {
			if meta, ok := catalog[base]; ok && meta.isHistogram {
				return meta, true
			}
		}
	}
	return metricMeta{}, false
}

func TestPrometheusAlertsMatchRegisteredMetrics(t *testing.T) {
	catalog := registeredMetricCatalog(t)
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "deploy", "observability", "prometheus-alerts.yaml"))
	if err != nil {
		t.Fatalf("read prometheus-alerts.yaml: %v", err)
	}
	var doc struct {
		Groups []struct {
			Name     string `yaml:"name"`
			Interval string `yaml:"interval"`
			Rules    []struct {
				Alert       string            `yaml:"alert"`
				Expr        string            `yaml:"expr"`
				For         string            `yaml:"for"`
				Labels      map[string]string `yaml:"labels"`
				Annotations map[string]string `yaml:"annotations"`
			} `yaml:"rules"`
		} `yaml:"groups"`
	}
	dec := yaml.NewDecoder(strings.NewReader(string(raw)))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("decode prometheus-alerts.yaml: %v", err)
	}
	if len(doc.Groups) < 5 {
		t.Fatalf("expected >=5 alert groups, got %d", len(doc.Groups))
	}
	seenAlerts := map[string]bool{}
	for _, g := range doc.Groups {
		if strings.TrimSpace(g.Name) == "" || len(g.Rules) == 0 {
			t.Fatalf("invalid alert group: %+v", g)
		}
		for _, r := range g.Rules {
			if r.Alert == "" || strings.TrimSpace(r.Expr) == "" || r.For == "" {
				t.Fatalf("incomplete alert rule in group %s: %+v", g.Name, r)
			}
			if seenAlerts[r.Alert] {
				t.Fatalf("duplicate alert name %q", r.Alert)
			}
			seenAlerts[r.Alert] = true
			sev := r.Labels["severity"]
			if sev != "warning" && sev != "critical" {
				t.Errorf("alert %s has unexpected severity %q", r.Alert, sev)
			}
			if strings.TrimSpace(r.Annotations["summary"]) == "" || strings.TrimSpace(r.Annotations["description"]) == "" {
				t.Errorf("alert %s missing summary or description annotation", r.Alert)
			}
			assertPromQLExprValid(t, "alert:"+r.Alert, r.Expr, catalog)
		}
	}
}

func TestGrafanaDashboardMatchesRegisteredMetrics(t *testing.T) {
	catalog := registeredMetricCatalog(t)
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "deploy", "observability", "grafana-dashboard.json"))
	if err != nil {
		t.Fatalf("read grafana-dashboard.json: %v", err)
	}
	var dash struct {
		Title         string `json:"title"`
		UID           string `json:"uid"`
		SchemaVersion int    `json:"schemaVersion"`
		Panels        []struct {
			ID      int    `json:"id"`
			Title   string `json:"title"`
			Type    string `json:"type"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(raw, &dash); err != nil {
		t.Fatalf("decode grafana-dashboard.json: %v", err)
	}
	if dash.Title == "" || dash.UID == "" || dash.SchemaVersion < 30 || len(dash.Panels) < 10 {
		t.Fatalf("unexpected dashboard metadata: title=%q uid=%q schema=%d panels=%d", dash.Title, dash.UID, dash.SchemaVersion, len(dash.Panels))
	}
	checkedPanels := 0
	for _, p := range dash.Panels {
		if p.Type == "row" {
			continue
		}
		if len(p.Targets) == 0 {
			t.Errorf("panel %d (%s) has no targets", p.ID, p.Title)
			continue
		}
		checkedPanels++
		for _, tgt := range p.Targets {
			assertPromQLExprValid(t, "panel:"+p.Title, tgt.Expr, catalog)
		}
	}
	if checkedPanels < 10 {
		t.Fatalf("expected >=10 metric panels, got %d", checkedPanels)
	}
}
