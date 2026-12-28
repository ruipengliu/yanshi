package deploytest

import (
	"encoding/json"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/ruipengliu/yanshi/internal/gateway/httpapi"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/metrics"
)

// promtool 只知道样例序列。这里另用真实注册表核对指标和选择器，避免改名后规则静默失效。
func TestObservability(t *testing.T) {
	const route = "POST /v2/sessions/{id}/inputs"
	if !slices.Contains((&httpapi.Server{}).Routes(), route) {
		t.Fatalf("输入接口已变更，请同步告警和看板")
	}
	metrics.HTTPRequests.WithLabelValues(route, "202")
	metrics.HTTPDuration.WithLabelValues(route)
	metrics.ExecutionsFinished.WithLabelValues("completed", "demo")
	metrics.ModelAdmissionWait.WithLabelValues("demo", "interactive")
	metrics.QueueOldestWait.WithLabelValues("sessions", "demo", workqueue.Interactive.String())
	metrics.StreamCancelGateway.WithLabelValues("call")
	metrics.StreamCancelDevice.WithLabelValues("call")
	metrics.StreamCancelRemote.WithLabelValues("call")
	metrics.UsageCost.WithLabelValues("demo", "model")
	metrics.UsageRecordErrors.WithLabelValues()
	metrics.ReconcileErrors.WithLabelValues("demo")
	metrics.CommitConflicts.WithLabelValues()
	metrics.EventRelayDelay.WithLabelValues()
	metrics.ReleaseReloadErrors.WithLabelValues()
	metrics.OTLPSpansDropped.WithLabelValues()
	metrics.OTLPExportErrors.WithLabelValues()
	metrics.StreamTerminationUnknown.WithLabelValues("model")
	metrics.SandboxTerminationUnknown.WithLabelValues()
	defer metrics.RegisterPool(func() (int32, int32, int32, int64, int64, time.Duration) {
		return 0, 0, 1, 0, 0, 0
	})()
	defer metrics.RegisterShardPool("0", func() (int32, int32, int32, int64, int64, time.Duration) {
		return 0, 0, 1, 0, 0, 0
	})()

	families, err := metrics.Registry.Gather()
	must(t, err)
	labels := make(map[string]map[string]string)
	for _, f := range families {
		sample := f.GetMetric()[0]
		name := f.GetName()
		if sample.GetHistogram() != nil {
			name += "_bucket"
		}
		labels[name] = make(map[string]string)
		for _, label := range sample.GetLabel() {
			labels[name][label.GetName()] = label.GetValue()
		}
	}

	const dir = "../../../deploy/observability/"
	var dashboard struct {
		Panels []struct{ Targets []struct{ Expr string } }
	}
	var rules struct {
		Groups []struct{ Rules []struct{ Expr string } }
	}
	data, err := os.ReadFile(dir + "dashboard.json")
	must(t, err)
	must(t, json.Unmarshal(data, &dashboard))
	data, err = os.ReadFile(dir + "rules.yaml")
	must(t, err)
	must(t, yaml.Unmarshal(data, &rules))

	// 只检查仓库选择器中的标签，PromQL 语法和行为由 make check-observability 覆盖。
	metric := regexp.MustCompile(`\b(yanshi_\w+)\{((?:[^"}]|"[^"]*")*)\}`)
	matcher := regexp.MustCompile(`(\w+)(!?=~?)"([^"]*)"`)
	check := func(expr string) {
		for _, m := range metric.FindAllStringSubmatch(expr, -1) {
			fields, ok := labels[m[1]]
			if !ok {
				t.Errorf("注册表未导出 %s", m[1])
				continue
			}
			for _, l := range matcher.FindAllStringSubmatch(m[2], -1) {
				key, op, value := l[1], l[2], l[3]
				if key == "job" || key == "cell" {
					continue
				}
				if v, ok := fields[key]; !ok || (op == "=" && v != value) {
					t.Errorf("%s 与导出标签 %v 不一致", m[0], fields)
				}
			}
		}
		if strings.Contains(expr, "yanshi_http_") && !strings.Contains(expr, route) {
			t.Errorf("未限定输入接口: %s", expr)
		}
	}
	for _, panel := range dashboard.Panels {
		for _, target := range panel.Targets {
			check(target.Expr)
		}
	}
	for _, group := range rules.Groups {
		for _, rule := range group.Rules {
			check(rule.Expr)
		}
	}
}
