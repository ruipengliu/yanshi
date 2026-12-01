package metrics

import (
	"testing"

	dto "github.com/prometheus/client_model/go"
)

func TestLegacyPathLabelsAreBounded(t *testing.T) {
	for path, label := range legacyPathNames {
		c := legacyPathHits.WithLabelValues(label)
		before := new(dto.Metric)
		if err := c.Write(before); err != nil {
			t.Fatal(err)
		}
		RecordLegacyPath(LegacyPath(path))
		after := new(dto.Metric)
		if err := c.Write(after); err != nil {
			t.Fatal(err)
		}
		if got := after.GetCounter().GetValue() - before.GetCounter().GetValue(); got != 1 {
			t.Errorf("path %s increment = %v", label, got)
		}
	}
	RecordLegacyPath(LegacyPath(255))
	families, err := Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "yanshi_legacy_path_hits_total" {
			if n := len(family.GetMetric()); n != len(legacyPathNames) {
				t.Errorf("got %d series, want %d", n, len(legacyPathNames))
			}
			return
		}
	}
	t.Error("legacy path counter missing")
}
