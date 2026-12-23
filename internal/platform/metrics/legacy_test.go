package metrics

import (
	"testing"

	dto "github.com/prometheus/client_model/go"
)

func TestLegacyPathLabelsAreBounded(t *testing.T) {
	labels := [...]string{"card_event", "oneshot_route", "agent_def_call", "outbox_v1_cursor", "mcp_attests_speakers", "entry_a", "controlled_dispatch_legacy"}
	for path, label := range labels {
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
			if n := len(family.GetMetric()); n != len(labels) {
				t.Errorf("got %d series, want %d", n, len(labels))
			}
			return
		}
	}
	t.Error("legacy path counter missing")
}
