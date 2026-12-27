package metrics

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestControlledMetricsBounded(t *testing.T) {
	for i := range 100 {
		untrusted := fmt.Sprintf("receiver/session/error-%d", i)
		RecordControlledDispatch(untrusted, untrusted)
		RecordControlledCheck(untrusted, untrusted, untrusted, 0.1)
		RecordInboxPayload(int16(i))
		RecordControlledRejection(untrusted, untrusted)
		RecordControlledRejection("sandbox", untrusted)
	}
	RecordControlledDispatch("a2a", "dispatched")
	RecordControlledCheck("node", "denied", "replayed", 0.2)
	RecordControlledRejection("mcp", "invalid_proof")
	RecordControlledRejection("mcp", "uncontrolled_blocked")
	RecordControlledRejection("mcp", "binding_mismatch")

	want := map[string][]string{
		"yanshi_controlled_dispatch_total":                   {"outcome=error,receiver_kind=custom", "outcome=dispatched,receiver_kind=a2a"},
		"yanshi_controlled_execution_check_total":            {"caller=adapter,outcome=error,reason=error", "caller=node,outcome=denied,reason=replayed"},
		"yanshi_controlled_execution_check_duration_seconds": {"caller=adapter,outcome=error", "caller=node,outcome=denied"},
		"yanshi_controlled_inbox_payload_total":              {"version=unknown", "version=v0_direct", "version=v1_controlled"},
		"yanshi_controlled_dispatch_rejected_total":          {"reason=denied,receiver_kind=sandbox", "reason=invalid_proof,receiver_kind=mcp", "reason=uncontrolled_blocked,receiver_kind=mcp", "reason=binding_mismatch,receiver_kind=mcp"},
	}
	families, err := Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		name := family.GetName()
		expected, ok := want[name]
		if !ok {
			continue
		}
		var got []string
		for _, m := range family.Metric {
			var labels []string
			for _, l := range m.Label {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}
			got = append(got, strings.Join(labels, ","))
			if strings.HasSuffix(name, "_seconds") && m.GetHistogram().GetSampleCount() == 0 {
				t.Error("未记录复核耗时")
			}
		}
		slices.Sort(expected)
		slices.Sort(got)
		if !slices.Equal(got, expected) {
			t.Errorf("%s: %v, want %v", name, got, expected)
		}
		delete(want, name)
	}
	if len(want) != 0 {
		t.Fatalf("未注册指标 %v", want)
	}
}
