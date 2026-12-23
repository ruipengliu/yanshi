package policy_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
)

func TestTaintAccumulatorBindsBeforeCombining(t *testing.T) {
	// 同一业务线既有记忆也有非记忆来源。不能在合并后用记忆证明另一条来源。
	plain := policy.TaintContext{Labels: []string{"origin:bl:clinic", "consent:health"}, ExplicitApproved: true}
	memory := policy.DeclareConsentLabels(plain.Labels, "clinic")
	memory.Sources = []policy.SourceRef{{BusinessLine: "clinic", Kind: "memory", ID: "m", VersionRef: "reader"}}
	memory.ExplicitApproved = true
	var acc policy.TaintAccumulator
	for _, first := range []bool{true, false} {
		a, b := plain, memory
		if !first {
			a, b = b, a
		}
		acc.Add(a)
		acc.Add(b)
		got := acc.Take()
		if !got.ExplicitApproved || !slices.Equal(got.UnboundOrigins, []string{"clinic"}) ||
			!slices.Equal(got.ConsentOrigins, []policy.ConsentOrigin{{Kind: "health"}, {Kind: "health", BusinessLine: "clinic"}}) {
			t.Fatalf("合并改变了授权来源: %+v", got)
		}
		acc.Add(policy.TaintContext{Sources: []policy.SourceRef{{Kind: "input", ID: "new"}}})
		if next := acc.Take(); next.ExplicitApproved || len(next.Labels) != 0 || got.Sources[0].ID != "m" {
			t.Fatal("连续归并之间共享了来源或批准")
		}
		if !reflect.DeepEqual(acc.Take(), policy.TaintContext{}) {
			t.Fatal("空集合不应产生授权或来源")
		}
	}
}

func FuzzTaintAccumulator(f *testing.F) {
	parts := []policy.TaintContext{
		{Provenance: v2.Provenance_PROVENANCE_OTHER_PARTY, ExplicitApproved: true},
		{Provenance: v2.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED, ExpiresAt: time.Unix(2, 0)},
		{Provenance: 99, Labels: []string{"unknown"}, Mandatory: []*v2.MandatoryConstraint{{Kind: "unknown"}}},
		{Labels: []string{"origin:bl:a", "consent:health"}, HealthOrigins: []string{"a"}},
		{Labels: []string{"origin:bl:a"}, Sources: []policy.SourceRef{{BusinessLine: "a", Kind: "memory", ID: "m", VersionRef: "b"}}},
		{RestrictCapabilities: true, CapabilityScope: []*v2.CapabilityVersion{{CapabilityId: "read", CapabilityVersion: "v1"}}},
		{RestrictCapabilities: true, RestrictDestinations: true, Destinations: []string{"x", "y"}},
		{RestrictDestinations: true, Destinations: []string{"z"}, ExpiresAt: time.Unix(1, 0)},
	}
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7})
	f.Add([]byte{7, 4, 4, 0, 0, 3, 2, 1})
	f.Fuzz(func(t *testing.T, order []byte) {
		if len(order) < 2 || len(order) > 64 {
			return
		}
		var acc policy.TaintAccumulator
		var want policy.TaintContext
		for i, n := range order {
			part := parts[int(n)%len(parts)]
			acc.Add(part)
			if i == 0 {
				want = part
			} else {
				want = policy.Merge(want, part)
			}
		}
		if got := acc.Take(); !reflect.DeepEqual(got, want) {
			t.Fatalf("批量与逐条合并不同: %+v, %+v", got, want)
		}
	})
}
