package main

import (
	"maps"
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
)

func TestServeLineLimits(t *testing.T) {
	zero, limit := int64(0), int64(7)
	lines := []auth.BusinessLine{
		{Name: "unset"},
		{Name: "disabled", ManagedCallLimit: &zero},
		{Name: "limited", ManagedCallLimit: &limit},
	}
	var opts wiring.Options
	configureLineLimits(&opts, lines)
	limit = 9
	if !maps.Equal(opts.Limits.ManagedCallLimits, map[string]int64{"disabled": 0, "limited": 7}) {
		t.Fatalf("managed=%v", opts.Limits.ManagedCallLimits)
	}
}

func TestScaleClusterLimit(t *testing.T) {
	if got := scaleClusterLimit(5, 100, 4); got != 5 {
		t.Fatalf("explicit per-shard must win, got %d", got)
	}
	if got := scaleClusterLimit(0, 10, 3); got != 4 {
		t.Fatalf("ceil(10/3) = %d, want 4", got)
	}
	if got := scaleClusterLimit(0, 10, 0); got != 10 {
		t.Fatalf("single shard fallback = %d, want 10", got)
	}
	if got := scaleClusterLimit(0, 0, 8); got != 0 {
		t.Fatalf("disabled limit = %d, want 0", got)
	}
}
