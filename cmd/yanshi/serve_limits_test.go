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
