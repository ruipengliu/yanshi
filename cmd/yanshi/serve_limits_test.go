package main

import (
	"maps"
	"testing"

	"yanshi/internal/app"
	"yanshi/internal/auth"
)

func TestServeLineLimits(t *testing.T) {
	zero, limit := int64(0), int64(7)
	lines := []auth.BusinessLine{
		{Name: "unset"},
		{Name: "disabled", ManagedCallLimit: &zero},
		{Name: "limited", ManagedCallLimit: &limit, Oneshots: auth.OneshotSettings{MaxConcurrency: 3}},
	}
	var opts app.Options
	configureLineLimits(&opts, lines)
	limit = 9
	if !maps.Equal(opts.ManagedCallLimits, map[string]int64{"disabled": 0, "limited": 7}) ||
		!maps.Equal(opts.OneshotBusinessLineMax, map[string]int{"unset": 0, "disabled": 0, "limited": 3}) {
		t.Fatalf("managed=%v, oneshot=%v", opts.ManagedCallLimits, opts.OneshotBusinessLineMax)
	}
}
