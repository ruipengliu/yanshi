package core

import (
	"strings"
	"testing"
)

func TestToolNamePredicates(t *testing.T) {
	for _, tt := range []struct {
		name   string
		routed bool
		mcp    bool
	}{
		{name: ""},
		{name: "ask_user"},
		{name: "__", routed: true},
		{name: "mcp_crm__", routed: true},
		{name: "mcp_CRM__read", routed: true},
		{name: "mcp:crm/read"},
		{name: "mcp_" + strings.Repeat("a", 24) + "__Read-1", routed: true, mcp: true},
		{name: "mcp_" + strings.Repeat("a", 25) + "__read", routed: true},
		{name: "mcp_crm__" + strings.Repeat("a", 64), routed: true, mcp: true},
	} {
		if IsRoutedCap(tt.name) != tt.routed || IsMCPCap(tt.name) != tt.mcp {
			t.Errorf("%q: routed=%t, MCP=%t", tt.name, IsRoutedCap(tt.name), IsMCPCap(tt.name))
		}
	}
}

func TestReservedNames(t *testing.T) {
	if id := SandboxNodeID("child"); id != "sbx_child" || !IsSandboxNode(id) || !IsReservedNode(id) {
		t.Errorf("sandbox node ID = %q", id)
	}
	if id := DelegationNodeID("child"); id != "@agent/child" || !IsDelegationNode(id) || !IsReservedNode(id) || DelegationSession(id) != "child" {
		t.Errorf("delegation node ID = %q", id)
	}
	if !IsReservedNode("@other") || IsReservedNode("xsbx_child") || IsDelegationNode("@agent") {
		t.Error("reserved node prefixes changed")
	}
	if !IsScheduleInput("schedule_") || IsScheduleInput("schedule") || IsScheduleInput("x_schedule_123") {
		t.Error("reserved schedule input prefix changed")
	}
}
