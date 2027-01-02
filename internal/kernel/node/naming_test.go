package node

import "testing"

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
	if got := RoutedCap("phone", "read_file"); got != "phone__read_file" {
		t.Errorf("RoutedCap = %q", got)
	}
	if !IsReservedLabel(SandboxLabel) || !IsReservedLabel(AgentLabel) || IsReservedLabel("phone") {
		t.Error("reserved label predicates changed")
	}
}
