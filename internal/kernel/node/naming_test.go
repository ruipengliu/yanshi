package node

import "testing"

func TestReservedNames(t *testing.T) {
	if !IsReservedNode(UserNodeID) || !IsReservedNode("@other") || IsReservedNode("device_1") {
		t.Error("reserved node prefixes changed")
	}
	if got := RoutedCap("phone", "read_file"); got != "phone__read_file" {
		t.Errorf("RoutedCap = %q", got)
	}
	if !IsReservedLabel(AgentLabel) || IsReservedLabel("phone") {
		t.Error("reserved label predicates changed")
	}
}
