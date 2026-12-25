package node_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/capability/capname"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

// 平台的虚拟 Node 必须落在保留范围内：设备若能以沙箱的 ID 接入，就能收到他人沙箱的调用并回写结果。
func TestPlatformNodeIDsAreReserved(t *testing.T) {
	for _, id := range []string{sandbox.NodeID("s_victim"), capname.UserNodeID} {
		if !node.Reserved(id) {
			t.Errorf("%q is not reserved", id)
		}
	}
	if node.Reserved("node_ab12") {
		t.Error("an ordinary device id is reserved")
	}
}

func TestConnectRejectsReservedNodeIDs(t *testing.T) {
	h := &node.Hub{Dir: node.NewMemDirectory(clock.NewFake(time.Unix(0, 0))), Inbox: node.NewMemInbox(), Auth: node.InsecureDevAuth{}}
	for _, clientOnly := range []bool{false, true} {
		for _, id := range []string{sandbox.NodeID("s_victim"), capname.UserNodeID} {
			_, err := h.Connect(context.Background(), &v2.Hello{NodeId: id, BusinessLine: "bl", EndUser: "mallory", ClientOnly: clientOnly,
				Capabilities: map[bool][]*v2.CapabilitySpec{false: {{Name: "read_file", Risk: v2.Risk_RISK_LOW}}}[clientOnly]})
			if err == nil || !strings.Contains(err.Error(), "reserved") {
				t.Errorf("connect as %q (client only %v): err %v, want reserved", id, clientOnly, err)
			}
		}
	}
	if _, err := h.Dir.Get(context.Background(), "mallory", sandbox.NodeID("s_victim")); !errors.Is(err, node.ErrNotFound) {
		t.Fatalf("reserved id registered: %v", err)
	}
}

func TestSandboxLabelIsNotADeviceLabel(t *testing.T) {
	if got := node.SanitizeLabel("Sandbox"); got == "sandbox" {
		t.Fatalf("SanitizeLabel(Sandbox) = %q: device tools would be named like sandbox tools", got)
	}
}
