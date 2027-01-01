package node_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestPlatformNodeIDsAreReserved(t *testing.T) {
	for _, id := range []string{core.DelegationNodeID("ses_v1_victim"), core.UserNodeID} {
		if !node.Reserved(id) {
			t.Errorf("%q is not reserved", id)
		}
	}
	if node.Reserved("node_ab12") {
		t.Error("an ordinary device id is reserved")
	}
}

func TestConnectRejectsReservedNodeIDs(t *testing.T) {
	cores := memstore.New(memstore.Options{Now: clock.NewFake(time.Unix(0, 0)).Now}).CoreStores()
	h := &node.Hub{Dir: cores.Nodes, Inbox: cores.Inbox, Auth: node.InsecureDevAuth{}}
	for _, clientOnly := range []bool{false, true} {
		for _, id := range []string{core.DelegationNodeID("ses_v1_victim"), core.UserNodeID} {
			_, err := h.Connect(context.Background(), &v1.Hello{NodeId: id, BusinessLine: "bl", EndUser: "mallory", ClientOnly: clientOnly,
				Capabilities: map[bool][]*v1.CapabilitySpec{false: {{Name: "read_file", Risk: v1.Risk_RISK_LOW}}}[clientOnly]})
			if err == nil || !strings.Contains(err.Error(), "reserved") {
				t.Errorf("connect as %q (client only %v): err %v, want reserved", id, clientOnly, err)
			}
		}
	}
	if _, err := h.Dir.Get(context.Background(), "mallory", core.DelegationNodeID("ses_v1_victim")); !errors.Is(err, node.ErrNotFound) {
		t.Fatalf("reserved id registered: %v", err)
	}
}
