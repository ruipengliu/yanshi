package node_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestPlatformNodeIDsAreReserved(t *testing.T) {
	for _, id := range []string{"@other", node.UserNodeID} {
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
	for _, id := range []string{"@other", node.UserNodeID} {
		_, err := h.Connect(context.Background(), &v1.Hello{NodeId: id, BusinessLine: "bl", EndUser: "mallory",
			Capabilities: []*v1.CapabilitySpec{{Name: "read_file", Risk: v1.Risk_RISK_LOW}}})
		if err == nil || !strings.Contains(err.Error(), "reserved") {
			t.Errorf("connect as %q: err %v, want reserved", id, err)
		}
	}
	if _, err := h.Dir.Get(context.Background(), "mallory", "@other"); !errors.Is(err, node.ErrNotFound) {
		t.Fatalf("reserved id registered: %v", err)
	}
}
