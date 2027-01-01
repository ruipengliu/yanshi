package node_test

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestEndUserBarrierRejectsNodeRegistration(t *testing.T) {
	ctx := context.Background()
	c := clock.NewFake(time.Unix(1000, 0))
	d := memstore.New(memstore.Options{}).CoreStores().Deletions
	if _, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: "bl", EndUser: "u", RequestID: "r", RequestedAt: c.Now()}); err != nil {
		t.Fatal(err)
	}
	h := &node.Hub{Dir: memstore.New(memstore.Options{Now: (c).Now}).CoreStores().Nodes, Auth: node.InsecureDevAuth{}, Clock: c, Deletions: d}
	for _, clientOnly := range []bool{false, true} {
		_, err := h.Connect(ctx, &v1.Hello{NodeId: "n", BusinessLine: "bl", EndUser: "u", ClientOnly: clientOnly})
		if !errors.Is(err, node.ErrNotFound) {
			t.Fatalf("connect client_only=%v: %v", clientOnly, err)
		}
		if nodes, err := h.Dir.List(ctx, node.Scope{BusinessLine: "bl", EndUser: "u"}); err != nil || len(nodes) != 0 {
			t.Fatalf("nodes = %+v, %v", nodes, err)
		}
	}
}
