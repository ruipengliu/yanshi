package node_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/nodetest"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/memstore"
)

func TestMemDirectory(t *testing.T) {
	nodetest.RunDirectory(t, func(_ *testing.T, c clock.Clock) node.Directory {
		return memstore.New(memstore.Options{Now: (c).Now}).CoreStores().Nodes
	})
}

func TestMemInbox(t *testing.T) {
	nodetest.RunInbox(t, func(*testing.T) node.Inbox { return memstore.New(memstore.Options{}).CoreStores().Inbox })
}

func TestMemDeletion(t *testing.T) {
	nodetest.RunDeletion(t, func(_ *testing.T, c clock.Clock) (node.Directory, node.Inbox) {
		cores := memstore.New(memstore.Options{Now: (c).Now}).CoreStores()
		return cores.Nodes, cores.Inbox
	})
}
