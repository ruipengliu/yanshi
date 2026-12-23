package node_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/nodetest"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

func TestMemDirectory(t *testing.T) {
	nodetest.RunDirectory(t, func(_ *testing.T, c clock.Clock) node.Directory { return node.NewMemDirectory(c) })
}

func TestMemInbox(t *testing.T) {
	nodetest.RunInbox(t, func(*testing.T) node.Inbox { return node.NewMemInbox() })
}

func TestMemDeletion(t *testing.T) {
	nodetest.RunDeletion(t, func(_ *testing.T, c clock.Clock) (node.Directory, node.Inbox) {
		return node.NewMemStores(c)
	})
}
