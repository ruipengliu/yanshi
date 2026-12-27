package capability

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
)

type stubNodeLister struct{ calls int }

func (s *stubNodeLister) List(context.Context, node.Scope) ([]*node.Info, error) {
	s.calls++
	return []*node.Info{{NodeID: fmt.Sprintf("n-%d", s.calls)}}, nil
}

func TestCatalogNodeCacheHardCapLRU(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	lister := &stubNodeLister{}
	cat := &Catalog{Nodes: lister, NodeCacheTTL: time.Minute, Clock: clk}
	ctx := context.Background()

	// 写入超过上限的活跃 scope，必须严格受限于 maxCachedNodeScopes。
	first := node.Scope{BusinessLine: "bl", EndUser: "u-0"}
	if _, err := cat.listNodes(ctx, first); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < maxCachedNodeScopes; i++ {
		if _, err := cat.listNodes(ctx, node.Scope{BusinessLine: "bl", EndUser: fmt.Sprintf("u-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	// 访问 u-0 使其变为最新使用，避免被淘汰。
	if _, err := cat.listNodes(ctx, first); err != nil {
		t.Fatal(err)
	}
	// 插入新条目应淘汰最久未用的 u-1，保留 u-0，总数仍为 4096。
	if _, err := cat.listNodes(ctx, node.Scope{BusinessLine: "bl", EndUser: "u-overflow"}); err != nil {
		t.Fatal(err)
	}
	cat.mu.Lock()
	gotLen := len(cat.nodes)
	_, hasFirst := cat.nodes[first]
	_, hasSecond := cat.nodes[node.Scope{BusinessLine: "bl", EndUser: "u-1"}]
	cat.mu.Unlock()
	if gotLen != maxCachedNodeScopes {
		t.Fatalf("cache len = %d, want %d", gotLen, maxCachedNodeScopes)
	}
	if !hasFirst {
		t.Fatal("expected recently used u-0 to remain cached")
	}
	if hasSecond {
		t.Fatal("expected least recently used u-1 to be evicted")
	}
}
