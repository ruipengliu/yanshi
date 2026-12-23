package wiring_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestRetentionScanContinuesPastUnfinishedCandidate(t *testing.T) {
	l := splitLocator(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, err := wiring.Sharded(ctx, l, map[int]wiring.Stores{0: wiring.MemoryShard(clock.Real{}, l), 1: wiring.MemoryShard(clock.Real{}, l)}, wiring.ShardOptions{Available: func(_ context.Context, id int) error {
		if id == 1 {
			return shard.ErrUnavailable
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for i := range 3 {
		eu := userIn(l, 0)
		sid, err := ids.SessionID(fmt.Sprintf("scan-%d", i), eu)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Index.Put(ctx, &lifecycle.Session{ID: sid, BusinessLine: "bl", EndUser: eu, LastInputAt: now.Add(-time.Hour)}); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	for range 3 {
		rows, err := s.Index.IdleBefore(ctx, "bl", lifecycle.AgentFilter{}, now, 1)
		if err != nil || len(rows) != 1 || seen[rows[0]] {
			t.Fatalf("stuck at unfinished candidate: %v %v", rows, err)
		}
		seen[rows[0]] = true
	}
	rows, err := s.Index.IdleBefore(ctx, "bl", lifecycle.AgentFilter{}, now, 1)
	if err != nil || len(rows) != 0 {
		t.Fatalf("scan did not reach end: %v %v", rows, err)
	}
	rows, err = s.Index.IdleBefore(ctx, "bl", lifecycle.AgentFilter{}, now, 1)
	if err != nil || len(rows) != 1 || !seen[rows[0]] {
		t.Fatal("unfinished candidates not retried after wrap")
	}
}
