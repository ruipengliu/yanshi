package wiring_test

import (
	"testing"

	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/snapshottest"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestSnapshotDeletionBarrier(t *testing.T) {
	for name, stores := range map[string]wiring.Stores{
		"Memory":      wiring.Memory(clock.Real{}),
		"MemoryShard": wiring.MemoryShard(clock.Real{}, shard.DefaultLocator()),
	} {
		t.Run(name, func(t *testing.T) {
			s := stores.Snapshots.(*session.MemSnapshots)
			snapshottest.RunDeletionBarrier(t, s, stores.Deletions, func(t *testing.T, id string) {
				t.Helper()
				if s.Has(id) {
					t.Error("snapshot still present after Complete")
				}
			})
		})
	}
}
