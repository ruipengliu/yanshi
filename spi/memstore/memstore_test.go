package memstore_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
	"github.com/ruipengliu/yanshi/spi/storagetest"
)

func TestMemstoreConformance(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storagetest.Harness {
		var mu sync.Mutex
		now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			mu.Lock()
			now = now.Add(d)
			mu.Unlock()
		}
		eng := memstore.New(memstore.Options{Now: nowFn})
		return storagetest.Harness{Backend: eng, Now: nowFn, Advance: advance}
	})
}

func TestMemstoreShardCollisionReentrancyAndQueueIndex(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	eng := memstore.New(memstore.Options{Now: func() time.Time { return now }})
	core := eng.CoreStores()

	// 在 Transact 回调内用同一 txCtx 写入多个不同会话的 Artifact/Snapshot（覆盖同分片桶碰撞重入场景），绝不自死锁。
	_, err := core.SessionTx.Transact(ctx, storage.Scope{SessionID: "ses_outer"}, func(txCtx context.Context, _ storage.SessionView) (storage.SessionCommit, error) {
		for i := range 300 {
			sid := fmt.Sprintf("ses_inner_%d", i)
			if err := core.ArtifactMeta.Create(txCtx, &storage.ArtifactMeta{
				ID:        fmt.Sprintf("art_%d", i),
				SessionID: sid,
				Name:      "f.txt",
				CreatedAt: now,
			}); err != nil {
				return storage.SessionCommit{}, err
			}
			if err := core.Snapshots.Put(txCtx, &v1.SessionSnapshot{
				Version:   62,
				SessionId: sid,
				Seq:       1,
				Created:   &v1.SessionCreated{BusinessLine: "acme", EndUser: "alice"},
			}); err != nil {
				return storage.SessionCommit{}, err
			}
		}
		return storage.SessionCommit{}, nil
	})
	if err != nil {
		t.Fatalf("reentrant shard-collision Transact failed: %v", err)
	}

	// 验证 memQueue O(1) 索引在 Enqueue / Park / Release / Remove 及快照导入后保持完全一致。
	cls := storage.WorkClass{BusinessLine: "acme", Priority: storage.PriorityBackground}
	for i := range 10 {
		if err := core.Queue.Enqueue(ctx, fmt.Sprintf("q_%d", i), cls); err != nil {
			t.Fatalf("Enqueue q_%d: %v", i, err)
		}
	}
	l0, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
	if err != nil || l0.SessionID != "q_0" {
		t.Fatalf("Claim q_0 = (%+v, %v)", l0, err)
	}
	if err := core.Queue.Park(ctx, l0, now.Add(time.Hour)); err != nil {
		t.Fatalf("Park q_0: %v", err)
	}
	if err := core.Queue.Remove(ctx, "q_5"); err != nil {
		t.Fatalf("Remove q_5: %v", err)
	}
	l1, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
	if err != nil || l1.SessionID != "q_1" {
		t.Fatalf("Claim q_1 = (%+v, %v)", l1, err)
	}
	if err := core.Queue.Release(ctx, l1, true); err != nil {
		t.Fatalf("Release done q_1: %v", err)
	}
	contains := core.Queue.(interface {
		Contains(context.Context, string) (bool, error)
	}).Contains
	if has, err := contains(ctx, "q_1"); err != nil || has {
		t.Fatalf("Contains q_1 after release done = (%v, %v), want false", has, err)
	}
	if has, err := contains(ctx, "q_5"); err != nil || has {
		t.Fatalf("Contains q_5 after remove = (%v, %v), want false", has, err)
	}
	if has, err := contains(ctx, "q_0"); err != nil || !has {
		t.Fatalf("Contains q_0 after park = (%v, %v), want true", has, err)
	}
	// Release with done=false rotates q_2 to tail; verify subsequent claims preserve FIFO order and index consistency.
	l2, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
	if err != nil || l2.SessionID != "q_2" {
		t.Fatalf("Claim q_2 = (%+v, %v)", l2, err)
	}
	if err := core.Queue.Release(ctx, l2, false); err != nil {
		t.Fatalf("Release requeue q_2: %v", err)
	}
	l3, err := core.Queue.Claim(ctx, "w1", time.Minute, storage.WorkPool{})
	if err != nil || l3.SessionID != "q_3" {
		t.Fatalf("Claim q_3 = (%+v, %v)", l3, err)
	}
	if err := core.Queue.Remove(ctx, "q_2"); err != nil {
		t.Fatalf("Remove rotated q_2: %v", err)
	}
	if has, err := contains(ctx, "q_2"); err != nil || has {
		t.Fatalf("Contains q_2 after remove = (%v, %v), want false", has, err)
	}

	// 验证快照导入后重建的队列索引精确保留原有会话且支持 O(1) Remove。
	raw, err := eng.ExportSnapshot()
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	eng2 := memstore.New(memstore.Options{Now: func() time.Time { return now }})
	if err := eng2.ImportSnapshot(raw); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	contains2 := eng2.CoreStores().Queue.(interface {
		Contains(context.Context, string) (bool, error)
	}).Contains
	if has, err := contains2(ctx, "q_9"); err != nil || !has {
		t.Fatalf("Contains q_9 after ImportSnapshot = (%v, %v), want true", has, err)
	}
	if err := eng2.CoreStores().Queue.Remove(ctx, "q_9"); err != nil {
		t.Fatalf("Remove q_9 after ImportSnapshot: %v", err)
	}
	if has, err := contains2(ctx, "q_9"); err != nil || has {
		t.Fatalf("Contains q_9 after Remove = (%v, %v), want false", has, err)
	}
}
