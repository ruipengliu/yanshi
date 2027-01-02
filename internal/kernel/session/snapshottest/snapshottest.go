// Package snapshottest 是 session.Snapshots 实现的一致性测试套件。
package snapshottest

import (
	"context"
	"sync"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

func Run(t *testing.T, newStore func(t *testing.T) session.Snapshots) {
	ctx := context.Background()
	snap := func(id string, seq uint64) *v1.SessionSnapshot {
		return &v1.SessionSnapshot{Version: session.ProjectionVersion, SessionId: id, Seq: seq,
			Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}, DispatchedEffects: []string{"c1"}}
	}
	t.Run("SameSeq", func(t *testing.T) { checkSameSeq(t, newStore(t)) })
	t.Run("PutKeepsNewestAndDelete", func(t *testing.T) {
		s := newStore(t)
		if got, err := s.Get(ctx, "ses_v1_000_000_s1"); err != nil || got != nil {
			t.Fatalf("missing = %v, %v", got, err)
		}
		_ = s.Put(ctx, snap("ses_v1_000_000_s1", 10))
		_ = s.Put(ctx, snap("ses_v1_000_000_s1", 5)) // 更旧：不覆盖
		_ = s.Put(ctx, snap("ses_v1_000_000_s2", 3))
		got, err := s.Get(ctx, "ses_v1_000_000_s1")
		if err != nil || got.GetSeq() != 10 || got.GetCreated().GetEndUser() != "u" || len(got.GetDispatchedEffects()) != 1 {
			t.Fatalf("get = %v, %v", got, err)
		}
		_ = s.Put(ctx, snap("ses_v1_000_000_s1", 12))
		if got, _ := s.Get(ctx, "ses_v1_000_000_s1"); got.GetSeq() != 12 {
			t.Fatalf("newer snapshot not stored: %d", got.GetSeq())
		}
		_ = s.Delete(ctx, "ses_v1_000_000_s1")
		if got, _ := s.Get(ctx, "ses_v1_000_000_s1"); got != nil {
			t.Fatal("deleted snapshot still present")
		}
		if got, _ := s.Get(ctx, "ses_v1_000_000_s2"); got.GetSeq() != 3 {
			t.Fatal("delete touched another session")
		}
	})
}

// RunDeletionBarrier 直接调用 Put，模拟写入方返回后立即崩溃，来不及执行 Recheck。
// 检查底层存储，避免 Get 过滤墓碑掩盖残留数据。
func RunDeletionBarrier(t *testing.T, s session.Snapshots, d lifecycle.Deletions, checkEmpty func(*testing.T, string)) {
	ctx := t.Context()
	put := func(id string, seq uint64) error {
		return s.Put(ctx, &v1.SessionSnapshot{SessionId: id, Seq: seq, Version: session.ProjectionVersion, Created: &v1.SessionCreated{BusinessLine: "bl", EndUser: "u"}})
	}
	remove := func(t *testing.T, id string) {
		t.Helper()
		now := time.Now()
		marked, err := d.Mark(ctx, &lifecycle.Tombstone{SessionID: id, BusinessLine: "bl", Reason: "end_user", RequestedAt: now})
		if err != nil || !marked {
			t.Fatalf("Mark = %v, %v", marked, err)
		}
		if err := s.Delete(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := d.Complete(ctx, id, now); err != nil {
			t.Fatal(err)
		}
	}
	assertGone := func(t *testing.T, id string) {
		t.Helper()
		checkEmpty(t, id)
		if got, err := s.Get(ctx, id); err != nil || got != nil {
			t.Fatalf("Get after Complete = %v, %v", got, err)
		}
	}
	t.Run("PutAfterComplete", func(t *testing.T) {
		const id = "ses_v1_000_000_late"
		if err := put(id, 1); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Get(ctx, id); err != nil || got.GetSeq() != 1 {
			t.Fatalf("Get before Mark = %v, %v", got, err)
		}
		remove(t, id)
		if err := put(id, 2); err != nil {
			t.Fatal(err)
		}
		assertGone(t, id)
	})
	t.Run("PutRacesDelete", func(t *testing.T) {
		const id = "ses_v1_000_000_race"
		const n = 8
		start := make(chan struct{})
		var ready, writers sync.WaitGroup
		ready.Add(n)
		for i := range n {
			writers.Go(func() {
				ready.Done()
				<-start
				for j := range 8 {
					seq := n*j + i + 1
					if seq < 0 {
						t.Errorf("invalid seq: %d", seq)
						return
					}
					if err := put(id, uint64(seq)); err != nil {
						t.Errorf("Put: %v", err)
						return
					}
				}
			})
		}
		ready.Wait()
		close(start)
		defer writers.Wait()
		remove(t, id)
		checkEmpty(t, id)
		writers.Wait()
		assertGone(t, id)
	})
}
