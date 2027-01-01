package janitor_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func TestJanitorSweepReconcilesExpiredArchiveObjects(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t)
	sid := e.session(t, "day")

	ledger, ok := e.stors.Archives.(storage.ArchiveObjectLedger)
	if !ok {
		t.Fatal("memory archive store does not implement ArchiveObjectLedger")
	}
	orphanKey := session.ArchiveBlobKey(sid, 1)
	if err := ledger.StageArchiveObject(ctx, sid, orphanKey, e.clk.Now(), e.clk.Now().Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := e.core.Store.Blobs.Put(ctx, orphanKey, bytes.NewReader([]byte("orphan-janitor"))); err != nil {
		t.Fatal(err)
	}

	j := e.core.Janitor("j-archive", nil)
	// 未过期前 Sweep 不回收在途对象。
	if err := j.Sweep(ctx); err != nil {
		t.Fatalf("early Sweep: %v", err)
	}
	if rc, err := e.core.Store.Blobs.Get(ctx, orphanKey); err != nil {
		t.Fatalf("unexpired blob missing: %v", err)
	} else {
		_ = rc.Close()
	}

	// 到期后 Sweep 自动围栏并物理删除孤立冷对象。
	e.clk.Advance(6 * time.Minute)
	if err := j.Sweep(ctx); err != nil {
		t.Fatalf("post-expiry Sweep: %v", err)
	}
	if _, err := e.core.Store.Blobs.Get(ctx, orphanKey); err == nil {
		t.Fatal("expired orphan blob survived Janitor.Sweep")
	}
	if st, has, err := e.core.Store.ArchiveObjectStats(ctx); err != nil || !has || st.Staging != 0 || st.Obsolete != 0 {
		t.Fatalf("ArchiveObjectStats after Sweep = (%+v, %v, %v), want 0 staging/obsolete", st, has, err)
	}
}
