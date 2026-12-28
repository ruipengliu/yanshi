package pgmodelstream_test

import (
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream/pgmodelstream"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
)

func TestPruneSettledReapsEphemeralAndRetainsRecentGenerations(t *testing.T) {
	ctx := t.Context()
	pool, notifier := pgtest.Fresh(t)
	now := time.Unix(1700000000, 0).UTC()
	clk := clock.NewFake(now)
	store := pgmodelstream.Store{Pool: pool, Notifier: notifier, Clock: clk}

	ephKey := modelstream.Key{SessionID: "ses_v1_000_000_p1", Key: "m1", ExecID: "x1", Epoch: 1, Generation: 0}
	genKey := modelstream.Key{SessionID: "ses_v1_000_000_p1", Key: "m2", ExecID: "x1", Epoch: 1, Generation: 1}
	oldGenKey := modelstream.Key{SessionID: "ses_v1_000_000_p1", Key: "m3", ExecID: "x1", Epoch: 1, Generation: 2}

	for _, k := range []modelstream.Key{ephKey, genKey, oldGenKey} {
		rec, err := modelstream.Admit(ctx, store, k, modelstream.Model, "owner", 10*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := modelstream.Finish(ctx, store, rec, modelstream.ProviderCompleted, nil); err != nil {
			t.Fatal(err)
		}
	}
	// 将 oldGenKey 的租约时间拨至 8 天前。
	if _, err := pool.Exec(ctx, `UPDATE model_streams SET lease_until = $1 WHERE stream_key = 'm3'`, now.Add(-8*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	// 将 ephKey 与 genKey 拨至 2 小时前。
	if _, err := pool.Exec(ctx, `UPDATE model_streams SET lease_until = $1 WHERE stream_key IN ('m1','m2')`, now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	pruned, err := store.PruneSettled(ctx, now.Add(-time.Hour), now.Add(-7*24*time.Hour), 100)
	if err != nil {
		t.Fatal(err)
	}
	if pruned != 2 {
		t.Fatalf("pruned = %d, want 2 (m1 ephemeral + m3 aged generation)", pruned)
	}
	if _, err := store.Get(ctx, ephKey); err == nil {
		t.Fatal("expected ephemeral settled row m1 pruned")
	}
	if _, err := store.Get(ctx, oldGenKey); err == nil {
		t.Fatal("expected 8d-old generation row m3 pruned")
	}
	if _, err := store.Get(ctx, genKey); err != nil {
		t.Fatalf("expected 2h-old generation tombstone m2 retained, got %v", err)
	}
}
