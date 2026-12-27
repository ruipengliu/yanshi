package pgrevocation_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation/pgrevocation"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// 对着真实用户库统计独占客户端的连接获取次数，排除投递器和后台通知的影响。
// 同一用户库每轮核验只需要一次连接。未命中、拒绝与无来源也都不能跳过注销屏障。
func TestAuthorityLookupsBoundedByOwner(t *testing.T) {
	ctx := t.Context()
	admin, notifier := pgtest.Fresh(t)
	pool, err := pgxpool.NewWithConfig(ctx, admin.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	store := pgrevocation.Store{Pool: pool, Notifier: notifier}
	d := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
	c := revocation.Checker{Store: revocation.Protect(store, d), Deletions: d}
	src := make([]summary.SourceVersion, 512)
	for i := range src {
		src[i] = summary.SourceVersion{Kind: "input", ID: fmt.Sprint(i), Epoch: 3}
	}
	check := func(sources []summary.SourceVersion, reason string) {
		t.Helper()
		start := pool.Stat().AcquireCount()
		blocked, why, err := c.CheckAuthoritative(ctx, "bl", "u", sources)
		if err != nil || blocked != (reason != "") || why != reason {
			t.Fatalf("blocked=%v reason=%q err=%v", blocked, why, err)
		}
		if n := pool.Stat().AcquireCount() - start; n != 1 {
			t.Errorf("%d sources required %d separate acquisitions, want 1", len(sources), n)
		}
	}
	check(src, "")
	check(nil, "")
	revoke := func(id, reason string, epoch uint64) {
		t.Helper()
		now := time.Now()
		_, err := store.Revoke(ctx, revocation.Record{Key: revocation.Key{BusinessLine: "bl", EndUser: "u", Kind: "input", ID: id}, MinValidEpoch: epoch, Reason: reason, RevokedAt: now, UpdatedAt: now})
		if err != nil {
			t.Fatal(err)
		}
	}
	revoke("511", "last", 4)
	check(src, "last")
	revoke("2", "first", math.MaxInt64)
	check(src, "first")
	check([]summary.SourceVersion{src[511], src[2]}, "last")
	check([]summary.SourceVersion{{Kind: "artifact", ID: "511", Epoch: 1}, {Kind: "input", ID: "511", Epoch: 4}}, "")
	check([]summary.SourceVersion{{Kind: "input", ID: "511", Epoch: 4}, src[511]}, "last")
	if err := pg.SetSlotFences(ctx, admin, []int{shard.Hash("u")}, shard.SlotFenced, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.CheckAuthoritative(ctx, "bl", "u", src[:1]); !errors.Is(err, shard.ErrSlotFenced) {
		t.Fatalf("empty revoked set on fenced slot: %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := c.CheckAuthoritative(canceled, "bl", "u", src); err == nil {
		t.Fatal("cancelled check returned success")
	}
}

// 同一池可以在单个读视图中确认两层权限。另一池、其它配置或包装器必须独立参与。
func TestOwnerAndSourceUseMatchingAuthorities(t *testing.T) {
	ctx := t.Context()
	a, notifyA := pgtest.Fresh(t)
	b, notifyB := pgtest.Fresh(t)
	ownA := pglifecycle.Deletions{Pool: a, Notifier: notifyA}
	ownB := pglifecycle.Deletions{Pool: b, Notifier: notifyB}
	src := pgrevocation.Store{Pool: a, Notifier: notifyA}
	checker := revocation.Checker{Store: revocation.Protect(src, ownA), Deletions: ownA}
	in := []summary.SourceVersion{{Kind: "input", ID: "source"}}
	check := func(line string, refs []summary.SourceVersion, deleted bool) {
		t.Helper()
		b, why, err := checker.CheckAuthoritative(ctx, line, "user", refs)
		if err != nil || b != deleted || deleted != (why == "end_user_deleted") {
			t.Fatalf("deleted=%t reason=%q err=%v want=%t", b, why, err, deleted)
		}
	}
	remove := func(d pglifecycle.Deletions, line string) {
		t.Helper()
		if _, err := d.MarkEndUser(ctx, &lifecycle.EndUserTombstone{BusinessLine: line, EndUser: "user", RequestID: "remove-" + line, RequestedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	check("one", in, false)
	remove(ownA, "one")
	check("one", in, true)
	check("one", nil, true)
	check("two", in, false)
	checker.Deletions = ownB
	remove(ownB, "two")
	check("two", in, true)
	check("one", in, false)
	checker.Deletions = unavailableOwner{EndUserDeletions: ownA}
	if _, _, err := checker.CheckAuthoritative(ctx, "three", "user", in); !errors.Is(err, shard.ErrUnavailable) {
		t.Fatalf("lost failing authority, err=%v", err)
	}
}

type unavailableOwner struct{ lifecycle.EndUserDeletions }

func (u unavailableOwner) GetEndUser(context.Context, string, string) (*lifecycle.EndUserTombstone, error) {
	return nil, shard.ErrUnavailable
}
