package wiring_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
)

func waitWatchDirty(t *testing.T, w policy.AuthorityWatch, what string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if w.Poll() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for authority watch signal: %s", what)
}

func TestStreamAuthorityWatchMemory(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1000, 0))
	k := wiring.New(wiring.Memory(clk), wiring.Options{
		Clock: clk, IDs: ids.Sequential, Blobs: artifact.NewMemBlobs(),
	})
	gen := ids.Sequential("memwatch")
	sid, err := gen.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	req := policy.DisclosureRequest{
		Exit: policy.ExitReplyArtifact, SessionID: sid, BusinessLine: "biz", EndUser: "user",
	}
	w := k.Service.Policy.WatchStream(ctx, req)
	defer w.Stop()
	if !w.Trusted {
		t.Fatal("expected memory authority watch to be trusted")
	}
	if w.Poll() {
		t.Fatal("watch should start clean")
	}

	meta, err := k.Artifacts.PutImmutable(ctx, sid, "file", "text/plain", []byte("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Artifacts.BlockSession(ctx, sid); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "mem artifact block")
	if err := k.Stores.ArtifactMeta.Delete(ctx, sid, meta.ID); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "mem artifact delete")

	if _, err := k.Stores.Deletions.Mark(ctx, &lifecycle.Tombstone{
		SessionID: sid, BusinessLine: "biz", Reason: "user_delete", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "mem session tombstone")
}

func TestStreamAuthorityWatchPostgres(t *testing.T) {
	pool, _ := pgtest.Fresh(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n := pg.NewNotifier(pool, nil)
	var wg sync.WaitGroup
	wg.Go(func() { n.Run(ctx) })
	defer func() { cancel(); wg.Wait() }()

	deadline := time.Now().Add(3 * time.Second)
	for !n.Ready() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !n.Ready() {
		t.Fatal("pg notifier did not become ready")
	}

	clk := clock.NewFake(time.Unix(2000, 0))
	k := wiring.New(pgwiring.Postgres(pool, n, clk), wiring.Options{
		Clock: clk, IDs: ids.Sequential, Blobs: artifact.NewMemBlobs(),
	})
	gen := ids.Sequential("pgwatch")
	sid, err := gen.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	req := policy.DisclosureRequest{
		Exit: policy.ExitReplyArtifact, SessionID: sid, BusinessLine: "biz", EndUser: "user",
	}
	w := k.Service.Policy.WatchStream(ctx, req)
	defer w.Stop()
	if !w.Trusted {
		t.Fatal("expected PG authority watch to be trusted when notifier is ready")
	}
	if w.Poll() {
		t.Fatal("watch should start clean")
	}

	meta, err := k.Artifacts.PutImmutable(ctx, sid, "file", "text/plain", []byte("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if err := k.Artifacts.BlockSession(ctx, sid); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "pg artifact block")
	if err := k.Stores.ArtifactMeta.Delete(ctx, sid, meta.ID); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "pg artifact delete")

	if _, err := k.Stores.Deletions.Mark(ctx, &lifecycle.Tombstone{
		SessionID: sid, BusinessLine: "biz", Reason: "user_delete", RequestedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "pg session tombstone")

	// 确保带外部策略评估器时自动回退为不可信（触发逐块复核）。
	withExt := *k.Service.Policy
	withExt.External = noopExternalPolicy{}
	hw := withExt.WatchStream(ctx, req)
	defer hw.Stop()
	if hw.Trusted {
		t.Fatal("expected watch with external policy evaluator to be untrusted")
	}
}

type noopExternalPolicy struct{}

func (noopExternalPolicy) Evaluate(_ context.Context, _ spipolicy.Request, base spipolicy.Decision) (spipolicy.Decision, error) {
	return base, nil
}
