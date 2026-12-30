package wiring_test

import (
	"context"
	"sync"
	"testing"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring/pgwiring"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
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
		Security: wiring.SecurityOptions{ConsentEnabled: func(string, consent.Kind) bool { return true }},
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
	if err := k.Stores.Consents.Put(ctx, "biz", "user", "sensitive", clk.Now()); err != nil {
		t.Fatal(err)
	}
	if err := k.Stores.Consents.Delete(ctx, "biz", "user", "sensitive"); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "mem consent delete")

	if _, err := k.Stores.Revocations.Revoke(ctx, revocation.Record{
		Key:       revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "doc", ID: "d1"},
		SessionID: sid, MinValidEpoch: 1, RevokedAt: clk.Now(), UpdatedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "mem source revoke")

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
		Security: wiring.SecurityOptions{ConsentEnabled: func(string, consent.Kind) bool { return true }},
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

	if err := k.Stores.Consents.Put(ctx, "biz", "user", "sensitive", clk.Now()); err != nil {
		t.Fatal(err)
	}
	if err := k.Stores.Consents.Delete(ctx, "biz", "user", "sensitive"); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "pg consent delete")

	if _, err := k.Stores.Revocations.Revoke(ctx, revocation.Record{
		Key:       revocation.Key{BusinessLine: "biz", EndUser: "user", Kind: "doc", ID: "d1"},
		SessionID: sid, MinValidEpoch: 1, RevokedAt: clk.Now(), UpdatedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	waitWatchDirty(t, w, "pg source revoke")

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

	// 确保带风控 Hook 时自动回退为不可信（触发逐块复核）。
	withHook := *k.Service.Policy
	withHook.Hooks = []policy.RiskHook{noopRiskHook{}}
	hw := withHook.WatchStream(ctx, req)
	defer hw.Stop()
	if hw.Trusted {
		t.Fatal("expected watch with risk hooks to be untrusted")
	}

	// 确保存在记忆来源引用时自动回退为不可信。
	memReq := req
	memReq.Sources = []policy.SourceRef{{Kind: "memory", ID: "m1", BusinessLine: "biz"}}
	mw := k.Service.Policy.WatchStream(ctx, memReq)
	defer mw.Stop()
	if mw.Trusted {
		t.Fatal("expected watch with memory sources to be untrusted")
	}
	_ = v2.Provenance_PROVENANCE_UNSPECIFIED
}

type noopRiskHook struct{}

func (noopRiskHook) TightenDisclosure(_ context.Context, _ policy.DisclosureRequest, d policy.DisclosureDecision) (policy.DisclosureDecision, error) {
	return d, nil
}
