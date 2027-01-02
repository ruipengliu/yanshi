package service

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type txGuardBlobStore struct {
	blob.Store
	t           *testing.T
	inTx        *atomic.Bool
	outsideGets atomic.Int64
	txGets      atomic.Int64
}

func (b *txGuardBlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if b.inTx.Load() {
		b.txGets.Add(1)
		b.t.Errorf("forbidden cold archive Blobs.Get(%q) while holding SessionTx lock", key)
	} else {
		b.outsideGets.Add(1)
	}
	return b.Store.Get(ctx, key)
}

func seedColdTxService(t *testing.T) (*Service, *session.Store, *txGuardBlobStore, string) {
	t.Helper()
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC))
	gen := ids.Sequential("reg")
	sid, err := gen.Session("alice")
	if err != nil {
		t.Fatal(err)
	}
	cores := memstore.New(memstore.Options{
		Now:               clk.Now,
		CanRepairSnapshot: session.CanRepairDecodedSnapshot,
	}).CoreStores()

	var inTx atomic.Bool
	blobs := &txGuardBlobStore{Store: artifact.NewMemBlobs(), t: t, inTx: &inTx}
	store := &session.Store{
		Log:       cores.Log,
		SessionTx: cores.SessionTx,
		IDs:       gen,
		Clock:     clk,
		Snapshots: cores.Snapshots,
		Deletions: cores.Deletions,
		Archives:  cores.Archives,
		Blobs:     blobs,
	}
	baseTx := cores.SessionTx
	wrappedTx := storage.SessionTxFunc(func(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		return baseTx.Transact(ctx, scope, func(tx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
			inTx.Store(true)
			defer inTx.Store(false)
			return fn(tx, view)
		})
	})
	svc := &Service{
		Store:     store,
		Deletions: cores.Deletions,
		ExecutionDependencies: ExecutionDependencies{
			Effects:          effect.NewLedger(cores.Effects, clk, cores.Deletions),
			ProposalReceipts: effect.NewProposals(cores.Effects, clk, cores.Deletions),
			SessionTx:        wrappedTx,
		},
	}

	st := &session.State{SessionID: sid}
	textBlock := func(s string) []*v1.ContentBlock {
		return []*v1.ContentBlock{{Kind: &v1.ContentBlock_Text{Text: &v1.Text{Text: s}}}}
	}
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec1", InputId: "in1", Input: textBlock("m1")}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec1", InputId: "in2", Steered: true, Input: textBlock("m2")}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec1", InputId: "in3", Steered: true, Input: textBlock("m3")}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec1", InputId: "in4", Steered: true, Input: textBlock("m4")}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{ExecId: "exec1", InputId: "in5", Steered: true, Input: textBlock("m5")}}},
	); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := store.ArchiveSession(ctx, sid, 3); err != nil || !ok {
		t.Fatalf("ArchiveSession(3): ok=%v err=%v", ok, err)
	}
	return svc, store, blobs, sid
}

// 回归测试（漏洞 B）：ReadHistoryPageInTx(tx, sid, view, 0, 0) 在冷归档会话上正常触发锁外全量预取并返回全部事件，绝不陷入 64 轮死循环。
func TestReadHistoryPageInTxZeroArgsOnColdSession(t *testing.T) {
	ctx := t.Context()
	svc, store, blobs, sid := seedColdTxService(t)
	st, err := store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	blobs.outsideGets.Store(0)
	blobs.txGets.Store(0)

	var attempts int
	var got []*v1.Event
	if _, _, err := svc.updateExecutionWithState(ctx, sid, st, func(tx context.Context, view storage.SessionView, _ *session.State) (txPlan, error) {
		attempts++
		events, err := store.ReadHistoryPageInTx(tx, sid, view, 0, 0)
		if err != nil {
			return txPlan{}, err
		}
		got = events
		return txPlan{}, nil
	}); err != nil {
		t.Fatalf("updateExecutionWithState ReadHistoryPageInTx(0, 0): %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2 (1 cold request + 1 prefetched hit)", attempts)
	}
	if len(got) != 6 || got[0].GetSeq() != 1 || got[5].GetSeq() != 6 {
		t.Fatalf("got %d events (first=%d last=%d), want 6 (1..6)", len(got), got[0].GetSeq(), got[len(got)-1].GetSeq())
	}
	if blobs.txGets.Load() != 0 || blobs.outsideGets.Load() == 0 {
		t.Fatalf("blob reads: tx=%d outside=%d, want tx=0 outside>0", blobs.txGets.Load(), blobs.outsideGets.Load())
	}
}

// 回归测试（漏洞 A）：锁外 PrefetchColdHistory 完成后、进入 SessionTx 锁前并发归档推进冷水位并裁剪热前缀，
// ReadHistoryPageInTx 必须返回新的 *ColdReadRequestError 触发外层重新预取并最终成功。
func TestReadHistoryPageInTxConcurrentArchiveWatermarkAdvance(t *testing.T) {
	ctx := t.Context()
	svc, store, blobs, sid := seedColdTxService(t)
	st, err := store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	blobs.outsideGets.Store(0)
	blobs.txGets.Store(0)

	// 在第 2 次进入 SessionTx（即第 1 次锁外预取 [1..3] 完成之后）前并发归档至 seq=5，裁剪热库 [3..4]。
	baseTx := svc.SessionTx
	var txCalls int
	var concurrentArchived bool
	svc.SessionTx = storage.SessionTxFunc(func(ctx context.Context, scope storage.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		txCalls++
		if txCalls == 2 && !concurrentArchived {
			concurrentArchived = true
			if _, ok, err := store.ArchiveSession(ctx, sid, 5); err != nil || !ok {
				t.Fatalf("concurrent ArchiveSession(5): ok=%v err=%v", ok, err)
			}
		}
		return baseTx.Transact(ctx, scope, fn)
	})

	var sawRetryColdErr bool
	var got []*v1.Event
	if _, _, err := svc.updateExecutionWithState(ctx, sid, st, func(tx context.Context, view storage.SessionView, _ *session.State) (txPlan, error) {
		events, err := store.ReadHistoryPageInTx(tx, sid, view, 0, 0)
		if err != nil {
			var coldErr *session.ColdReadRequestError
			if txCalls == 2 && errors.As(err, &coldErr) {
				sawRetryColdErr = true
			}
			return txPlan{}, err
		}
		got = events
		return txPlan{}, nil
	}); err != nil {
		t.Fatalf("updateExecutionWithState with concurrent archive advance failed: %v", err)
	}
	if !sawRetryColdErr {
		t.Fatal("expected ReadHistoryPageInTx to return a fresh *ColdReadRequestError after concurrent watermark advance")
	}
	if txCalls != 3 {
		t.Fatalf("txCalls = %d, want 3 (initial miss -> stale prefetch re-request -> fresh prefetch success)", txCalls)
	}
	if len(got) != 6 || got[0].GetSeq() != 1 || got[5].GetSeq() != 6 {
		t.Fatalf("got %d events, want 6 (1..6)", len(got))
	}
	if blobs.txGets.Load() != 0 {
		t.Fatalf("txGets = %d, want 0", blobs.txGets.Load())
	}
}
