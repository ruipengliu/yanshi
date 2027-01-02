package service_test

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
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/blob"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type noTxBlobStore struct {
	blob.Store
	t           *testing.T
	inTx        *atomic.Bool
	outsideGets atomic.Int64
	txGets      atomic.Int64
}

func (b *noTxBlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if b.inTx.Load() || txscope.RequireOutside(ctx) != nil {
		b.txGets.Add(1)
		b.t.Errorf("Blobs.Get(%q) called while SessionTx lock is held", key)
	} else {
		b.outsideGets.Add(1)
	}
	return b.Store.Get(ctx, key)
}

func TestArchiveOutOfTxHydrationAndColdBarrierPrefetch(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC))
	gen := ids.Sequential("ev")
	sid, err := gen.Session("user")
	if err != nil {
		t.Fatal(err)
	}

	cores := memstore.New(memstore.Options{
		Now:               clk.Now,
		CanRepairSnapshot: session.CanRepairDecodedSnapshot,
	}).CoreStores()

	var inTx atomic.Bool
	blobs := &noTxBlobStore{Store: artifact.NewMemBlobs(), t: t, inTx: &inTx}
	store := &session.Store{
		Log:       cores.Log,
		IDs:       gen,
		Clock:     clk,
		Snapshots: cores.Snapshots,
		Waking:    cores.Waking,
		Outbox:    cores.Outbox,
		Deletions: cores.Deletions,
		Archives:  cores.Archives,
		Blobs:     blobs,
	}

	baseTx := cores.SessionTx
	wrappedTx := storage.SessionTxFunc(func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
		return baseTx.Transact(ctx, scope, func(tx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
			inTx.Store(true)
			defer inTx.Store(false)
			return fn(tx, view)
		})
	})

	svc := &service.Service{
		Store:     store,
		Deletions: cores.Deletions,
		ExecutionDependencies: service.ExecutionDependencies{
			Effects:          effect.NewLedger(cores.Effects, clk, cores.Deletions),
			ProposalReceipts: effect.NewProposals(cores.Effects, clk, cores.Deletions),
			SessionTx:        wrappedTx,
		},
	}

	// 1. 构造会话与执行，推进至多条事件。
	st := &session.State{SessionID: sid}
	const execID = "exec_cold_tx_1"
	if err := store.Commit(ctx, st,
		&v1.Event{Payload: &v1.Event_SessionCreated{SessionCreated: &v1.SessionCreated{
			BusinessLine: "acme", EndUser: "alice", Target: &v1.TargetRef{TargetId: "t1", Version: "1"},
		}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: execID, InputId: "in-1", Input: testTextBlocks("start"),
		}}},
		&v1.Event{Payload: &v1.Event_ExecutionStarted{ExecutionStarted: &v1.ExecutionStarted{
			ExecId: execID, ExecEpoch: 1, BizVersion: "1", RootExecId: execID, StartSeq: 2, WorkerId: "w1",
		}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: execID, InputId: "in-2", Steered: true, Input: testTextBlocks("steer-1"),
		}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: execID, InputId: "in-3", Steered: true, Input: testTextBlocks("steer-2"),
		}}},
		&v1.Event{Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
			ExecId: execID, InputId: "in-4", Steered: true, Input: testTextBlocks("steer-3"),
		}}},
	); err != nil {
		t.Fatal(err)
	}
	if st.Seq != 6 {
		t.Fatalf("seed Seq = %d, want 6", st.Seq)
	}

	// 增量封存为两段：[1..3] 与 [4..5]，热库保留锚点 5 与热尾 6。
	if _, ok, err := store.ArchiveSession(ctx, sid, 3); err != nil || !ok {
		t.Fatalf("ArchiveSession(3): ok=%v err=%v", ok, err)
	}
	if _, ok, err := store.ArchiveSession(ctx, sid, 5); err != nil || !ok {
		t.Fatalf("ArchiveSession(5): ok=%v err=%v", ok, err)
	}

	// 场景 A：删除热快照后调用 SubmitProposal（known=nil），必须在锁外完成冷历史水合，锁内 Blobs.Get == 0 且提交成功。
	if err := cores.Snapshots.Delete(ctx, sid); err != nil {
		t.Fatal(err)
	}
	blobs.outsideGets.Store(0)
	blobs.txGets.Store(0)
	resp, err := svc.SubmitProposal(ctx, sid, &v1.Proposal{
		ExecId:      execID,
		ExecEpoch:   1,
		ProposalId:  "prop-hydrated-1",
		ConsumedSeq: 2,
		Barrier:     v1.CommitBarrier_COMMIT_BARRIER_STATE_ONLY,
		Control:     &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}, nil)
	if err != nil {
		t.Fatalf("SubmitProposal after snapshot deletion: %v", err)
	}
	if resp.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		t.Fatalf("SubmitProposal status = %v (%s), want ACCEPTED", resp.GetStatus(), resp.GetRejectionCode())
	}
	if blobs.txGets.Load() != 0 {
		t.Fatalf("txGets = %d, want 0", blobs.txGets.Load())
	}
	if blobs.outsideGets.Load() < 2 {
		t.Fatalf("expected outsideGets >= 2 for two cold segments hydration, got %d", blobs.outsideGets.Load())
	}

	// 场景 B：有热快照时（LoadOrSyncInTx 无需水合），跨两段冷归档执行提交屏障校验：
	// ConsumedSeq=2 落在段 1，[3..5] 跨段 1 与段 2（含 steered 输入），必须在锁外预取冷区并准确返回 unconsumed_facts 冲突，锁内 Blobs.Get == 0。
	loaded, err := store.Load(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	if err := cores.Snapshots.Put(ctx, loaded.Snapshot()); err != nil {
		t.Fatal(err)
	}
	blobs.outsideGets.Store(0)
	blobs.txGets.Store(0)
	conflictResp, err := svc.SubmitProposal(ctx, sid, &v1.Proposal{
		ExecId:           execID,
		ExecEpoch:        1,
		ProposalId:       "prop-barrier-cold-2",
		ExpectedStateRev: 1,
		ConsumedSeq:      2,
		Barrier:          v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS,
		Control:          &v1.WaitOrDone{Kind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE},
	}, nil)
	if !errors.Is(err, service.ErrConflict) {
		t.Fatalf("SubmitProposal cross-cold barrier err = %v, want service.ErrConflict", err)
	}
	if conflictResp.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT ||
		conflictResp.GetRejectionCode() != "unconsumed_facts" {
		t.Fatalf("cross-cold barrier resp = (%v, %q), want CONFLICT/unconsumed_facts", conflictResp.GetStatus(), conflictResp.GetRejectionCode())
	}
	if blobs.txGets.Load() != 0 {
		t.Fatalf("cross-cold barrier txGets = %d, want 0", blobs.txGets.Load())
	}
	if blobs.outsideGets.Load() == 0 {
		t.Fatalf("expected outsideGets > 0 for cross-cold barrier prefetch")
	}
}
