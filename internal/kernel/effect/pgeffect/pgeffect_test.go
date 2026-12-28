package pgeffect_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/effecttest"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func TestPostgres(t *testing.T) {
	pgtest.DSN(t)
	effecttest.Run(t, func(t *testing.T, clk clock.Clock) effecttest.Stores {
		pool, notifier := pgtest.Fresh(t)
		d := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
		e, p := pgeffect.New(pool, clk, d)
		return effecttest.Stores{Effects: e, Proposals: p, Deletions: d}
	})
}

func TestProposalJoinsTransaction(t *testing.T) {
	ctx := t.Context()
	pool, notifier := pgtest.Fresh(t)
	d := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
	_, p := pgeffect.New(pool, clock.NewFake(time.Unix(1700000000, 0)), d)
	gen := ids.Sequential("tx")
	sid, err := gen.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	pid, err := gen.ForSession("prop", sid)
	if err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("rollback")
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		txCtx := pgeffect.WithTx(ctx, pool, tx)
		_, err := p.PutProposalReceipt(txCtx, effect.ProposalReceipt{SessionID: sid, ProposalID: pid,
			ProposalDigest: strings.Repeat("a", 64), AcceptedSeq: 1, ResultJSON: []byte("null")})
		if err != nil {
			return err
		}
		if _, err := p.GetProposalReceipt(txCtx, sid, pid); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	if _, err := p.GetProposalReceipt(ctx, sid, pid); !errors.Is(err, effect.ErrNotFound) {
		t.Fatalf("receipt survived rollback: %v", err)
	}
}

func TestSlotFenceAndReconcileStats(t *testing.T) {
	ctx := t.Context()
	pool, notifier := pgtest.Fresh(t)
	clk := clock.NewFake(time.Unix(1700000000, 0))
	d := pglifecycle.Deletions{Pool: pool, Notifier: notifier}
	ledger, proposals := pgeffect.New(pool, clk, d)
	gen := ids.Sequential("sf")
	sid, err := gen.Session("user")
	if err != nil {
		t.Fatal(err)
	}
	slot, err := shard.SessionSlotOf(sid)
	if err != nil {
		t.Fatal(err)
	}
	effID, err := gen.ForSession("eff", sid)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := gen.ForSession("prop", sid)
	if err != nil {
		t.Fatal(err)
	}
	// 先验证同一事务内多次写入（共享 txState 缓存）正常提交。
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		txCtx := pgeffect.WithTx(ctx, pool, tx)
		// 重复调用 WithTx 应复用同一 scope。
		txCtx = pgeffect.WithTx(txCtx, pool, tx)
		if _, err := proposals.PutProposalReceipt(txCtx, effect.ProposalReceipt{
			SessionID: sid, ProposalID: pid, ProposalDigest: strings.Repeat("b", 64), AcceptedSeq: 1, ResultJSON: []byte("null"),
		}); err != nil {
			return err
		}
		_, err := ledger.Create(txCtx, effect.Effect{
			Key:                      effect.Key{SessionID: sid, EffectID: effID},
			ExecID:                   "exec-1",
			AdapterID:                effect.NodeAdapterID,
			CapabilityID:             "cap-1",
			CapabilityVersion:        "v1",
			IdempotencyMode:          v2.IdempotencyMode_IDEMPOTENCY_MODE_KEYED_RETRY,
			IdempotencyWindowSeconds: 60,
			ReconcileMode:            v2.ReconcileMode_RECONCILE_MODE_POLL_BY_EFFECT_ID,
			DispatchStage:            effect.Ready,
			ParamsSHA256:             strings.Repeat("c", 64),
			ProjectionSHA256:         strings.Repeat("d", 64),
			Recipient:                "r1",
			Resource:                 "res1",
			ReconcileUntil:           clk.Now().Add(time.Hour),
		})
		return err
	})
	if err != nil {
		t.Fatalf("WithTx create failed: %v", err)
	}
	started, err := ledger.MarkDispatchStarted(ctx, effect.Key{SessionID: sid, EffectID: effID}, effect.Dispatch{})
	if err != nil {
		t.Fatalf("MarkDispatchStarted failed: %v", err)
	}
	stats, err := ledger.ReconcileStats(ctx)
	if err != nil {
		t.Fatalf("ReconcileStats failed: %v", err)
	}
	if stats.Pending != 1 || stats.Unknown != 0 || stats.Oldest.IsZero() {
		t.Fatalf("unexpected ReconcileStats before unknown: %+v (started=%+v)", stats, started)
	}
	if _, _, err := ledger.RecordEvidence(ctx, effect.Evidence{
		Key: started.Key, ReceiverReceiptID: "rcpt-unk", DispatchEpoch: started.DispatchEpoch,
		Outcome: effect.Unknown, AdapterID: started.AdapterID, Recipient: started.Recipient, ParamsSHA256: started.ParamsSHA256,
	}); err != nil {
		t.Fatalf("RecordEvidence unknown failed: %v", err)
	}
	stats, err = ledger.ReconcileStats(ctx)
	if err != nil {
		t.Fatalf("ReconcileStats after unknown failed: %v", err)
	}
	if stats.Pending != 0 || stats.Unknown != 1 || !stats.Oldest.IsZero() {
		t.Fatalf("unexpected ReconcileStats after unknown: %+v", stats)
	}
	// 写入 slot_fences 后，effects 与 proposal_receipts 写入均应返回 shard.ErrSlotFenced，且 ReconcileStats 应忽略已围栏槽位。
	if err := pg.SetSlotFences(ctx, pool, []int{slot}, shard.SlotFenced, 1); err != nil {
		t.Fatal(err)
	}
	stats, err = ledger.ReconcileStats(ctx)
	if err != nil {
		t.Fatalf("ReconcileStats after fence failed: %v", err)
	}
	if stats.Pending != 0 || stats.Unknown != 0 || !stats.Oldest.IsZero() {
		t.Fatalf("expected fenced slot excluded from ReconcileStats, got %+v", stats)
	}
	if _, err := ledger.BumpAuthorizationEpoch(ctx, effect.Key{SessionID: sid, EffectID: effID}); !shard.IsFenced(err) || !pg.IsUnavailable(err) {
		t.Fatalf("expected fenced unavailable error on effect update, got %v", err)
	}
	pid2, err := gen.ForSession("prop", sid)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proposals.PutProposalReceipt(ctx, effect.ProposalReceipt{
		SessionID: sid, ProposalID: pid2, ProposalDigest: strings.Repeat("e", 64), AcceptedSeq: 2, ResultJSON: []byte("null"),
	}); !shard.IsFenced(err) || !pg.IsUnavailable(err) {
		t.Fatalf("expected fenced unavailable error on proposal receipt, got %v", err)
	}
	// 非 read committed 事务仍应被拒绝。
	err = pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		txCtx := pgeffect.WithTx(ctx, pool, tx)
		_, err := proposals.PutProposalReceipt(txCtx, effect.ProposalReceipt{
			SessionID: sid, ProposalID: pid2, ProposalDigest: strings.Repeat("e", 64), AcceptedSeq: 2, ResultJSON: []byte("null"),
		})
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "read committed") {
		t.Fatalf("expected read committed error, got %v", err)
	}
}
