package pgeffect_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/effecttest"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/ids"
	"github.com/ruipengliu/yanshi/internal/platform/pg/pgtest"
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
