// Package pgwiring assembles PostgreSQL-backed wiring.Stores without coupling
// internal/kernel/wiring itself to PostgreSQL or pgxpool.
package pgwiring

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact/pgartifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node/pgnode"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
)

// Postgres 返回单库纯 L0 PostgreSQL 存储集合。
func Postgres(pool *pgxpool.Pool, n *pg.Notifier, clk clock.Clock) wiring.Stores {
	o := pgoutbox.Store{Pool: pool, Notifier: n}
	inputs := pginputindex.Store{Pool: pool}
	l := pglog.New(pool, n).WithInputIndex(inputs).WithInteractionIndex(pginteraction.Store{Pool: pool})
	q := pgqueue.New(pool, clk, pgqueue.Sessions).WithNotifier(n)
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}
	effects, proposals := pgeffect.New(pool, clk, d)
	snapshots := pgsnapshot.Store{Pool: pool}
	waking := l.Waking(q)
	interactions := l.InteractionIndex()

	execTxFactory := func(base *session.Store) service.ExecutionTransaction {
		if pool == nil {
			return nil
		}
		return func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
			sid := scope.SessionID
			store := *base.TransactionView()
			store.Log, store.Waking, store.Deletions = l, waking, d
			if base.Snapshots != nil {
				store.Snapshots = snapshots
			} else {
				store.Snapshots = nil
			}
			exec := service.ExecutionStores{
				Store:        &store,
				Proposals:    proposals,
				Effects:      effects,
				Interactions: interactions,
			}
			return pg.BeginSessionTx(ctx, pool, sid, func(txCtx context.Context, _ pgx.Tx) error {
				if l.UsesPool(pool) && l.CoversDeletions(d) {
					exec.DeletionGuard = l
				}
				if err := fn(txCtx, exec); err != nil {
					return err
				}
				state := pg.SessionState(txCtx, pool)
				if exec.DeletionGuard != nil && state != nil && state.LiveSessions[sid] {
					return nil
				}
				return wiring.CheckTombstone(txCtx, d, sid)
			})
		}
	}

	return wiring.Stores{
		EventBus:           pg.NewEventBus(n),
		IsUnavailable:      pg.IsUnavailable,
		ExecutionTxFactory: execTxFactory,
		InputAcceptances:   inputs,
		Interactions:       interactions,
		Outbox:             o,
		Log:                l,
		Queue:              q,
		Waking:             waking,
		Dir:                pgnode.NewDirectory(pool, n, clk),
		Inbox:              pgnode.NewInbox(pool, n),
		ArtifactMeta:       pgartifact.Meta{Pool: pool, Notifier: n},
		Index:              pglifecycle.Index{Pool: pool},
		Deletions:          d,
		Effects:            effects,
		ProposalReceipts:   proposals,
		JanitorQueue:       pgqueue.New(pool, clk, pgqueue.Janitor).WithNotifier(n),
		Snapshots:          snapshots,
	}
}
