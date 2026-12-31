// Package pgwiring assembles PostgreSQL-backed wiring.Stores without coupling
// internal/kernel/wiring itself to PostgreSQL or pgxpool.
package pgwiring

import (
	"context"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact/pgartifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node/pgnode"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type pgSessionTx struct {
	pool         *pgxpool.Pool
	log          *pglog.Log
	logView      storage.EventLog
	waking       storage.WakingLog
	effects      storage.EffectBackend
	proposals    storage.ProposalStore
	deletions    lifecycle.Deletions
	interactions interaction.Store
}

func (m pgSessionTx) WithLogOverride(log storage.EventLog, waking storage.WakingLog) storage.SessionTxManager {
	if log != nil {
		m.logView = log
	}
	if waking != nil {
		m.waking = waking
	}
	return m
}

func (m pgSessionTx) RunSessionTx(ctx context.Context, scope storage.Scope, fn func(ctx context.Context, tx storage.TxStores) error) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	sid := scope.SessionID
	return pg.BeginSessionTx(ctx, m.pool, sid, func(txCtx context.Context, _ pgx.Tx) error {
		closed := &atomic.Bool{}
		defer closed.Store(true)
		var guard storage.DeletionGuard
		if m.log.UsesPool(m.pool) && m.log.CoversDeletions(m.deletions) {
			guard = m.log
		}
		logView := m.logView
		if logView == nil {
			logView = m.log
		}
		txStores := wiring.GuardSessionTx(scope, closed, storage.TxStores{
			Log:           logView,
			Waking:        m.waking,
			Effects:       m.effects,
			Proposals:     m.proposals,
			Deletions:     m.deletions,
			Interactions:  m.interactions,
			DeletionGuard: guard,
		}, nil)
		err := fn(txCtx, txStores)
		if err != nil {
			return err
		}
		state := pg.SessionState(txCtx, m.pool)
		if guard != nil && state != nil && state.LiveSessions[sid] {
			return nil
		}
		return wiring.CheckScopeTombstone(txCtx, m.deletions, scope)
	})
}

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

	var sessionTx storage.SessionTxManager
	if pool != nil {
		sessionTx = pgSessionTx{
			pool:         pool,
			log:          l,
			waking:       waking,
			effects:      effects.Backend(),
			proposals:    proposals.Backend(),
			deletions:    d,
			interactions: interactions,
		}
	}

	return wiring.Stores{
		EventBus:         pg.NewEventBus(n),
		IsUnavailable:    pg.IsUnavailable,
		SessionTx:        sessionTx,
		InputAcceptances: inputs,
		Interactions:     interactions,
		Outbox:           o,
		Log:              l,
		Queue:            q,
		Waking:           waking,
		Dir:              pgnode.NewDirectory(pool, n, clk),
		Inbox:            pgnode.NewInbox(pool, n),
		ArtifactMeta:     pgartifact.Meta{Pool: pool, Notifier: n},
		Index:            pglifecycle.Index{Pool: pool},
		Deletions:        d,
		Effects:          effects,
		ProposalReceipts: proposals,
		JanitorQueue:     pgqueue.New(pool, clk, pgqueue.Janitor).WithNotifier(n),
		Snapshots:        snapshots,
		Archives:         l,
	}
}
