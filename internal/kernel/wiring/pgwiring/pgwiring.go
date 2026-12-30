// Package pgwiring assembles PostgreSQL-backed wiring.Stores without coupling
// internal/kernel/wiring itself to PostgreSQL or pgxpool.
package pgwiring

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact/pgartifact"
	"github.com/ruipengliu/yanshi/internal/kernel/consent/pgconsent"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/grant/pggrant"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream/pgmodelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/node/pgnode"
	"github.com/ruipengliu/yanshi/internal/kernel/notify/pgnotify"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/presence/pgpresence"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation/pgrevocation"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/pgsandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/summary/pgsummary"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/usage/pgusage"
	"github.com/ruipengliu/yanshi/internal/kernel/wiring"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// SinglePoolSelector 只装配库 0，保留单库与定位测试入口。
// 非零分片有界失败，不能偷偷查询本地库或遍历其他库。
func SinglePoolSelector(pool *pgxpool.Pool, locator shard.Locator) pg.PoolSelector {
	return ShardPoolSelector(pool, locator, 0)
}

// ShardPoolSelector 不选第二个库：防止裸 ID 路径绕过装配层或误入其他分片。
func ShardPoolSelector(pool *pgxpool.Pool, locator shard.Locator, own int) pg.PoolSelector {
	return func(target shard.Target) (*pgxpool.Pool, error) {
		id, err := locator.Locate(target)
		if err != nil {
			return nil, err
		}
		if id != own {
			return nil, fmt.Errorf("app: shard %d is not assembled", id)
		}
		return pool, nil
	}
}

// Postgres 返回纯 L0 PostgreSQL 存储集合（使用标准 PostgreSQL 表与 data_grants，无需 pgvector）。
func Postgres(pool *pgxpool.Pool, n *pg.Notifier, clk clock.Clock) wiring.Stores {
	return PostgresShard(pool, n, clk, shard.DefaultLocator(), 0)
}

// PostgresShard 返回绑定分片定位器与 PG 会话事务管理器的单分片 PostgreSQL 存储集合。
func PostgresShard(pool *pgxpool.Pool, n *pg.Notifier, clk clock.Clock, locator shard.Locator, id int) wiring.Stores {
	loc := new(atomic.Pointer[shard.AtomicLocator])
	if len(locator.Shards()) > 0 {
		loc.Store(shard.NewAtomicLocator(locator, locator.Shards()))
	}
	selectPool := func(tgt shard.Target) (*pgxpool.Pool, error) {
		cur := locator
		if shared := loc.Load(); shared != nil {
			cur = shared.Load()
		}
		got, err := cur.Locate(tgt)
		if err != nil {
			return nil, err
		}
		if got != id {
			return nil, fmt.Errorf("kernel: shard %d does not own target (%d)", id, got)
		}
		return pool, nil
	}
	o := pgoutbox.Store{Pool: pool, Notifier: n, Shard: id}
	inputs := pginputindex.Store{Pool: pool}
	l := pglog.New(pool, n).WithInputIndex(inputs).WithInteractionIndex(pginteraction.Store{Pool: pool})
	q := pgqueue.New(pool, clk, pgqueue.Sessions).WithNotifier(n)
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}
	effects, proposals := pgeffect.New(pool, clk, d)
	summaries := pgsummary.Store{Pool: pool, Clock: clk}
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
				Summaries:    summaries,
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
		EventBus: pg.NewEventBus(n),
		CheckShard: func(ctx context.Context) error {
			return pg.CheckPool(ctx, pool)
		},
		IsUnavailable: pg.IsUnavailable,
		OnBindLocator: func(shared *shard.AtomicLocator) {
			if shared != nil {
				loc.Store(shared)
			}
		},
		ExecutionTxFactory: execTxFactory,
		ModelStreams:       pgmodelstream.Store{Pool: pool, Notifier: n},
		Revocations:        revocation.Protect(pgrevocation.Store{Pool: pool, Notifier: n}, d),
		Budgets:            usage.ProtectBudgets(pgusage.Budgets{Pool: pool}, d),
		InputAcceptances:   inputs,
		Interactions:       interactions,
		Summaries:          summaries,
		Outbox:             o,
		Log:                l,
		Queue:              q,
		Waking:             waking,
		Dir:                pgnode.NewDirectory(pool, n, clk),
		Inbox:              pgnode.NewInbox(pool, n),
		SandboxQueue:       pgqueue.New(pool, clk, pgqueue.Sandboxes).WithNotifier(n),
		Ledger:             pgsandbox.Ledger{Pool: pool},
		Activity:           pgsandbox.Activity{Pool: pool},
		ArtifactMeta:       pgartifact.Meta{Pool: pool, Select: selectPool, Notifier: n},
		Index:              pglifecycle.Index{Pool: pool, Select: selectPool},
		Deletions:          d,
		Effects:            effects,
		ProposalReceipts:   proposals,
		JanitorQueue:       pgqueue.New(pool, clk, pgqueue.Janitor).WithNotifier(n),
		Grants:             &pggrant.Store{Pool: pool, Notifier: n},
		Snapshots:          snapshots,
		Usage:              pgusage.Store{Pool: pool},
		Tiers:              pgusage.Tiers{Pool: pool},
		Consents:           pgconsent.Store{Pool: pool, Notifier: n},
		Presence:           pgpresence.Store{Pool: pool, Notifier: n},
		Push:               pgnotify.Registry{Pool: pool},
	}
}
