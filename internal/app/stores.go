// Package app 是装配：一整套存储实现由这里构造，serve、模拟测试、评测与 e2e 测试都经它取得存储
// （延展性评审 §9.1）。新增一种存储实现（如 ADR-0028 的分片层）只改这里与存储包本身。
package app

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v1 "yanshi/gen/yanshi/v1"
	l1memory "yanshi/internal/agent/memory"
	"yanshi/internal/artifact"
	"yanshi/internal/artifact/pgartifact"
	"yanshi/internal/clock"
	"yanshi/internal/consent"
	"yanshi/internal/consent/pgconsent"
	"yanshi/internal/effect"
	"yanshi/internal/effect/pgeffect"
	"yanshi/internal/eventlog"
	"yanshi/internal/eventlog/memlog"
	"yanshi/internal/eventlog/pglog"
	"yanshi/internal/inputindex"
	"yanshi/internal/inputindex/pginputindex"
	"yanshi/internal/interaction"
	"yanshi/internal/interaction/pginteraction"
	"yanshi/internal/lifecycle"
	"yanshi/internal/lifecycle/pglifecycle"
	"yanshi/internal/memory"
	"yanshi/internal/memory/pgmemory"
	"yanshi/internal/modelgw/modelstream"
	"yanshi/internal/modelgw/modelstream/pgmodelstream"
	"yanshi/internal/node"
	"yanshi/internal/node/pgnode"
	"yanshi/internal/notify"
	"yanshi/internal/notify/pgnotify"
	"yanshi/internal/outbox"
	"yanshi/internal/outbox/memoutbox"
	"yanshi/internal/outbox/pgoutbox"
	"yanshi/internal/pg"
	"yanshi/internal/presence"
	"yanshi/internal/presence/pgpresence"
	"yanshi/internal/revocation"
	"yanshi/internal/revocation/pgrevocation"
	"yanshi/internal/sandbox"
	"yanshi/internal/sandbox/pgsandbox"
	"yanshi/internal/service"
	"yanshi/internal/session"
	"yanshi/internal/session/pgsnapshot"
	"yanshi/internal/shard"
	"yanshi/internal/summary"
	"yanshi/internal/summary/pgsummary"
	"yanshi/internal/usage"
	"yanshi/internal/usage/pgusage"
	"yanshi/internal/workqueue"
	"yanshi/internal/workqueue/memqueue"
	"yanshi/internal/workqueue/pgqueue"
)

// Stores 是一套存储实现。同一套中的各存储必须落在同一个存储系统上：Waking 是 Log 与 Queue 的原子组合。
type Stores struct {
	pgPool           *pgxpool.Pool
	memTx            *effect.MemTx
	memSummaries     *summary.Mem
	shards           *storeRouter
	Outbox           outbox.Store
	Effects          effect.Effects
	ProposalReceipts effect.ProposalReceipts
	InputAcceptances inputindex.Store
	Interactions     interaction.Store
	Summaries        summary.Store
	Revocations      revocation.Store
	Budgets          usage.BudgetStore
	ModelStreams     modelstream.Store
	Log              eventlog.Log
	Queue            workqueue.Queue
	// Waking 是 Log 与 Queue 的原子组合（session.Store.CommitAndWake）。
	Waking eventlog.WakingLog
	Dir    node.Directory
	Inbox  node.Inbox
	// 沙箱控制器的队列与共享状态
	SandboxQueue workqueue.Queue
	Ledger       sandbox.Ledger
	Activity     sandbox.Activity
	ArtifactMeta artifact.MetaStore
	// Session 生命周期：索引、删除记录与清理队列
	Index        lifecycle.Index
	Deletions    lifecycle.Deletions
	JanitorQueue workqueue.Queue
	Memories     memory.Store
	Grants       memory.Grants
	// 投影快照
	Snapshots session.Snapshots
	Usage     usage.Store
	Tiers     usage.TierStore
	// Consents 是 EndUser 的单独同意（ADR-0022 修订）。
	Consents consent.Store
	Presence presence.Store
	Push     notify.Registry
}

// Memory 返回进程内存储：单进程开发、模拟测试与评测。
func Memory(clk clock.Clock) Stores {
	o := memoutbox.New()
	inputs := inputindex.NewMem()
	l, q := memlog.NewWithOutboxAndInputs(o, inputs), memqueue.New(clk)
	d := lifecycle.NewMemDeletionsWithOutbox(o)
	effects, proposals, tx := effect.NewMemWithTx(clk, d)
	summaries := summary.NewMem(clk)
	dir, inbox := node.NewMemStores(clk)
	return Stores{
		ModelStreams: modelstream.NewMem(clk),
		Revocations:  revocation.Protect(revocation.NewMem(), d), Budgets: usage.ProtectBudgets(usage.NewMemBudgets(), d),
		memTx: tx, memSummaries: summaries, InputAcceptances: inputs, Interactions: l.InteractionIndex(), Summaries: summaries, Outbox: o, Log: l, Queue: q, Waking: l.Waking(q), Dir: dir, Inbox: inbox,
		SandboxQueue: memqueue.New(clk), Ledger: sandbox.NewMemLedger(), Activity: sandbox.NewMemActivity(),
		ArtifactMeta: artifact.NewMemMeta(), Index: lifecycle.NewMemIndex(), Deletions: d, Effects: effects, ProposalReceipts: proposals,
		JanitorQueue: memqueue.New(clk), Memories: l1memory.NewMemStore(), Grants: memory.NewMemGrants(),
		Snapshots: session.NewMemSnapshots(), Usage: usage.NewMem(), Tiers: usage.NewMemTiers(), Consents: consent.NewMem(), Presence: presence.NewMem(), Push: notify.NewMemRegistry(),
	}
}

func (s Stores) executionTx(base *session.Store) service.ExecutionTransaction {
	if s.shards != nil {
		return s.shards.executionTx(base)
	}
	if s.Log == nil || s.Effects == nil || s.ProposalReceipts == nil || (s.pgPool == nil && s.memTx == nil) {
		return nil
	}
	return func(ctx context.Context, sid string, fn func(context.Context, service.ExecutionStores) error) error {
		store := *base
		store.Log, store.Waking, store.Deletions = s.Log, s.Waking, s.Deletions
		// 投影缓存与写后删除复查由事务外路径负责。
		store.Snapshots, store.Outbox, store.Interactions = nil, nil, nil
		exec := service.ExecutionStores{Store: &store, Proposals: s.ProposalReceipts, Effects: s.Effects, Summaries: s.Summaries, Interactions: s.Interactions}
		if s.pgPool != nil {
			if err := pg.CheckPool(ctx, nil); err != nil {
				return err
			}
			return pgx.BeginTxFunc(ctx, s.pgPool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
				// 首次读取回执前串行化同一 Session 的执行提交，确保并发重试能读到原回执。
				if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "execution:"+sid); err != nil {
					return err
				}
				txCtx := pgeffect.WithTx(ctx, s.pgPool, tx)
				if err := fn(txCtx, exec); err != nil {
					return err
				}
				return checkExecutionTombstone(txCtx, s.Deletions, sid)
			})
		}
		return s.memTx.Run(ctx, sid, func(txCtx context.Context) error {
			commit := func(txCtx context.Context) error {
				pending := &memExecutionAppend{sid: sid}
				store.Log = memExecutionLog{store.Log, pending}
				if store.Waking != nil {
					store.Waking = memExecutionWaking{store.Waking, pending}
				}
				if err := fn(txCtx, exec); err != nil {
					return err
				}
				if err := checkExecutionTombstone(txCtx, s.Deletions, sid); err != nil {
					return err
				}
				if pending.commit != nil {
					return pending.commit()
				}
				return nil
			}
			if s.memSummaries != nil {
				return s.memSummaries.Run(txCtx, sid, commit)
			}
			return commit(txCtx)
		})
	}
}

func checkExecutionTombstone(ctx context.Context, d lifecycle.Deletions, sid string) error {
	if d == nil {
		return nil
	}
	gone, err := lifecycle.Deleted(ctx, d, sid)
	if gone {
		return effect.ErrDeleted
	}
	return err
}

// 内存事务在回调成功后才用原子追加发布事件、信封与唤醒，保证发布后再无可失败步骤。
type memExecutionAppend struct {
	sid    string
	commit func() error
}

func (a *memExecutionAppend) stage(sid string, seq uint64, events int, write func() error) (uint64, error) {
	if sid != a.sid || a.commit != nil {
		return 0, fmt.Errorf("%w: memory execution transaction requires a single append to its session", effect.ErrInvalid)
	}
	a.commit = write
	return seq + uint64(events), nil
}

type memExecutionLog struct {
	eventlog.Log
	pending *memExecutionAppend
}

func (l memExecutionLog) Append(ctx context.Context, sid string, seq uint64, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	return l.pending.stage(sid, seq, len(events), func() error {
		_, err := l.Log.Append(ctx, sid, seq, envelopes, events...)
		return err
	})
}

func (l memExecutionLog) Delete(context.Context, string) error {
	return fmt.Errorf("%w: cannot delete the log inside a memory execution transaction", effect.ErrInvalid)
}

type memExecutionWaking struct {
	eventlog.WakingLog
	pending *memExecutionAppend
}

func (w memExecutionWaking) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, class workqueue.Class, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	return w.pending.stage(sid, seq, len(events), func() error {
		_, err := w.WakingLog.AppendAndEnqueue(ctx, sid, seq, class, envelopes, events...)
		return err
	})
}

// trackedExecutionWake 在分片模拟中标记待记入全局队列顺序的唤醒。
type trackedExecutionWake struct {
	eventlog.WakingLog
	woke *bool
}

func (w trackedExecutionWake) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, class workqueue.Class, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	head, err := w.WakingLog.AppendAndEnqueue(ctx, sid, seq, class, envelopes, events...)
	if err == nil {
		*w.woke = true
	}
	return head, err
}

// Postgres 返回 PostgreSQL 上的存储；n 是该库的通知监听（须在运行）。多个进程共享同一套即构成分布式部署。
func Postgres(pool *pgxpool.Pool, n *pg.Notifier, clk clock.Clock) Stores {
	return PostgresShard(pool, n, clk, shard.DefaultLocator(), 0)
}

// PostgresShard 的选择器只断言本库归属，真正的路由由 Sharded 完成。
func PostgresShard(pool *pgxpool.Pool, n *pg.Notifier, clk clock.Clock, locator shard.Locator, id int) Stores {
	selectPool := ShardPoolSelector(pool, locator, id)
	o := pgoutbox.Store{Pool: pool, Notifier: n, Shard: id}
	inputs := pginputindex.Store{Pool: pool}
	l, q := pglog.New(pool, n).WithInputIndex(inputs).WithInteractionIndex(pginteraction.Store{Pool: pool}), pgqueue.New(pool, clk, pgqueue.Sessions).WithNotifier(n)
	d := pglifecycle.Deletions{Pool: pool, Notifier: n}
	effects, proposals := pgeffect.New(pool, clk, d)
	return Stores{
		ModelStreams: pgmodelstream.Store{Pool: pool, Notifier: n},
		Revocations:  revocation.Protect(pgrevocation.Store{Pool: pool}, d), Budgets: usage.ProtectBudgets(pgusage.Budgets{Pool: pool}, d),
		pgPool: pool, InputAcceptances: inputs, Interactions: l.InteractionIndex(), Summaries: pgsummary.Store{Pool: pool, Clock: clk}, Outbox: o, Log: l, Queue: q, Waking: l.Waking(q), Dir: pgnode.NewDirectory(pool, n, clk), Inbox: pgnode.NewInbox(pool, n),
		SandboxQueue: pgqueue.New(pool, clk, pgqueue.Sandboxes).WithNotifier(n), Ledger: pgsandbox.Ledger{Pool: pool},
		Activity: pgsandbox.Activity{Pool: pool}, ArtifactMeta: pgartifact.Meta{Pool: pool, Select: selectPool},
		Index: pglifecycle.Index{Pool: pool, Select: selectPool}, Deletions: d, Effects: effects, ProposalReceipts: proposals,
		JanitorQueue: pgqueue.New(pool, clk, pgqueue.Janitor).WithNotifier(n), Memories: pgmemory.Store{Pool: pool}, Grants: pgmemory.Grants{Pool: pool},
		Snapshots: pgsnapshot.Store{Pool: pool}, Usage: pgusage.Store{Pool: pool}, Presence: pgpresence.Store{Pool: pool, Notifier: n},
		Push: pgnotify.Registry{Pool: pool}, Tiers: pgusage.Tiers{Pool: pool}, Consents: pgconsent.Store{Pool: pool},
	}
}

// MemoryShard 与 PostgresShard 使用同一定位配置，兼容碰撞不能被内存默认定位器二次拒绝。
func MemoryShard(clk clock.Clock, locator shard.Locator) Stores {
	s := Memory(clk)
	s.ArtifactMeta.(*artifact.MemMeta).Locator = &locator
	s.Index.(*lifecycle.MemIndex).Locator = &locator
	return s
}
