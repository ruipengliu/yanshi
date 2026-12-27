// Package wiring 提供纯 L0 内核的对象图装配，不依赖任何 L2/L3 网关、扩展（internal/extensions/*）
// 或外部业务适配器，也不包含内置决策实现或控制台 UI。
// 外部业务通过 internal/kernel/target 注册执行目标（v2 Decider、Call PrepareURL 与硬安全上界），
// 由统一纯 L0 二进制 cmd/yanshi 对外提供服务。
package wiring

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact/pgartifact"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/consent/pgconsent"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/effect/pgeffect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/pglog"
	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/grant/pggrant"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex/pginputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction/pginteraction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle/pglifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream/pgmodelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/node/pgnode"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/notify/pgnotify"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/memoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/pgoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/presence/pgpresence"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation/pgrevocation"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox/pgsandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/session/pgsnapshot"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/summary/pgsummary"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/usage/pgusage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/pgqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// Stores 是纯 L0 内核所需的全部存储集合（不含向量记忆表与 pgvector 依赖）。
type Stores struct {
	pgPool       *pgxpool.Pool
	pgNotifier   *pg.Notifier
	memWatch     *memAuthorityWatch
	shards       *storeRouter
	shardLocator *atomic.Pointer[shard.AtomicLocator]
	memTx        *effect.MemTx
	memSummaries *summary.Mem
	// ExecutionTx 允许非 PostgreSQL 存储后端注入单会话执行事务。
	ExecutionTx service.ExecutionTransaction
	// AuthorityWatch 允许非 PostgreSQL 存储后端注入权威变更订阅工厂。
	AuthorityWatch   policy.AuthorityWatcher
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
	Waking           eventlog.WakingLog
	Dir              node.Directory
	Inbox            node.Inbox
	SandboxQueue     workqueue.Queue
	Ledger           sandbox.Ledger
	Activity         sandbox.Activity
	ArtifactMeta     artifact.MetaStore
	Index            lifecycle.Index
	Deletions        lifecycle.Deletions
	JanitorQueue     workqueue.Queue
	Grants           grant.Store
	Snapshots        session.Snapshots
	Usage            usage.Store
	Tiers            usage.TierStore
	Consents         consent.Store
	Presence         presence.Store
	Push             notify.Registry
}

// ShardCount 返回当前存储拓扑的活动分片数（单库或内存返回 1）。
func (s Stores) ShardCount() int {
	if s.shards != nil && len(s.shards.ids) > 0 {
		return len(s.shards.ids)
	}
	return 1
}

// Memory 返回纯 L0 内存存储集合，供单机开发与确定性测试使用。
func Memory(clk clock.Clock) Stores {
	watch := newMemAuthorityWatch()
	o := memoutbox.New()
	inputs := inputindex.NewMem()
	l, q := memlog.NewWithOutboxAndInputs(o, inputs), memqueue.New(clk)
	d := lifecycle.NewMemDeletionsWithOutbox(o)
	d.OnChange = func(sid, eu string) {
		watch.notifySession(sid)
		watch.notifyEndUser(eu)
	}
	effects, proposals, tx := effect.NewMemWithTx(clk, d)
	summaries := summary.NewMem(clk)
	dir, inbox := node.NewMemStores(clk)
	revMem := revocation.NewMem()
	revMem.OnChange = watch.notifyEndUser
	artMem := artifact.NewMemMeta()
	artMem.OnChange = watch.notifySession
	consentMem := consent.NewMem()
	consentMem.OnChange = watch.notifyEndUser
	return Stores{
		memWatch:         watch,
		ModelStreams:     modelstream.NewMem(clk),
		Revocations:      revocation.Protect(revMem, d),
		Budgets:          usage.ProtectBudgets(usage.NewMemBudgets(), d),
		memTx:            tx,
		memSummaries:     summaries,
		InputAcceptances: inputs,
		Interactions:     l.InteractionIndex(),
		Summaries:        summaries,
		Outbox:           o,
		Log:              l,
		Queue:            q,
		Waking:           l.Waking(q),
		Dir:              dir,
		Inbox:            inbox,
		SandboxQueue:     memqueue.New(clk),
		Ledger:           sandbox.NewMemLedger(),
		Activity:         sandbox.NewMemActivity(),
		ArtifactMeta:     artMem,
		Index:            lifecycle.NewMemIndex(),
		Deletions:        d,
		Effects:          effects,
		ProposalReceipts: proposals,
		JanitorQueue:     memqueue.New(clk),
		Grants:           grant.NewMemStore(),
		Snapshots:        session.NewMemSnapshotsWithDeletions(d),
		Usage:            usage.NewMem(),
		Tiers:            usage.NewMemTiers(),
		Consents:         consentMem,
		Presence:         presence.NewMem(),
		Push:             notify.NewMemRegistry(),
	}
}

// MemoryShard 返回绑定了分片定位器的内存存储集合，供多片模拟与路由测试使用。
func MemoryShard(clk clock.Clock, locator shard.Locator) Stores {
	s := Memory(clk)
	s.ArtifactMeta.(*artifact.MemMeta).Locator = &locator
	s.Index.(*lifecycle.MemIndex).Locator = &locator
	return s
}

// Postgres 返回纯 L0 PostgreSQL 存储集合（使用标准 PostgreSQL 表与 data_grants，无需 pgvector）。
func Postgres(pool *pgxpool.Pool, n *pg.Notifier, clk clock.Clock) Stores {
	return PostgresShard(pool, n, clk, shard.DefaultLocator(), 0)
}

// BindLocator 将分片存储内部定位器切换为 Sharded 维护的热重载路由表。
func (s Stores) BindLocator(loc *shard.AtomicLocator) {
	if loc != nil && s.shardLocator != nil {
		s.shardLocator.Store(loc)
	}
}

func PostgresShard(pool *pgxpool.Pool, n *pg.Notifier, clk clock.Clock, locator shard.Locator, id int) Stores {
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
	return Stores{
		pgPool:           pool,
		pgNotifier:       n,
		shardLocator:     loc,
		ModelStreams:     pgmodelstream.Store{Pool: pool, Notifier: n},
		Revocations:      revocation.Protect(pgrevocation.Store{Pool: pool, Notifier: n}, d),
		Budgets:          usage.ProtectBudgets(pgusage.Budgets{Pool: pool}, d),
		InputAcceptances: inputs,
		Interactions:     l.InteractionIndex(),
		Summaries:        pgsummary.Store{Pool: pool, Clock: clk},
		Outbox:           o,
		Log:              l,
		Queue:            q,
		Waking:           l.Waking(q),
		Dir:              pgnode.NewDirectory(pool, n, clk),
		Inbox:            pgnode.NewInbox(pool, n),
		SandboxQueue:     pgqueue.New(pool, clk, pgqueue.Sandboxes).WithNotifier(n),
		Ledger:           pgsandbox.Ledger{Pool: pool},
		Activity:         pgsandbox.Activity{Pool: pool},
		ArtifactMeta:     pgartifact.Meta{Pool: pool, Select: selectPool, Notifier: n},
		Index:            pglifecycle.Index{Pool: pool, Select: selectPool},
		Deletions:        d,
		Effects:          effects,
		ProposalReceipts: proposals,
		JanitorQueue:     pgqueue.New(pool, clk, pgqueue.Janitor).WithNotifier(n),
		Grants:           pggrant.New(pool),
		Snapshots:        pgsnapshot.Store{Pool: pool},
		Usage:            pgusage.Store{Pool: pool},
		Tiers:            pgusage.Tiers{Pool: pool},
		Consents:         pgconsent.Store{Pool: pool, Notifier: n},
		Presence:         pgpresence.Store{Pool: pool, Notifier: n},
		Push:             pgnotify.Registry{Pool: pool},
	}
}

// SessionData 登记纯 L0 内核除日志与索引外的全部 Session 数据存放点，供 Janitor 按序清除。
func SessionData(s Stores, workspaces sandbox.Workspaces, artifacts *artifact.Service) []lifecycle.Holder {
	holders := []lifecycle.Holder{
		{Name: "inbox", DeleteSessionForEndUser: s.Inbox.RemoveSession, DeleteSession: func(ctx context.Context, sid string) error {
			entry, err := s.Index.LookupSession(ctx, sid)
			if errors.Is(err, lifecycle.ErrNotFound) {
				return s.Inbox.RemoveSession(ctx, "", sid)
			}
			if err != nil {
				return err
			}
			return s.Inbox.RemoveSession(ctx, entry.EndUser, sid)
		}},
		{Name: "work_queue", DeleteSession: s.Queue.Remove},
		{Name: "model_streams", DeleteSession: s.ModelStreams.DeleteSession},
		{Name: "sandbox", DeleteSession: workspaces.DeleteSession},
		{Name: "sandbox_ledger", DeleteSession: func(_ context.Context, sid string) error { return s.Ledger.Forget(sid) }},
		{Name: "snapshots", DeleteSession: s.Snapshots.Delete},
		{Name: "outbox", DeleteSession: s.Outbox.DeleteSession},
		{Name: "proposal_receipts", DeleteSession: s.ProposalReceipts.DeleteSession},
		{Name: "effects", DeleteSession: s.Effects.DeleteSession},
		{Name: "input_acceptances", DeleteSession: s.InputAcceptances.DeleteSession},
		{Name: "interactions", DeleteSession: s.Interactions.DeleteSession},
		{Name: "summaries", DeleteSession: s.Summaries.DeleteSession},
		{Name: "presence", DeleteSession: s.Presence.DeleteSession},
		{Name: "artifacts", DeleteSession: artifacts.DeleteSession},
	}
	for _, h := range []struct {
		name  string
		store interface {
			DeleteSessionForEndUser(context.Context, string, string) error
		}
	}{{"revocations", s.Revocations}, {"budgets", s.Budgets}} {
		if h.store == nil {
			continue
		}
		holders = append(holders, lifecycle.Holder{
			Name: h.name, DeleteSessionForEndUser: h.store.DeleteSessionForEndUser,
			DeleteSession: func(ctx context.Context, sid string) error {
				entry, err := s.Index.LookupSession(ctx, sid)
				if errors.Is(err, lifecycle.ErrNotFound) {
					return nil
				}
				if err != nil {
					return err
				}
				return h.store.DeleteSessionForEndUser(ctx, entry.EndUser, sid)
			},
		})
	}
	return holders
}

func (s Stores) executionTx(base *session.Store) service.ExecutionTransaction {
	if s.ExecutionTx != nil {
		return s.ExecutionTx
	}
	if s.shards != nil {
		return s.shards.executionTx(base)
	}
	if s.Log == nil || s.Effects == nil || s.ProposalReceipts == nil || (s.pgPool == nil && s.memTx == nil) {
		return nil
	}
	return func(ctx context.Context, sid string, fn func(context.Context, service.ExecutionStores) error) error {
		store := *base
		store.Log, store.Waking, store.Deletions = s.Log, s.Waking, s.Deletions
		// 分片路由已选定，快照与日志使用同一个后端，事务内只读快照；若 base 显式关闭快照则保持关闭。
		if base.Snapshots != nil {
			store.Snapshots = s.Snapshots
		} else {
			store.Snapshots = nil
		}
		store.DisableSnapshotWrite = true
		store.Outbox, store.Interactions = nil, nil
		exec := service.ExecutionStores{Store: &store, Proposals: s.ProposalReceipts, Effects: s.Effects, Summaries: s.Summaries, Interactions: s.Interactions}
		if s.pgPool != nil {
			var committedGen uint64
			err := pg.BeginSessionTx(ctx, s.pgPool, sid, func(txCtx context.Context, _ pgx.Tx) error {
				if err := fn(txCtx, exec); err != nil {
					return err
				}
				state := pg.SessionState(txCtx, s.pgPool)
				if _, ok := s.Deletions.(pglifecycle.Deletions); ok && state != nil &&
					state.TombstoneCleanAtMarkGen != 0 && state.TombstoneCleanAtMarkGen == pglifecycle.SnapshotMarkGen() {
					committedGen = state.TombstoneCleanAtMarkGen
					return nil
				}
				return checkTombstone(txCtx, s.Deletions, sid)
			})
			if err == nil && committedGen != 0 && committedGen == pglifecycle.SnapshotMarkGen() {
				service.MarkExecutionTombstoneClean(ctx, committedGen)
			}
			return err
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
				if err := checkTombstone(txCtx, s.Deletions, sid); err != nil {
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

func checkTombstone(ctx context.Context, d lifecycle.Deletions, sid string) error {
	if d == nil {
		return nil
	}
	gone, err := lifecycle.Deleted(ctx, d, sid)
	if gone {
		return effect.ErrDeleted
	}
	return err
}

type memExecutionAppend struct {
	sid    string
	commit func() error
}

func (a *memExecutionAppend) stage(sid string, seq uint64, events int, write func() error) (uint64, error) {
	if sid != a.sid || a.commit != nil {
		return 0, fmt.Errorf("%w: memory execution transaction requires a single append to its session", effect.ErrInvalid)
	}
	if events < 0 {
		return 0, fmt.Errorf("%w: negative event count", effect.ErrInvalid)
	}
	a.commit = write
	return seq + uint64(events), nil
}

type memExecutionLog struct {
	eventlog.Log
	pending *memExecutionAppend
}

func (l memExecutionLog) Append(ctx context.Context, sid string, seq uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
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

func (w memExecutionWaking) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	return w.pending.stage(sid, seq, len(events), func() error {
		_, err := w.WakingLog.AppendAndEnqueue(ctx, sid, seq, wake, envelopes, events...)
		return err
	})
}
