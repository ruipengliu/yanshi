package wiring

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

// ShardOptions 统一约束分片调用；零值使用生产默认预算。
// DeterministicQueues 只用于单线程模拟，按单库的规则合并工作队列和到期核对队列。
type ShardOptions struct {
	ClaimTimeout time.Duration
	Fanout       FanoutOptions
	// UsageCacheTTL 小于零只供一致性套件核对精确存储语义。
	UsageCacheTTL time.Duration
	Now           func() time.Time
	// Available 的健康门禁失败显式返回 shard.ErrUnavailable；其他错误保留原错误链。
	Available           func(context.Context, int) error
	DeterministicQueues bool
}

type storeRouter struct {
	scanMu        sync.Mutex
	positions     map[string]*scanPosition
	fanout        FanoutOptions
	deterministic bool
	available     func(context.Context, int) error
	isUnavailable []func(error) bool
	usageCache    *spentCache
	activityNext  int
	effectNext    int
	budgetNext    int
	locator       *shard.AtomicLocator
	ids           []int
	stores        map[int]*Stores
	sessionQueue  *routedQueue
}

// Sharded 组合完整的单库存储，不拆开单库内的事务对象图。
// ctx 控制合并通知的生命周期；调用方须在关闭底层存储之前取消它。
func Sharded(ctx context.Context, locator shard.Locator, parts map[int]Stores, opts ShardOptions) (Stores, error) {
	ids := locator.Shards()
	if len(ids) == 0 || len(ids) != len(parts) {
		return Stores{}, fmt.Errorf("app: shard stores do not match locator")
	}
	r := &storeRouter{locator: shard.NewAtomicLocator(locator, ids), ids: ids, stores: make(map[int]*Stores, len(parts)),
		positions: map[string]*scanPosition{}, fanout: opts.Fanout.defaults(), deterministic: opts.DeterministicQueues,
		available: opts.Available, usageCache: newSpentCache(opts)}
	for _, id := range ids {
		s, ok := parts[id]
		if !ok || s.Log == nil || s.Queue == nil || s.Waking == nil || s.Outbox == nil || s.Deletions == nil {
			return Stores{}, fmt.Errorf("app: shard %d is incomplete", id)
		}
		for _, component := range []any{s.Dir, s.Inbox, s.SandboxQueue, s.Ledger, s.Activity, s.ArtifactMeta, s.Index, s.JanitorQueue, s.Grants, s.Snapshots, s.Usage, s.Tiers, s.Consents, s.Presence, s.Push, s.Effects, s.ProposalReceipts, s.InputAcceptances, s.Interactions, s.Summaries, s.Revocations, s.Budgets, s.ModelStreams} {
			if component == nil {
				return Stores{}, fmt.Errorf("app: shard %d has missing stores", id)
			}
		}
		if _, ok := s.Deletions.(lifecycle.Watcher); !ok {
			return Stores{}, fmt.Errorf("app: shard %d lacks deletion watcher", id)
		}
		if _, ok := s.Deletions.(lifecycle.RequestProgress); !ok {
			return Stores{}, fmt.Errorf("app: shard %d lacks deletion progress", id)
		}
		for _, q := range []workqueue.Queue{s.Queue, s.SandboxQueue, s.JanitorQueue} {
			if _, ok := q.(workqueue.Deferrer); !ok {
				return Stores{}, fmt.Errorf("app: shard %d lacks queue deferrer", id)
			}
			if _, ok := q.(workqueue.Stats); !ok {
				return Stores{}, fmt.Errorf("app: shard %d lacks queue stats", id)
			}
			if _, ok := q.(workqueue.Inspector); !ok {
				return Stores{}, fmt.Errorf("app: shard %d lacks queue inspector", id)
			}
			if opts.DeterministicQueues {
				if _, ok := q.(workqueue.Peeker); !ok {
					return Stores{}, fmt.Errorf("app: shard %d lacks simulation peek", id)
				}
			}
		}
		if binder, ok := s.Outbox.(interface{ BindShard(int) }); ok {
			binder.BindShard(id)
		}
		if s.IsUnavailable != nil {
			r.isUnavailable = append(r.isUnavailable, s.IsUnavailable)
		}
		s.BindLocator(r.locator)
		// 存储装配只复制一次。后续仅在路由器内部共享这份只读的接口集合。
		r.stores[id] = &s
	}
	if opts.ClaimTimeout <= 0 {
		opts.ClaimTimeout = time.Second
	}
	q := newRoutedQueue(ctx, r, func(s *Stores) workqueue.Queue { return s.Queue }, false, opts)
	r.sessionQueue = q
	return Stores{
		Log: routedLog{r}, Waking: routedWakingWithQueue{r: r, queue: q}, Queue: q,
		SandboxQueue: newRoutedQueue(ctx, r, func(s *Stores) workqueue.Queue { return s.SandboxQueue }, true, opts),
		JanitorQueue: newRoutedQueue(ctx, r, func(s *Stores) workqueue.Queue { return s.JanitorQueue }, false, opts),
		Outbox:       routedOutbox{r}, Effects: routedEffects{r}, ProposalReceipts: routedProposalReceipts{r},
		InputAcceptances: routedInputAcceptances{r}, Interactions: routedInteractions{r}, Summaries: routedSummaries{r}, Dir: routedDir{r}, Inbox: routedInbox{r}, Ledger: routedLedger{r},
		Activity: routedActivity{r}, ArtifactMeta: routedArtifactMeta{r}, Index: routedIndex{r},
		Deletions: routedDeletions{r},
		// 账本写入路由到裸后端，墓碑复查在此跨分片按各自的键路由。
		Revocations: revocation.Protect(routedRevocations{r}, routedDeletions{r}),
		Budgets:     usage.ProtectBudgets(routedBudgets{r}, routedDeletions{r}),
		Grants:      routedGrants{r},
		Snapshots:   routedSnapshots{r}, Usage: routedUsage{r}, Tiers: routedTiers{r}, Consents: routedConsents{r},
		ModelStreams: routedModelStreams{r}, Presence: routedPresence{r}, Push: routedPush{r}, shards: r,
	}, nil
}

// SwapLocator 在不中断连接池的前提下原子切换分片路由表（在线迁槽热重载）。
func (s Stores) SwapLocator(next shard.Locator) error {
	if s.shards == nil {
		return fmt.Errorf("app: cannot swap locator on non-sharded stores")
	}
	return s.shards.locator.Swap(next)
}

// Locator 返回当前生效的不可变路由表快照。
func (s Stores) Locator() shard.Locator {
	if s.shards == nil {
		return shard.DefaultLocator()
	}
	return s.shards.locator.Load()
}

func (r *storeRouter) pick(ctx context.Context, kind shard.Kind, key string) (*Stores, error) {
	id, err := r.locator.Load().Locate(shard.Target{Kind: kind, Key: key})
	if err != nil {
		return nil, err
	}
	return r.at(ctx, id)
}

func (r *storeRouter) executionTx(base *session.Store) service.ExecutionTransaction {
	return func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
		sid := scope.SessionID
		part, err := r.pick(ctx, shard.SessionData, sid)
		if err != nil {
			return err
		}
		if scope.EndUser == "" {
			// 归属库可能与会话库分离，先从创建事件定位，事务内再用实际投影比对。
			scope, err = service.SessionScope(ctx, part.Log, sid)
			if err != nil {
				return err
			}
		}
		local, blocked, err := r.localScope(ctx, part, scope)
		if err != nil {
			return err
		}
		if blocked {
			return session.ErrGone
		}
		tx := part.executionTx(base)
		if tx == nil {
			return service.ErrExecutionConfiguration
		}
		woke := false
		err = tx(ctx, local, func(ctx context.Context, stores service.ExecutionStores) error {
			if scope.EndUser != "" && local.EndUser == "" {
				stores.CoversRemoteOwner = func(d lifecycle.Deletions, checked lifecycle.Scope) bool {
					x, ok := d.(routedDeletions)
					return ok && x.r == r && scope == checked
				}
			}
			if stores.DeletionGuard != nil && stores.DeletionGuard.CoversDeletions(part.Deletions) {
				stores.DeletionGuard = routedLog{r}
			}
			if r.deterministic && stores.Store.Waking != nil {
				stores.Store.Waking = trackedExecutionWake{stores.Store.Waking, &woke}
			}
			return fn(ctx, stores)
		})
		if err == nil && woke {
			r.sessionQueue.remember(sid, false)
		}
		return err
	}
}

func (r *storeRouter) at(ctx context.Context, id int) (*Stores, error) {
	s, ok := r.stores[id]
	if !ok {
		return nil, fmt.Errorf("app: shard %d is not assembled", id)
	}
	if s.CheckShard != nil {
		if err := s.CheckShard(ctx); err != nil {
			return nil, err
		}
	}
	if r.available != nil {
		if err := r.available(ctx, id); err != nil {
			return nil, r.shardFailure(id, err)
		}
	}
	return s, nil
}

// Shards 供删除不变量逐个检查实际存储，避免只检查路由命中的正确副本而漏掉错库残留。
func (s Stores) Shards() []Stores {
	if s.shards == nil {
		return []Stores{s}
	}
	out := make([]Stores, 0, len(s.shards.ids))
	for _, id := range s.shards.ids {
		out = append(out, *s.shards.stores[id])
	}
	return out
}

func sortedLimit(ids []string, limit int) []string {
	sort.Strings(ids)
	if limit >= 0 && len(ids) > limit {
		ids = ids[:limit]
	}
	return ids
}

// ClaimDueReconciles 轮换起始分片，满批时也不会持续饿死其他分片。
func (x routedEffects) ClaimDueReconciles(ctx context.Context, lease time.Duration, limit int) ([]effect.Effect, error) {
	if limit <= 0 || lease < time.Microsecond {
		return nil, effect.ErrInvalid
	}
	if x.r.deterministic {
		return x.claimOrdered(ctx, lease, limit)
	}
	return claimAcrossShards(ctx, x.r, &x.r.effectNext, limit, func(ctx context.Context, s *Stores, n int) ([]effect.Effect, error) {
		return s.Effects.ClaimDueReconciles(ctx, lease, n)
	})
}

// 单线程模拟先比较各库队首，再只认领最早的一条。删除复查过滤的记录也占用一次
// 认领额度，否则多库会比单库提前处理下一条。生产继续分片轮转，不增加只读查询。
func (x routedEffects) claimOrdered(ctx context.Context, lease time.Duration, limit int) ([]effect.Effect, error) {
	var rows []effect.Effect
	for range limit {
		var best effect.ReconcileOrder
		var selected effect.Effects
		for _, id := range x.r.ids {
			part, err := x.r.at(ctx, id)
			if err != nil {
				return rows, err
			}
			p, ok := part.Effects.(effect.ReconcilePeeker)
			if !ok {
				return rows, fmt.Errorf("app: shard %d lacks effect simulation peek", id)
			}
			next, err := p.PeekDueReconcile(ctx)
			if errors.Is(err, effect.ErrNotFound) {
				continue
			}
			if err != nil {
				return rows, err
			}
			if selected == nil || next.Compare(best) < 0 {
				selected, best = part.Effects, next
			}
		}
		if selected == nil {
			break
		}
		batch, err := selected.ClaimDueReconciles(ctx, lease, 1)
		rows = append(rows, batch...)
		if err != nil {
			return rows, err
		}
	}
	return rows, nil
}

func (x routedBudgets) ClaimBudgetChecks(ctx context.Context, now time.Time, limit int) ([]usage.BudgetReservation, error) {
	if limit <= 0 {
		return nil, usage.ErrBudgetConflict
	}
	return claimAcrossShards(ctx, x.r, &x.r.budgetNext, limit, func(ctx context.Context, s *Stores, n int) ([]usage.BudgetReservation, error) {
		return s.Budgets.ClaimBudgetChecks(ctx, now, n)
	})
}

func claimAcrossShards[T any](ctx context.Context, r *storeRouter, next *int, limit int, claim func(context.Context, *Stores, int) ([]T, error)) ([]T, error) {
	r.scanMu.Lock()
	start := *next
	*next = (start + 1) % len(r.ids)
	r.scanMu.Unlock()

	batchCtx, stop := context.WithTimeout(ctx, r.fanout.Budget)
	defer stop()
	var rows []T
	var errs []error
	for offset := range r.ids {
		id := r.ids[(start+offset)%len(r.ids)]
		attempt, cancel := r.attempt(batchCtx)
		s, err := r.at(attempt, id)
		if err == nil {
			var claimed []T
			claimed, err = claim(attempt, s, limit-len(rows))
			rows = append(rows, claimed...)
		}
		cancel()
		if err != nil {
			errs = append(errs, r.shardFailure(id, err))
		}
		if len(rows) == limit || batchCtx.Err() != nil {
			break
		}
	}
	return rows, errors.Join(errs...)
}

func (x routedEffects) ReconcileStats(ctx context.Context) (effect.ReconcileStats, error) {
	var total effect.ReconcileStats
	for _, id := range x.r.ids {
		s, err := x.r.at(ctx, id)
		if err != nil {
			return total, err
		}
		stats, err := s.Effects.ReconcileStats(ctx)
		if err != nil {
			return total, err
		}
		total.Pending += stats.Pending
		total.Unknown += stats.Unknown
		if !stats.Oldest.IsZero() && (total.Oldest.IsZero() || stats.Oldest.Before(total.Oldest)) {
			total.Oldest = stats.Oldest
		}
	}
	return total, nil
}

// trackedExecutionWake 在分片模拟中标记待记入全局队列顺序的唤醒。
type trackedExecutionWake struct {
	eventlog.WakingLog
	woke *bool
}

func (w trackedExecutionWake) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, seq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	head, err := w.WakingLog.AppendAndEnqueue(ctx, scope, seq, wake, envelopes, events...)
	if err == nil {
		*w.woke = true
	}
	return head, err
}
