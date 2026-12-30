// Package wiring 提供纯 L0 内核的对象图装配，不依赖任何 L2/L3 网关、扩展（internal/extensions/*）、
// PostgreSQL 驱动或外部业务适配器，也不包含内置决策实现或控制台 UI。
// 外部业务通过 internal/kernel/target 注册执行目标（v2 Decider、Call PrepareURL 与硬安全上界），
// 由统一纯 L0 二进制 cmd/yanshi 对外提供服务。
package wiring

import (
	"context"
	"errors"
	"fmt"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/grant"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/modelgw/modelstream"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/notify"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/memoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/sandbox"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
	"github.com/ruipengliu/yanshi/spi/eventbus"
)

// Stores 是纯 L0 内核所需的全部存储集合（与具体数据库实现解耦）。
type Stores struct {
	shards *storeRouter

	// EventBus 提供控制面变更通知（替代原私有 pgNotifier 与 memAuthorityWatch）。
	EventBus eventbus.Bus
	// WatchSessionEvents 允许存储后端提供自定义的会话事件流变更监听（默认回退到 EventBus）。
	WatchSessionEvents func(ctx context.Context, sid string, throughSeq uint64) policy.AuthorityWatch
	// CheckShard 在分片路由命中本分片前执行上下文事务与连接池检查（替代硬编码 pg.CheckPool / memTx.CheckStore）。
	CheckShard func(ctx context.Context) error
	// IsUnavailable 识别后端特定的瞬态失联/围栏错误，确保脱敏且不掩盖业务错误。
	IsUnavailable func(error) bool
	// OnBindLocator 在 Sharded 热重载分片定位器时同步绑定到各单分片存储内部。
	OnBindLocator func(*shard.AtomicLocator)

	// ExecutionTx 允许存储后端直接注入单会话执行事务。
	ExecutionTx service.ExecutionTransaction
	// ExecutionTxFactory 允许存储后端按 session.Store 构造绑定事务视图的单会话执行事务。
	ExecutionTxFactory func(base *session.Store) service.ExecutionTransaction
	// AuthorityWatch 允许存储后端覆盖默认的权威变更订阅工厂。
	AuthorityWatch policy.AuthorityWatcher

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

// BindLocator 将分片存储内部定位器切换为 Sharded 维护的热重载路由表。
func (s Stores) BindLocator(loc *shard.AtomicLocator) {
	if loc != nil && s.OnBindLocator != nil {
		s.OnBindLocator(loc)
	}
}

// Memory 返回纯 L0 内存存储集合，供单机开发与确定性测试使用。
func Memory(clk clock.Clock) Stores {
	bus := eventbus.NewMemBus()
	o := memoutbox.New()
	inputs := inputindex.NewMem()
	d := lifecycle.NewMemDeletionsWithOutbox(o)
	l, q := memlog.NewWithStores(d, inputs), memqueue.New(clk)
	d.OnChange = func(sid, eu string) {
		if sid != "" {
			bus.Notify(eventbus.TopicDeletions, sid)
			bus.Notify(eventbus.TopicAuthority, "ses:"+sid)
		}
		if eu != "" {
			bus.Notify(eventbus.TopicAuthority, "eu:"+eu)
		}
	}
	effects, proposals, tx := effect.NewMemWithTx(clk, d)
	summaries := summary.NewMem(clk)
	dir, inbox := node.NewMemStores(clk)
	revMem := revocation.NewMem()
	revMem.OnChange = func(eu string) {
		if eu != "" {
			bus.Notify(eventbus.TopicAuthority, "eu:"+eu)
		}
	}
	artMem := artifact.NewMemMeta()
	artMem.OnChange = func(sid string) {
		if sid != "" {
			bus.Notify(eventbus.TopicAuthority, "ses:"+sid)
		}
	}
	consentMem := consent.NewMem()
	consentMem.OnChange = func(eu string) {
		if eu != "" {
			bus.Notify(eventbus.TopicAuthority, "eu:"+eu)
		}
	}
	waking := l.Waking(q)
	interactions := l.InteractionIndex()
	snapshots := session.NewMemSnapshotsWithDeletions(d)

	execTxFactory := func(base *session.Store) service.ExecutionTransaction {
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
			return tx.Run(ctx, sid, func(txCtx context.Context) error {
				commit := func(txCtx context.Context) error {
					pending := &memExecutionAppend{sid: sid}
					store.Log = memExecutionLog{store.Log, pending}
					if store.Waking != nil {
						store.Waking = memExecutionWaking{store.Waking, pending}
					}
					if err := fn(txCtx, exec); err != nil {
						return err
					}
					if err := CheckTombstone(txCtx, d, sid); err != nil {
						return err
					}
					if pending.commit != nil {
						return pending.commit()
					}
					return nil
				}
				return summaries.Run(txCtx, sid, commit)
			})
		}
	}

	watchEvents := func(_ context.Context, sid string, throughSeq uint64) policy.AuthorityWatch {
		return policy.AuthorityWatch{
			Poll: func() bool {
				events, err := l.Read(context.Background(), sid, throughSeq, 1)
				return err != nil || len(events) > 0
			},
			Stop:    func() {},
			Trusted: true,
		}
	}

	return Stores{
		EventBus:           bus,
		WatchSessionEvents: watchEvents,
		CheckShard:         tx.CheckStore,
		ExecutionTxFactory: execTxFactory,
		ModelStreams:       modelstream.NewMem(clk),
		Revocations:        revocation.Protect(revMem, d),
		Budgets:            usage.ProtectBudgets(usage.NewMemBudgets(), d),
		InputAcceptances:   inputs,
		Interactions:       interactions,
		Summaries:          summaries,
		Outbox:             o,
		Log:                l,
		Queue:              q,
		Waking:             waking,
		Dir:                dir,
		Inbox:              inbox,
		SandboxQueue:       memqueue.New(clk),
		Ledger:             sandbox.NewMemLedger(),
		Activity:           sandbox.NewMemActivity(),
		ArtifactMeta:       artMem,
		Index:              lifecycle.NewMemIndex(),
		Deletions:          d,
		Effects:            effects,
		ProposalReceipts:   proposals,
		JanitorQueue:       memqueue.New(clk),
		Grants:             grant.NewMemStore(),
		Snapshots:          snapshots,
		Usage:              usage.NewMem(),
		Tiers:              usage.NewMemTiers(),
		Consents:           consentMem,
		Presence:           presence.NewMem(),
		Push:               notify.NewMemRegistry(),
	}
}

// MemoryShard 返回绑定了分片定位器的内存存储集合，供多片模拟与路由测试使用。
func MemoryShard(clk clock.Clock, locator shard.Locator) Stores {
	s := Memory(clk)
	s.ArtifactMeta.(*artifact.MemMeta).Locator = &locator
	s.Index.(*lifecycle.MemIndex).Locator = &locator
	return s
}

// SessionData 登记纯 L0 内核除日志与索引外的全部 Session 数据存放点，供 Janitor 按序清除。
func SessionData(s Stores, workspaces sandbox.Workspaces, artifacts *artifact.Service) []lifecycle.Holder {
	var holders []lifecycle.Holder
	if s.Inbox != nil {
		holders = append(holders, lifecycle.Holder{
			Name: "inbox", DeleteSessionForEndUser: s.Inbox.RemoveSession,
			DeleteSession: func(ctx context.Context, sid string) error {
				if s.Index == nil {
					return s.Inbox.RemoveSession(ctx, "", sid)
				}
				entry, err := s.Index.LookupSession(ctx, sid)
				if errors.Is(err, lifecycle.ErrNotFound) {
					return s.Inbox.RemoveSession(ctx, "", sid)
				}
				if err != nil {
					return err
				}
				return s.Inbox.RemoveSession(ctx, entry.EndUser, sid)
			},
		})
	}
	if s.Queue != nil {
		holders = append(holders, lifecycle.Holder{Name: "work_queue", DeleteSession: s.Queue.Remove})
	}
	if s.ModelStreams != nil {
		holders = append(holders, lifecycle.Holder{Name: "model_streams", DeleteSession: s.ModelStreams.DeleteSession})
	}
	if workspaces.Queue != nil || workspaces.Provider != nil || workspaces.Activity != nil {
		holders = append(holders, lifecycle.Holder{Name: "sandbox", DeleteSession: workspaces.DeleteSession})
	}
	if s.Ledger != nil {
		holders = append(holders, lifecycle.Holder{Name: "sandbox_ledger", DeleteSession: func(ctx context.Context, sid string) error { return sandbox.ForgetWithContext(ctx, s.Ledger, sid) }})
	}
	if s.Snapshots != nil {
		holders = append(holders, lifecycle.Holder{Name: "snapshots", DeleteSession: s.Snapshots.Delete})
	}
	if s.Outbox != nil {
		holders = append(holders, lifecycle.Holder{Name: "outbox", DeleteSession: s.Outbox.DeleteSession})
	}
	if s.ProposalReceipts != nil {
		holders = append(holders, lifecycle.Holder{Name: "proposal_receipts", DeleteSession: s.ProposalReceipts.DeleteSession})
	}
	if s.Effects != nil {
		holders = append(holders, lifecycle.Holder{Name: "effects", DeleteSession: s.Effects.DeleteSession})
	}
	if s.InputAcceptances != nil {
		holders = append(holders, lifecycle.Holder{Name: "input_acceptances", DeleteSession: s.InputAcceptances.DeleteSession})
	}
	if s.Interactions != nil {
		holders = append(holders, lifecycle.Holder{Name: "interactions", DeleteSession: s.Interactions.DeleteSession})
	}
	if s.Summaries != nil {
		holders = append(holders, lifecycle.Holder{Name: "summaries", DeleteSession: s.Summaries.DeleteSession})
	}
	if s.Presence != nil {
		holders = append(holders, lifecycle.Holder{Name: "presence", DeleteSession: s.Presence.DeleteSession})
	}
	if artifacts != nil && artifacts.Meta != nil {
		holders = append(holders, lifecycle.Holder{Name: "artifacts", DeleteSession: artifacts.DeleteSession})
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
				if s.Index == nil {
					return nil
				}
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

// BuildExecutionTx 返回当前存储的单会话执行事务回调（供内核与一致性测试使用）。
func (s Stores) BuildExecutionTx(base *session.Store) service.ExecutionTransaction {
	if s.ExecutionTx != nil {
		return s.ExecutionTx
	}
	if s.shards != nil {
		return s.shards.executionTx(base)
	}
	if s.Log == nil || s.Effects == nil || s.ProposalReceipts == nil || s.ExecutionTxFactory == nil {
		return nil
	}
	return s.ExecutionTxFactory(base)
}

func (s Stores) executionTx(base *session.Store) service.ExecutionTransaction {
	return s.BuildExecutionTx(base)
}

// CheckTombstone 校验会话是否已被删除，已删除时返回 effect.ErrDeleted。
func CheckTombstone(ctx context.Context, d lifecycle.Deletions, sid string) error {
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

func (l memExecutionLog) Append(ctx context.Context, scope lifecycle.Scope, seq uint64, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	sid := scope.SessionID

	return l.pending.stage(sid, seq, len(events), func() error {
		_, err := l.Log.Append(ctx, scope, seq, envelopes, events...)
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

func (w memExecutionWaking) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, seq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v2.Event) (uint64, error) {
	sid := scope.SessionID

	return w.pending.stage(sid, seq, len(events), func() error {
		_, err := w.WakingLog.AppendAndEnqueue(ctx, scope, seq, wake, envelopes, events...)
		return err
	})
}
