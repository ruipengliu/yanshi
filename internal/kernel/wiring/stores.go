// Package wiring 提供纯 L0 内核的对象图装配，不依赖任何 L2/L3 网关、扩展（internal/extensions/*）、
// PostgreSQL 驱动或外部业务适配器，也不包含内置决策实现或控制台 UI。
// 外部业务通过 internal/kernel/target 注册执行目标（v1 Decider 与硬安全上界），
// 由统一纯 L0 二进制 cmd/yanshi 对外提供服务。
package wiring

import (
	"context"
	"errors"
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog/memlog"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox/memoutbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue/memqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/spi/eventbus"
)

// Stores 是纯 L0 内核所需的全部存储集合（与具体数据库实现解耦）。
type Stores struct {
	// EventBus 提供控制面变更通知。
	EventBus eventbus.Bus
	// WatchSessionEvents 允许存储后端提供自定义的会话事件流变更监听（默认回退到 EventBus）。
	WatchSessionEvents func(ctx context.Context, sid string, throughSeq uint64) policy.AuthorityWatch
	// IsUnavailable 识别后端特定的瞬态失联错误，确保脱敏且不掩盖业务错误。
	IsUnavailable func(error) bool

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
	Log              eventlog.Log
	Queue            workqueue.Queue
	Waking           eventlog.WakingLog
	Dir              node.Directory
	Inbox            node.Inbox
	ArtifactMeta     artifact.MetaStore
	Index            lifecycle.Index
	Deletions        lifecycle.Deletions
	JanitorQueue     workqueue.Queue
	Snapshots        session.Snapshots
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
	dir, inbox := node.NewMemStores(clk)
	artMem := artifact.NewMemMeta()
	artMem.OnChange = func(sid string) {
		if sid != "" {
			bus.Notify(eventbus.TopicAuthority, "ses:"+sid)
		}
	}
	waking := l.Waking(q)
	interactions := l.InteractionIndex()
	snapshots := session.NewMemSnapshotsWithDeletions(d)

	execTxFactory := func(base *session.Store) service.ExecutionTransaction {
		return func(ctx context.Context, scope lifecycle.Scope, fn func(context.Context, service.ExecutionStores) error) error {
			sid := scope.SessionID
			store := *base.TransactionView()
			if store.Log == nil {
				store.Log = l
			}
			if store.Waking == nil {
				store.Waking = waking
			}
			if store.Deletions == nil {
				store.Deletions = d
			}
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
			return tx.Run(ctx, sid, func(txCtx context.Context) error {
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
		ExecutionTxFactory: execTxFactory,
		InputAcceptances:   inputs,
		Interactions:       interactions,
		Outbox:             o,
		Log:                l,
		Queue:              q,
		Waking:             waking,
		Dir:                dir,
		Inbox:              inbox,
		ArtifactMeta:       artMem,
		Index:              lifecycle.NewMemIndex(),
		Deletions:          d,
		Effects:            effects,
		ProposalReceipts:   proposals,
		JanitorQueue:       memqueue.New(clk),
		Snapshots:          snapshots,
	}
}

// SessionData 登记纯 L0 内核除日志与索引外的全部 Session 数据存放点，供 Janitor 按序清除。
func SessionData(s Stores, artifacts *artifact.Service) []lifecycle.Holder {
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
	if artifacts != nil && artifacts.Meta != nil {
		holders = append(holders, lifecycle.Holder{Name: "artifacts", DeleteSession: artifacts.DeleteSession})
	}
	return holders
}

// BuildExecutionTx 返回当前存储的单会话执行事务回调（供内核与一致性测试使用）。
func (s Stores) BuildExecutionTx(base *session.Store) service.ExecutionTransaction {
	if s.ExecutionTx != nil {
		return s.ExecutionTx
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

func (l memExecutionLog) Append(ctx context.Context, scope lifecycle.Scope, seq uint64, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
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

func (w memExecutionWaking) AppendAndEnqueue(ctx context.Context, scope lifecycle.Scope, seq uint64, wake workqueue.Wake, envelopes []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	sid := scope.SessionID

	return w.pending.stage(sid, seq, len(events), func() error {
		_, err := w.WakingLog.AppendAndEnqueue(ctx, scope, seq, wake, envelopes, events...)
		return err
	})
}
