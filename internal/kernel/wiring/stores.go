// Package wiring 提供纯 L0 内核的对象图装配，不依赖任何 L2/L3 网关、扩展（internal/extensions/*）、
// PostgreSQL 驱动或外部业务适配器，也不包含内置决策实现或控制台 UI。
// 外部业务通过 internal/kernel/target 注册执行目标（v1 Decider 与硬安全上界），
// 由统一纯 L0 二进制 cmd/yanshi 对外提供服务。
package wiring

import (
	"context"
	"errors"

	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/node"
	"github.com/ruipengliu/yanshi/internal/kernel/outbox"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/clock"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/eventbus"
	"github.com/ruipengliu/yanshi/spi/memstore"
	"github.com/ruipengliu/yanshi/spi/storage"
)

// Stores 是纯 L0 内核所需的全部存储集合（与具体数据库实现解耦）。
type Stores struct {
	// EventBus 提供控制面变更通知。
	EventBus eventbus.Bus
	// IsUnavailable 识别后端特定的瞬态失联错误，确保脱敏且不掩盖业务错误。
	IsUnavailable func(error) bool

	// SessionTx 提供公开契约的声明式单会话原子事务（内置与第三方驱动统一实现）。
	SessionTx storage.SessionTx
	// AuthorityWatch 允许存储后端覆盖默认的权威变更订阅工厂。
	AuthorityWatch policy.AuthorityWatcher

	Outbox           outbox.Store
	Effects          effect.Effects
	ProposalReceipts effect.ProposalReceipts
	InputAcceptances eventlog.InputIndexStore
	Interactions     eventlog.InteractionIndexStore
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
	Archives         storage.ArchiveStore
}

// FromCoreStores 将公开 spi/storage.CoreStores 统一映射为内部装配结构 Stores。
// 当 Effects / Proposals 已是 *effect.Ledger / *effect.Proposals 时直接复用，否则按需包装，
// 避免内置与第三方后端维护两套重复装配代码。
func FromCoreStores(core storage.CoreStores, clk clock.Clock, bus eventbus.Bus, isUnavailable func(error) bool) Stores {
	if clk == nil {
		clk = clock.Real{}
	}
	var eff effect.Effects
	var props effect.ProposalReceipts
	if core.Effects != nil {
		wrappedEff := wrapEffects(core.Effects)
		eff = effect.NewLedger(wrappedEff, clk, core.Deletions)
		props = effect.NewProposals(wrappedEff, clk, core.Deletions)
	}
	return Stores{
		EventBus:         bus,
		IsUnavailable:    isUnavailable,
		SessionTx:        core.SessionTx,
		Log:              wrapLog(core.Log),
		Waking:           wrapWaking(core.Waking),
		Queue:            core.Queue,
		Deletions:        core.Deletions,
		Outbox:           core.Outbox,
		Effects:          eff,
		ProposalReceipts: props,
		Index:            core.Index,
		ArtifactMeta:     core.ArtifactMeta,
		Dir:              core.Nodes,
		Inbox:            core.Inbox,
		Snapshots:        core.Snapshots,
		InputAcceptances: wrapInputIndex(core.InputIndex),
		Interactions:     wrapInteractions(core.Interactions),
		JanitorQueue:     core.JanitorQueue,
		Archives:         core.Archives,
	}
}

// CoreStores 将内部装配结构无损投影为公开 spi/storage.CoreStores 契约（零特权后门）。
func (s Stores) CoreStores() storage.CoreStores {
	var effBackend storage.EffectBackend
	if l, ok := s.Effects.(*effect.Ledger); ok {
		effBackend = l.Backend()
	}
	return storage.CoreStores{
		Log:          s.Log,
		Waking:       s.Waking,
		Queue:        s.Queue,
		Deletions:    s.Deletions,
		Outbox:       s.Outbox,
		Effects:      effBackend,
		SessionTx:    s.SessionTx,
		Index:        s.Index,
		ArtifactMeta: s.ArtifactMeta,
		Nodes:        s.Dir,
		Inbox:        s.Inbox,
		InputIndex:   s.InputAcceptances,
		Interactions: s.Interactions,
		Snapshots:    s.Snapshots,
		JanitorQueue: s.JanitorQueue,
		Archives:     s.Archives,
	}
}

// Memory 返回纯 L0 内存存储集合，供单机开发与确定性测试使用。
func Memory(clk clock.Clock) Stores {
	if clk == nil {
		clk = clock.Real{}
	}
	eng := memstore.New(memstore.Options{
		Now:               clk.Now,
		CanRepairSnapshot: session.CanRepairDecodedSnapshot,
	})
	return FromCoreStores(eng.CoreStores(), clk, eng.EventBus(), nil)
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

// BuildSessionTx 返回当前存储的单会话声明式事务入口，并透传替换后的 Log/Waking，
// 同时确保第三方驱动回调内也绑定 txscope（禁止外部披露或嵌套独立写）。
func (s Stores) BuildSessionTx() storage.SessionTx {
	if s.SessionTx == nil {
		return nil
	}
	base := s.SessionTx
	if overridable, ok := base.(interface {
		WithLogOverride(log eventlog.Log, waking eventlog.WakingLog) storage.SessionTx
	}); ok {
		logOverride := s.Log
		if u, ok := logOverride.(interface{ Unwrap() eventlog.Log }); ok {
			logOverride = u.Unwrap()
		}
		wakingOverride := s.Waking
		if u, ok := wakingOverride.(interface{ Unwrap() eventlog.WakingLog }); ok {
			wakingOverride = u.Unwrap()
		}
		base = overridable.WithLogOverride(logOverride, wakingOverride)
	}
	return txscopeSessionTx{base: base}
}

type txscopeSessionTx struct {
	base storage.SessionTx
}

func (t txscopeSessionTx) WithLogOverride(log eventlog.Log, waking eventlog.WakingLog) storage.SessionTx {
	if overridable, ok := t.base.(interface {
		WithLogOverride(log eventlog.Log, waking eventlog.WakingLog) storage.SessionTx
	}); ok {
		return txscopeSessionTx{base: overridable.WithLogOverride(log, waking)}
	}
	return t
}

func (t txscopeSessionTx) Transact(ctx context.Context, scope storage.Scope, fn func(ctx context.Context, view storage.SessionView) (storage.SessionCommit, error)) (storage.SessionCommitResult, error) {
	var lastCommit storage.SessionCommit
	res, err := t.base.Transact(ctx, scope, func(txCtx context.Context, view storage.SessionView) (storage.SessionCommit, error) {
		if !txscope.OwnsSession(txCtx, scope.SessionID) {
			txCtx = txscope.Bind(txCtx, scope.SessionID)
		}
		commit, err := fn(txCtx, adaptedSessionView{SessionView: view})
		lastCommit = commit
		return commit, err
	})
	return res, adaptCommitErr(lastCommit, err)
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
