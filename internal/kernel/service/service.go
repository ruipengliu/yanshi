// Package service 是 Session 的对外操作：创建、输入、中断、查询。
// HTTP API 与模拟测试客户端都经由这里写日志，二者走同一条代码路径。
package service

import (
	"context"
	"errors"
	"fmt"
	"io"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/consent"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/inputindex"
	"github.com/ruipengliu/yanshi/internal/kernel/interaction"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/presence"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/summary"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

var (
	ErrNotFound     = tracing.NewError("not_found", "not found")
	ErrInvalid      = tracing.NewError("invalid_argument", "invalid argument")
	ErrSourceErased = tracing.NewError("source_erased", "source erased")
)

// Canceler 撤回已派发到 Node 的调用（由 node.Hub 实现）。
type Canceler interface {
	Cancel(ctx context.Context, endUser, nodeID, callID string) error
}

// TargetSelector 决定业务线可用的执行目标及默认版本。
type TargetSelector interface {
	SelectTarget(businessLine, targetID, version string) (*v2.TargetRef, error)
	AllowsTarget(businessLine, targetID string) bool
}

type Service struct {
	Policy      *policy.Evaluator
	AcceptRelay policy.RelayPolicy
	// CapabilityScope 由受信目录提供当前已授权的精确能力版本。
	CapabilityScope func(context.Context, *session.State) ([]*v2.CapabilityVersion, error)
	Tracer          *tracing.Tracer
	// Store 须配置 Waking：输入、审批与回答在写日志的同一事务中唤醒 Session（CommitAndWake）。
	Store                *session.Store
	Targets              TargetSelector
	ProposalReceipts     effect.ProposalReceipts
	Effects              effect.Effects
	InputAcceptances     inputindex.Store
	Interactions         interaction.Store
	DisableInputBackfill bool
	Summaries            summary.Store
	Revocations          revocation.Store
	RevocationChecker    summary.RevocationChecker
	Budgets              usage.BudgetStore
	KernelKeys           *auth.KernelKeyring
	// 执行写入依赖同分片事务。安全裁决与能力解析由 L0 装配。
	ExecutionTransaction ExecutionTransaction
	EffectApproval       effect.Approval
	ResolveEffect        EffectPolicyResolver
	// ApprovalFields 由受信适配器按协议核对投影，补充必须公开的参数。
	ApprovalFields map[string]func(*v2.EffectIntent) ([]string, error)
	// SelectCreationVersion 由装配层选择新建 Session 的业务版本。
	SelectCreationVersion func(businessLine, endUser string) string
	// SessionKeySecret 为空时禁用带键的创建，避免调用方误以为可以安全重试。
	SessionKeySecret []byte
	// Nodes 为 nil 时中断不撤回设备调用。
	Nodes Canceler
	// CancelChild 为 nil 时中断/关闭不级联中断委托子执行。
	CancelChild func(ctx context.Context, parentSession, effectID, endUser string) error

	// 生命周期：Index 与 Deletions 为 nil 时不维护索引、
	// 不支持删除；Janitor 是清理队列，关闭与删除后入队由 Janitor 回收资源。
	Index lifecycle.Index
	// EndUserData 返回与 Janitor 复扫共用的清理登记。
	EndUserData      func() []lifecycle.EndUserHolder
	Deletions        lifecycle.Deletions
	Janitor          workqueue.Queue
	CallPresence     presence.Store
	RecoverCallTools func(context.Context, *session.State, string) (bool, error)
	// Quotas 非空时，配额用尽的业务线或 EndUser 不能开始新执行。
	Quotas *usage.Quotas
	// Tiers 与配额共用缓存，注销的固定清理路径不依赖传输层传入 remover。
	Tiers usage.TierStore
	// Consents 负责 EndUser 的单独同意与注销时的清除。
	Consents consent.Store
	// ConsentEnabled 为登记和权威读提供装配层注册的业务线约束。
	ConsentEnabled func(string, consent.Kind) bool
	// Admission 非空时，交互工作积压过高的业务线暂不接受新执行（ErrOverloaded）。
	Admission Admission
	// MaxReadyPerClass 由入队事务检查。零值关闭数量限制，等待时间准入独立生效。
	MaxReadyPerClass int
	// MaxActivePerUser 仅限制新交互执行，与业务线排队上限可以独立启用。
	MaxActivePerUser int
	// RecentDevice 非空时，没有注明来源设备的输入注明 EndUser 最近在前台使用的设备（设备歧义消解）；
	// 返回空串表示不知道。经 Connection 提交的输入由网关注明来源设备。
	RecentDevice func(ctx context.Context, businessLine, endUser string) string
	// Moderator 非空时，输入（新 Run 与插话）在写日志之前检查，违规的不写入。
	Moderator moderation.Moderator
	// Artifacts 非空时，输入中的 Media 须引用本 Session 的工件，其类型、大小与名称取自工件的元数据。
	Artifacts ArtifactStore
}

// ArtifactStat 查询工件元数据（artifact.Service）；带上所属 Session，分片后按 Session 选库。
type ArtifactStat interface {
	Stat(ctx context.Context, sessionID, id string) (*artifact.Meta, error)
}

// ArtifactStore 支持输入校验、效果证据读写与删除墓碑生效后的清理。
type ArtifactStore interface {
	ArtifactStat
	Open(ctx context.Context, sessionID, id string) (*artifact.Meta, io.ReadCloser, error)
	PutImmutable(ctx context.Context, sessionID, name, mimeType string, data []byte) (*artifact.Meta, error)
	DeleteSession(ctx context.Context, sessionID string) error
}

// ErrConflict 表示请求与 Session 当前状态冲突（如审批已决定）。
var ErrConflict = tracing.NewError("conflict", "conflict")

type accessKey struct{}

// WithAccess 使 ctx 中的 Service 调用只作用于 allows 允许的 Session（按业务线与 EndUser），其余一律视为不存在
// （ErrNotFound）。入口（HTTP API、Connection）以此校验归属，而不是先读一遍 Session 再调用：每次读取是快照、
// 日志与删除记录三次查询。
func WithAccess(ctx context.Context, allows func(businessLine, endUser string) bool) context.Context {
	return context.WithValue(ctx, accessKey{}, allows)
}

// Load 返回 Session 的当前投影；ctx 带有 WithAccess 时同时校验归属。
func (s *Service) Load(ctx context.Context, sessionID string) (*session.State, error) {
	st, err := s.loadVisible(ctx, sessionID)
	return st, gone(sessionID, err)
}

func (s *Service) loadVisible(ctx context.Context, sessionID string) (*session.State, error) {
	if s.Store == nil || s.Store.Log == nil {
		return nil, ErrExecutionConfiguration
	}
	st, err := s.Store.LoadLive(ctx, sessionID, s.Deletions)
	if err != nil {
		return nil, err
	}
	if !hasSessionAccess(ctx, st) {
		return nil, fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	return st, nil
}

// syncVisible 在已知投影锚点有效时走单往返增量同步（含墓碑与围栏核验），避免热路径反复解压整份快照。
func (s *Service) syncVisible(ctx context.Context, known *session.State) (*session.State, error) {
	if s.Store == nil || s.Store.Log == nil {
		return nil, ErrExecutionConfiguration
	}
	if known == nil || known.Created == nil || known.Seq == 0 {
		if known == nil {
			return nil, ErrNotFound
		}
		return s.loadVisible(ctx, known.SessionID)
	}
	st, _, err := s.Store.LoadOrSyncReadOnly(ctx, known.LifecycleScope(), known)
	if err != nil {
		return nil, err
	}
	if !hasSessionAccess(ctx, st) {
		return nil, fmt.Errorf("%w: session %s", ErrNotFound, st.SessionID)
	}
	return st, nil
}

func hasSessionAccess(ctx context.Context, st *session.State) bool {
	if st == nil || st.Created == nil {
		return false
	}
	allows, _ := ctx.Value(accessKey{}).(func(string, string) bool)
	return allows == nil || allows(st.Created.GetBusinessLine(), st.Created.GetEndUser())
}

func (s *Service) checkSessionAccess(ctx context.Context, st *session.State) error {
	if !hasSessionAccess(ctx, st) {
		return ErrNotFound
	}
	if gone, err := lifecycle.Blocked(ctx, s.Deletions, st.LifecycleScope()); err != nil {
		return err
	} else if gone {
		return session.ErrGone
	}
	return nil
}

// gone 把"日志已被删除"转换为不存在。
func gone(sessionID string, err error) error {
	if errors.Is(err, session.ErrGone) {
		return fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	return err
}

// CurrentCapabilityScope 逐层复查当前授权。祖先的历史版本仍由目录的普通交集约束。
func (s *Service) CurrentCapabilityScope(ctx context.Context, st *session.State) (policy.CapabilityScope, error) {
	if s.CapabilityScope == nil {
		return policy.CapabilityScope{Restricted: false}, nil
	}
	denied := policy.CapabilityScope{Restricted: true}
	var effective []*v2.CapabilityVersion
	seen := map[string]bool{}
	for current := st; ; {
		if current.Created == nil || current.Closed != nil {
			return denied, nil
		}
		if seen[current.SessionID] || current.Created.GetBusinessLine() != st.Created.GetBusinessLine() ||
			current.Created.GetEndUser() != st.Created.GetEndUser() {
			return denied, policy.ErrDenied
		}
		if s.Targets != nil && !s.Targets.AllowsTarget(current.Created.GetBusinessLine(), current.Target.GetTargetId()) {
			return denied, nil
		}
		scope, err := s.CapabilityScope(ctx, current)
		if err != nil {
			return denied, err
		}
		ceiling := current.SessionTaintContext()
		if ceiling.RestrictCapabilities {
			scope = policy.IntersectCapabilityScope(ceiling.CapabilityScope, scope)
		}
		if len(seen) == 0 {
			effective = scope
		} else {
			effective = policy.IntersectCapabilityScope(effective, scope)
		}
		seen[current.SessionID] = true
		p := current.Created.GetParent()
		if p == nil {
			if len(effective) == 0 {
				return denied, nil
			}
			return policy.CapabilityScope{Restricted: true, Allowed: effective}, nil
		}
		current, err = s.Load(ctx, p.GetSessionId())
		if errors.Is(err, ErrNotFound) || errors.Is(err, session.ErrGone) {
			return denied, nil
		}
		if err != nil {
			return denied, err
		}
	}
}
