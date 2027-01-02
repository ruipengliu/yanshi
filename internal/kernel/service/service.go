// Package service 协调内核写入路径 Session → Execution → Proposal → Effect → Evidence，
// 读取 session 投影并委托 pure core 决策，通过单会话事务原子提交事件、唤醒、提案回执与效果账本。
package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/auth"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	spipolicy "github.com/ruipengliu/yanshi/spi/policy"
	"github.com/ruipengliu/yanshi/spi/storage"
)

var (
	ErrNotFound     = core.ErrNotFound
	ErrInvalid      = core.ErrInvalid
	ErrSourceErased = tracing.NewError("source_erased", "source erased")
)

// Canceler 撤回已派发到 Node 的调用（由 node.Hub 实现）。
type Canceler interface {
	Cancel(ctx context.Context, endUser, nodeID, callID string) error
}

// TargetSelector 决定业务线可用的执行目标及默认版本。
type TargetSelector interface {
	SelectTarget(businessLine, targetID, version string) (*v1.TargetRef, error)
	AllowsTarget(businessLine, targetID string) bool
}

// ExecutionDependencies 绑定声明式单会话事务入口与事务外读取视图。
type ExecutionDependencies struct {
	SessionTx        storage.SessionTx
	ProposalReceipts effect.ProposalReceipts
	Effects          effect.Effects
}

// AuthorityDependencies 由装配层一次性绑定策略、受信目录与审批凭据。
type AuthorityDependencies struct {
	Policy          *policy.Evaluator
	CapabilityScope func(context.Context, *session.State) ([]*v1.CapabilityVersion, error)
	KernelKeys      *auth.KernelKeyring
	EffectApproval  effect.Approval
	ResolveEffect   EffectPolicyResolver
	// ApprovalFields 由受信适配器按协议核对投影，补充必须公开的参数。
	ApprovalFields map[string]func(*v1.EffectIntent) ([]string, error)
}

// AdmissionOptions 将等待时间准入与入队事务检查的数量上限分开，零值关闭对应限制。
type AdmissionOptions struct {
	Admission        spipolicy.AdmissionController
	MaxReadyPerClass int
	MaxActivePerUser int
}

// Service 将会话投影、执行事务与策略裁决绑定到同一运行实例。
type Service struct {
	// 输入、审批与回答须在写日志的同一事务中唤醒会话。
	Store                *session.Store
	Targets              TargetSelector
	InputAcceptances     storage.InputIndexStore
	Interactions         storage.InteractionIndexStore
	DisableInputBackfill bool
	Artifacts            ArtifactStore
	Tracer               *tracing.Tracer
	// SelectCreationVersion 由装配层选择新建会话的业务版本。
	SelectCreationVersion func(businessLine, endUser string) string
	// SessionKeySecret 为空时禁用带键的创建。
	SessionKeySecret []byte
	// EffectCallTimeout 限制单次 Prepare 或同步效果派发超时，零值使用默认 5 秒。
	EffectCallTimeout time.Duration

	ExecutionDependencies
	AuthorityDependencies
	AdmissionOptions

	// 中断时撤回设备调用并级联取消委托子执行。
	Nodes       Canceler
	CancelChild func(ctx context.Context, parentSession, effectID, endUser string) error

	// 会话索引、删除屏障与清理登记由服务和回收器共享。
	Index       lifecycle.Index
	Deletions   lifecycle.Deletions
	Janitor     workqueue.Queue
	EndUserData func() []lifecycle.EndUserHolder
}

// ArtifactStat 查询工件元数据（artifact.Service）。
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
var ErrConflict = core.ErrConflict

type accessKey struct{}

// WithAccess 使 ctx 中的 Service 调用只作用于 allows 允许的 Session（按业务线与 EndUser），其余一律视为不存在
// （ErrNotFound）。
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

// syncVisible 在已知投影锚点有效时走单往返增量同步，避免热路径反复解压整份快照。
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
	st, _, err := s.Store.LoadOrSyncReadOnly(ctx, session.LifecycleScope(known), known)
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
	if gone, err := lifecycle.Blocked(ctx, s.Deletions, session.LifecycleScope(st)); err != nil {
		return err
	} else if gone {
		return session.ErrGone
	}
	return nil
}

// checkLiveHead 确认日志头仍停在 st.Seq 且会话及用户未被删除，用于外发和重投前的最后屏障。
func (s *Service) checkLiveHead(ctx context.Context, st *session.State) error {
	if s == nil || s.Store == nil || s.Store.Log == nil {
		return ErrExecutionConfiguration
	}
	if !hasSessionAccess(ctx, st) {
		return ErrNotFound
	}
	deleted, err := eventlog.CheckLiveHead(ctx, s.Store.Log, s.Deletions, s.Store.DeletionsIntegrated(s.Deletions), session.LifecycleScope(st), st.Seq)
	if err != nil {
		if errors.Is(err, eventlog.ErrConflict) {
			return errors.Join(ErrConflict, err)
		}
		return err
	}
	if deleted {
		return session.ErrGone
	}
	return nil
}

func gone(sessionID string, err error) error {
	if errors.Is(err, session.ErrGone) {
		return fmt.Errorf("%w: session %s", ErrNotFound, sessionID)
	}
	return err
}

// CurrentCapabilityScope 逐层复查当前授权。
func (s *Service) CurrentCapabilityScope(ctx context.Context, st *session.State) (policy.CapabilityScope, error) {
	if s.CapabilityScope == nil {
		return policy.CapabilityScope{Restricted: false}, nil
	}
	denied := policy.CapabilityScope{Restricted: true}
	var effective []*v1.CapabilityVersion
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

// ReasonError 为传输层携带稳定的子原因，同时保留原错误的文字与错误链。
type ReasonError struct {
	Err    error
	Reason string
}

func (e *ReasonError) Error() string { return e.Err.Error() }
func (e *ReasonError) Unwrap() error { return e.Err }

// DomainCapabilities 描述当前 Service 实例上各可选子域的实际启用状态（诚实能力边界）。
type DomainCapabilities struct {
	CoreSessionLog    bool
	InputDedupIndex   bool
	Interactions      bool
	Effects           bool
	ControlledKeys    bool
	DeletionLifecycle bool
	Artifacts         bool
	ExternalPolicy    bool
}

func (s *Service) sessionTx() storage.SessionTx {
	if s == nil {
		return nil
	}
	if s.SessionTx != nil {
		return s.SessionTx
	}
	if s.Store != nil {
		return s.Store.SessionTx
	}
	return nil
}

// ValidateCoreDependencies 校验 Service 启动或执行前必须具备的最小内核依赖（Fail-Closed）。
func (s *Service) ValidateCoreDependencies() error {
	if s == nil || s.Store == nil || s.Store.Log == nil || s.sessionTx() == nil {
		return ErrExecutionConfiguration
	}
	return nil
}

func (s *Service) canWriteEffects() bool {
	return s != nil && s.Store != nil && s.Store.Log != nil && s.Store.Clock != nil && s.Effects != nil && s.sessionTx() != nil
}

// ValidateRuntimeDependencies 在运行时发布前检查写入、授权与删除屏障。只读投影不要求完整装配。
func (s *Service) ValidateRuntimeDependencies() error {
	if err := s.ValidateCoreDependencies(); err != nil {
		return err
	}
	if !s.canWriteEffects() || s.Store.IDs == nil || s.ProposalReceipts == nil || s.Deletions == nil ||
		s.Policy == nil || s.ResolveEffect == nil || s.Targets == nil {
		return ErrExecutionConfiguration
	}
	if s.MaxReadyPerClass < 0 || s.MaxActivePerUser < 0 || (s.MaxActivePerUser > 0 && len(s.SessionKeySecret) < 32) {
		return ErrExecutionConfiguration
	}
	return nil
}

// Capabilities 诚实报告当前 Service 上各个必选/可选子域的真实装配状态。
func (s *Service) Capabilities() DomainCapabilities {
	if s == nil {
		return DomainCapabilities{}
	}
	var hasArtifacts bool
	if s.Artifacts != nil {
		if svc, ok := s.Artifacts.(*artifact.Service); ok {
			hasArtifacts = svc != nil && svc.Meta != nil
		} else {
			hasArtifacts = true
		}
	}
	return DomainCapabilities{
		CoreSessionLog:    s.ValidateCoreDependencies() == nil,
		InputDedupIndex:   s.InputAcceptances != nil,
		Interactions:      s.Interactions != nil,
		Effects:           s.canWriteEffects() && s.ProposalReceipts != nil,
		ControlledKeys:    s.KernelKeys != nil && s.KernelKeys.HasExecutionKeys(),
		DeletionLifecycle: s.Deletions != nil && s.Janitor != nil,
		Artifacts:         hasArtifacts,
		ExternalPolicy:    s.Policy != nil && s.Policy.External != nil,
	}
}
