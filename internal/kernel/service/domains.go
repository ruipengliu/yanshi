package service

import (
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
)

// DomainCapabilities 描述当前 Service 实例上各可选子域的实际启用状态（诚实能力边界）。
type DomainCapabilities struct {
	CoreSessionLog    bool
	InputDedupIndex   bool
	Interactions      bool
	Effects           bool
	ControlledKeys    bool
	DeletionLifecycle bool
	Consents          bool
	Revocations       bool
	Tiers             bool
	Quotas            bool
	Artifacts         bool
	Moderation        bool
	CallPresence      bool
}

// SessionExecView 聚合“会话与执行协调域”的只读协作者视图。
type SessionExecView struct {
	Store            *session.Store
	Targets          TargetSelector
	InputAcceptances inputindex.Store
	Summaries        summary.Store
	Budgets          usage.BudgetStore
	Quotas           *usage.Quotas
	Admission        Admission
	Moderator        moderation.Moderator
	Artifacts        ArtifactStore
	Nodes            Canceler
}

// EffectGovernanceView 聚合“副作用治理与受控派发域”的只读协作者视图。
type EffectGovernanceView struct {
	Policy               *policy.Evaluator
	AcceptRelay          policy.RelayPolicy
	ProposalReceipts     effect.ProposalReceipts
	Effects              effect.Effects
	Interactions         interaction.Store
	KernelKeys           *auth.KernelKeyring
	ExecutionTransaction ExecutionTransaction
	EffectApproval       effect.Approval
	EffectResolver       EffectPolicyResolver
}

// ComplianceView 聚合“合规与生命周期域”的只读协作者视图。
type ComplianceView struct {
	Index        lifecycle.Index
	Deletions    lifecycle.Deletions
	Janitor      workqueue.Queue
	Consents     consent.Store
	Revocations  revocation.Store
	Tiers        usage.TierStore
	CallPresence presence.Store
}

// ValidateCoreDependencies 校验 Service 启动或执行前必须具备的最小内核依赖（Fail-Closed）。
func (s *Service) ValidateCoreDependencies() error {
	if s == nil || s.Store == nil || s.Store.Log == nil || s.Store.Waking == nil {
		return ErrExecutionConfiguration
	}
	return nil
}

// SessionExec 返回会话与执行协调域的只读协作者视图。
func (s *Service) SessionExec() SessionExecView {
	if s == nil {
		return SessionExecView{}
	}
	return SessionExecView{
		Store:            s.Store,
		Targets:          s.Targets,
		InputAcceptances: s.InputAcceptances,
		Summaries:        s.Summaries,
		Budgets:          s.Budgets,
		Quotas:           s.Quotas,
		Admission:        s.Admission,
		Moderator:        s.Moderator,
		Artifacts:        s.Artifacts,
		Nodes:            s.Nodes,
	}
}

// EffectGovernance 返回副作用治理与受控派发域的只读协作者视图。
func (s *Service) EffectGovernance() EffectGovernanceView {
	if s == nil {
		return EffectGovernanceView{}
	}
	return EffectGovernanceView{
		Policy:               s.Policy,
		AcceptRelay:          s.AcceptRelay,
		ProposalReceipts:     s.ProposalReceipts,
		Effects:              s.Effects,
		Interactions:         s.Interactions,
		KernelKeys:           s.KernelKeys,
		ExecutionTransaction: s.ExecutionTransaction,
		EffectApproval:       s.EffectApproval,
		EffectResolver:       s.ResolveEffect,
	}
}

// Compliance 返回合规与生命周期域的只读协作者视图。
func (s *Service) Compliance() ComplianceView {
	if s == nil {
		return ComplianceView{}
	}
	return ComplianceView{
		Index:        s.Index,
		Deletions:    s.Deletions,
		Janitor:      s.Janitor,
		Consents:     s.Consents,
		Revocations:  s.Revocations,
		Tiers:        s.Tiers,
		CallPresence: s.CallPresence,
	}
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
		CoreSessionLog:    s.Store != nil && s.Store.Log != nil && s.Store.Waking != nil,
		InputDedupIndex:   s.InputAcceptances != nil,
		Interactions:      s.Interactions != nil,
		Effects:           s.Effects != nil,
		ControlledKeys:    s.KernelKeys != nil && s.KernelKeys.HasExecutionKeys(),
		DeletionLifecycle: s.Deletions != nil && s.Janitor != nil,
		Consents:          s.Consents != nil,
		Revocations:       s.Revocations != nil,
		Tiers:             s.Tiers != nil,
		Quotas:            s.Quotas != nil,
		Artifacts:         hasArtifacts,
		Moderation:        s.Moderator != nil,
		CallPresence:      s.CallPresence != nil,
	}
}
