package service

import (
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
)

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

// ValidateCoreDependencies 校验 Service 启动或执行前必须具备的最小内核依赖（Fail-Closed）。
func (s *Service) ValidateCoreDependencies() error {
	if s == nil || s.Store == nil || s.Store.Log == nil || s.Store.Waking == nil {
		return ErrExecutionConfiguration
	}
	return nil
}

func (s *Service) canWriteEffects() bool {
	return s != nil && s.Store != nil && s.Store.Log != nil && s.Store.Clock != nil && s.Effects != nil && s.ExecutionTransaction != nil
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
