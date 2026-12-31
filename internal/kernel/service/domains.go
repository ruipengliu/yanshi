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

// Engine 返回构造期校验过的会话与执行深模块。
func (s *Service) Engine() (*ExecutionEngine, error) {
	return NewExecutionEngine(s)
}

// EffectGovernor 返回构造期校验过的副作用治理深模块。
func (s *Service) EffectGovernor() (*EffectGovernor, error) {
	return NewEffectGovernor(s)
}

// Lifecycle 返回构造期校验过的删除墓碑与擦除生命周期深模块。
func (s *Service) Lifecycle() (*TombstoneLifecycle, error) {
	return NewTombstoneLifecycle(s)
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
		Artifacts:         hasArtifacts,
		ExternalPolicy:    s.Policy != nil && s.Policy.External != nil,
	}
}
