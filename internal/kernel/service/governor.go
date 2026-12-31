package service

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// EffectGovernor 是“副作用治理、审批绑定、受控派发、对账证据与输出递送”域的深模块句柄。
// 构造期 Fail-Closed 校验核心日志、单会话执行事务、效果账本与提案回执存储。
type EffectGovernor struct {
	svc *Service
}

// NewEffectGovernor 校验副作用治理域必需依赖后返回 EffectGovernor。
func NewEffectGovernor(svc *Service) (*EffectGovernor, error) {
	if err := svc.ValidateCoreDependencies(); err != nil {
		return nil, err
	}
	if svc.ExecutionTransaction == nil || svc.Effects == nil || svc.ProposalReceipts == nil {
		return nil, ErrExecutionConfiguration
	}
	return &EffectGovernor{svc: svc}, nil
}

func (g *EffectGovernor) Decide(ctx context.Context, sid, effectID string, approve bool, by string) error {
	return g.svc.Decide(ctx, sid, effectID, approve, by)
}

func (g *EffectGovernor) ExpireEffectApproval(ctx context.Context, sid, effectID string) error {
	return g.svc.ExpireEffectApproval(ctx, sid, effectID)
}

func (g *EffectGovernor) CancelEffect(ctx context.Context, sid, effectID string) error {
	return g.svc.CancelEffect(ctx, sid, effectID)
}

func (g *EffectGovernor) DispatchEffect(ctx context.Context, sid, effectID string, adapter EffectDispatchAdapter, proof effect.ApprovalProof) error {
	return g.svc.DispatchEffect(ctx, sid, effectID, adapter, proof)
}

func (g *EffectGovernor) DispatchEffectWithState(ctx context.Context, knownSt *session.State, knownRow effect.Effect, adapter EffectDispatchAdapter, proof effect.ApprovalProof) ([]*v1.Event, error) {
	return g.svc.DispatchEffectWithState(ctx, knownSt, knownRow, adapter, proof)
}

func (g *EffectGovernor) BuildControlledDispatch(ctx context.Context, key effect.Key, opts ControlledDispatchOptions) (*v1.ControlledDispatch, error) {
	return g.svc.BuildControlledDispatch(ctx, key, opts)
}

func (g *EffectGovernor) CheckExecution(ctx context.Context, req *v1.ExecutionCheckRequest, caller ExecutionCaller) (*v1.ExecutionCheckResponse, error) {
	return g.svc.CheckExecution(ctx, req, caller)
}

func (g *EffectGovernor) RecordEffectEvidence(ctx context.Context, ev effect.Evidence) error {
	return g.svc.RecordEffectEvidence(ctx, ev)
}

func (g *EffectGovernor) RecheckEffectRetry(ctx context.Context, row effect.Effect) error {
	return g.svc.RecheckEffectRetry(ctx, row)
}

func (g *EffectGovernor) DeliverOutputWithState(ctx context.Context, st *session.State, row effect.Effect) ([]*v1.Event, error) {
	return g.svc.DeliverOutputWithState(ctx, st, row)
}

func (g *EffectGovernor) NodeResult(ctx context.Context, sessionID, execID, callID string, content []*v1.ContentBlock, isError bool) error {
	return g.svc.NodeResult(ctx, sessionID, execID, callID, content, isError)
}

func (g *EffectGovernor) NodeReceipt(ctx context.Context, sessionID, execID string, res *v1.InvokeResult) error {
	return g.svc.NodeReceipt(ctx, sessionID, execID, res)
}
