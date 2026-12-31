package service

import (
	"context"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// ExecutionEngine 是“会话、输入、提案、交互与单次定时”域的深模块接口句柄。
// 必须通过 NewExecutionEngine 构造，在构造期 Fail-Closed 校验核心日志与唤醒队列依赖。
type ExecutionEngine struct {
	svc *Service
}

// NewExecutionEngine 校验必需核心依赖后返回 ExecutionEngine。
func NewExecutionEngine(svc *Service) (*ExecutionEngine, error) {
	if err := svc.ValidateCoreDependencies(); err != nil {
		return nil, err
	}
	return &ExecutionEngine{svc: svc}, nil
}

func (e *ExecutionEngine) Load(ctx context.Context, sessionID string) (*session.State, error) {
	return e.svc.Load(ctx, sessionID)
}

func (e *ExecutionEngine) Create(ctx context.Context, req CreateRequest) (string, error) {
	return e.svc.Create(ctx, req)
}

func (e *ExecutionEngine) CreateWithReplay(ctx context.Context, req CreateRequest) (string, bool, error) {
	return e.svc.CreateWithReplay(ctx, req)
}

func (e *ExecutionEngine) Submit(ctx context.Context, sessionID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	return e.svc.Submit(ctx, sessionID, input)
}

func (e *ExecutionEngine) SubmitWithID(ctx context.Context, sessionID, inputID string, input []*v1.ContentBlock) (*SubmitResult, error) {
	return e.svc.SubmitWithID(ctx, sessionID, inputID, input)
}

func (e *ExecutionEngine) SubmitDelegated(ctx context.Context, sessionID, inputID string, input []*v1.ContentBlock, copies []*v1.ArtifactCopied) (*SubmitResult, error) {
	return e.svc.SubmitDelegated(ctx, sessionID, inputID, input, copies)
}

func (e *ExecutionEngine) InputStatus(ctx context.Context, sessionID, inputID string) (InputStatus, error) {
	return e.svc.InputStatus(ctx, sessionID, inputID)
}

func (e *ExecutionEngine) InterruptExecution(ctx context.Context, sessionID, execID, by string) error {
	return e.svc.InterruptExecution(ctx, sessionID, execID, by)
}

func (e *ExecutionEngine) Close(ctx context.Context, sessionID, by, reason string) error {
	return e.svc.Close(ctx, sessionID, by, reason)
}

func (e *ExecutionEngine) BuildDecideRequest(ctx context.Context, st *session.State, execID string, options ...DecideOptions) (*v1.DecideRequest, error) {
	return e.svc.BuildDecideRequest(ctx, st, execID, options...)
}

func (e *ExecutionEngine) SubmitProposal(ctx context.Context, sid string, p *v1.Proposal, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	return e.svc.SubmitProposal(ctx, sid, p, mandatory)
}

func (e *ExecutionEngine) SubmitProposalWithState(ctx context.Context, st *session.State, p *v1.Proposal, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, *CommittedProposal, error) {
	return e.svc.SubmitProposalWithState(ctx, st, p, mandatory)
}

func (e *ExecutionEngine) RespondInteraction(ctx context.Context, sessionID string, req InteractionResponse) error {
	return e.svc.RespondInteraction(ctx, sessionID, req)
}

func (e *ExecutionEngine) CreateSchedule(ctx context.Context, sessionID string, req CreateScheduleRequest) (*session.Schedule, error) {
	return e.svc.CreateSchedule(ctx, sessionID, req)
}

func (e *ExecutionEngine) ListSchedules(ctx context.Context, sessionID string) ([]*session.Schedule, error) {
	return e.svc.ListSchedules(ctx, sessionID)
}

func (e *ExecutionEngine) CancelSchedule(ctx context.Context, sessionID, scheduleID, by string) error {
	return e.svc.CancelSchedule(ctx, sessionID, scheduleID, by)
}

func (e *ExecutionEngine) FireSchedule(ctx context.Context, st *session.State, scheduleID string) error {
	return e.svc.FireSchedule(ctx, st, scheduleID)
}
