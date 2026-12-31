package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func (s *Service) SubmitProposalJSON(ctx context.Context, sid string, raw []byte, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	p, err := v1.DecodeProposalJSON(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, p, mandatory)
}

func (s *Service) SubmitProposalProto(ctx context.Context, sid string, raw []byte, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	p, err := v1.DecodeProposalProto(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, p, mandatory)
}

func (s *Service) SubmitProposal(ctx context.Context, sid string, p *v1.Proposal, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	decoded, err := v1.ValidateProposal(p, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, decoded, mandatory)
}

// SubmitProposalWithState 复用调用方已加载的投影避免预检与事务内全量重载，并返回新提交的事件。
func (s *Service) SubmitProposalWithState(ctx context.Context, st *session.State, p *v1.Proposal, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, *CommittedProposal, error) {
	if st == nil || st.SessionID == "" || st.Seq == 0 {
		return nil, nil, ErrNotFound
	}
	// 纯状态提交在事务内随投影核对两层墓碑。若需在事务前访问外部数据，先做一次预检。
	if len(p.GetIntents()) != 0 {
		if err := s.checkSessionAccess(ctx, st); err != nil {
			return nil, nil, err
		}
	} else if !hasSessionAccess(ctx, st) {
		return nil, nil, ErrNotFound
	}
	decoded, err := v1.ValidateProposal(p, mandatory)
	if err != nil {
		return nil, nil, err
	}
	return s.submitProposalWithEvents(ctx, st.SessionID, st, decoded, mandatory)
}

func (s *Service) submitProposal(ctx context.Context, sid string, p *v1.Proposal, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	st, err := s.loadVisible(ctx, sid)
	if err != nil {
		return nil, err
	}
	res, _, err := s.submitProposalWithEvents(ctx, sid, st, p, mandatory)
	return res, err
}

func (s *Service) submitProposalWithEvents(ctx context.Context, sid string, knownSt *session.State, p *v1.Proposal, mandatory v1.MandatoryValidator) (_ *v1.SubmitProposalResponse, _ *CommittedProposal, err error) {
	if s.ProposalReceipts == nil {
		return nil, nil, ErrExecutionConfiguration
	}
	digest, err := proposalDigest(p)
	if err != nil {
		return nil, nil, err
	}
	receiptID, err := executionID("prop", sid, p.GetProposalId())
	if err != nil {
		return nil, nil, fmt.Errorf("%w: invalid session_id", ErrInvalid)
	}
	// 预留失败也可能是并行提交已经完成。只有查到正式回执才能覆盖预留错误。
	replay := func() (*v1.SubmitProposalResponse, error) {
		result, err := lookupProposal(ctx, s.ProposalReceipts, sid, receiptID, digest)
		if result == nil {
			return nil, err
		}
		if err := s.checkSessionAccess(ctx, knownSt); err != nil {
			return nil, err
		}
		return result, nil
	}
	exec := knownSt.Executions.Get(p.GetExecId())
	skipInitialReplay := exec != nil && exec.StateRev == p.GetExpectedStateRev()
	if !skipInitialReplay {
		if result, err := replay(); result != nil || err != nil {
			return result, nil, err
		}
	}

	plan, early, err := s.planEffects(ctx, knownSt, p, receiptID, digest, mandatory)
	if err == nil && early != nil {
		return early, nil, nil
	}
	if err != nil {
		if result, rerr := replay(); result != nil {
			return result, nil, nil
		} else if rerr != nil {
			return nil, nil, errors.Join(err, rerr)
		}
		return s.proposalConflict(ctx, knownSt, early, err)
	}

	span := s.Tracer.Start(tracing.ProposalCommit, tracing.Session(sid))
	defer func() { span.End(tracing.OutcomeFromError(err)) }()
	commit := &proposalPlan{
		proposal: p, receiptID: receiptID, digest: digest,
		plan: plan,
	}
	var outcome proposalOutcome
	updatedSt, committedEvents, err := s.updateExecutionWithState(ctx, sid, knownSt, func(tx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		decision, current, err := s.decideProposal(tx, stores, st, commit, span)
		outcome = current
		return decision, err
	})
	result := outcome.response
	if err == nil {
		traceProposalEffects(span, result)
		if updatedSt != nil {
			*knownSt = *updatedSt
			if len(committedEvents) == 0 && result != nil {
				err = s.checkSessionAccess(ctx, updatedSt)
			}
		}
	}
	if err != nil {
		return s.proposalConflict(ctx, updatedSt, result, err)
	}
	if len(committedEvents) == 0 {
		return result, nil, nil
	}
	return result, &CommittedProposal{events: committedEvents, seq: updatedSt.Seq, created: outcome.createdEffects}, nil
}

// 冲突正文是一次新的决策披露。预检和事务中的冲突均须退出事务后重新授权，
// 最后确认响应对应的日志头、会话和用户仍然有效。核验失败时不返回部分事实。
func (s *Service) proposalConflict(ctx context.Context, st *session.State, conflict *v1.SubmitProposalResponse, cause error) (*v1.SubmitProposalResponse, *CommittedProposal, error) {
	if !errors.Is(cause, ErrConflict) || conflict.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT || st == nil || conflict.GetFactsThrough() != st.Seq {
		return nil, nil, cause
	}
	if err := s.AuthorizeDecisionHistory(ctx, st); err != nil {
		return nil, nil, err
	}
	return conflict, nil, cause
}

// 事务外完成的预检在提交冲突后复用，事务内必须重新验证状态和版本。
type proposalPlan struct {
	proposal          *v1.Proposal
	receiptID, digest string
	plan              *effectPlan
}

// 每次事务产生独立结果。冲突重算时不能沿用上一次的回执。
type proposalOutcome struct {
	response       *v1.SubmitProposalResponse
	createdEffects []effect.Effect
}

func (s *Service) decideProposal(ctx context.Context, stores ExecutionStores, st *session.State, c *proposalPlan, span *tracing.Span) (session.Decision, proposalOutcome, error) {
	curExec := st.Executions.Get(c.proposal.GetExecId())
	atExpectedRev := curExec != nil && curExec.Active && curExec.ExecEpoch == c.proposal.GetExecEpoch() && curExec.StateRev == c.proposal.GetExpectedStateRev()
	if !atExpectedRev {
		prior, err := lookupProposal(ctx, stores.Proposals, st.SessionID, c.receiptID, c.digest)
		if err != nil || prior != nil {
			return session.Decision{}, proposalOutcome{response: prior}, err
		}
	}
	exec, err := s.proposalExecution(st, c.proposal)
	if err != nil {
		return session.Decision{}, proposalOutcome{}, err
	}
	setExecutionTrace(span, exec)
	if conflict, err := checkCommitBarrier(ctx, stores.Store.Log, st, exec, c.proposal); err != nil {
		return session.Decision{}, proposalOutcome{response: conflict}, err
	}
	if c.plan.seq != 0 && st.Seq != c.plan.seq {
		return session.Decision{}, proposalOutcome{}, ErrConflict
	}
	return s.acceptProposal(ctx, stores, st, exec, c)
}

func traceProposalEffects(span *tracing.Span, result *v1.SubmitProposalResponse) {
	if span == nil || result.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		return
	}
	ids := result.GetEffectIdsByIntent()
	for _, id := range slices.Sorted(maps.Values(ids)) {
		if len(ids) == 1 {
			span.Set(tracing.EffectID(id))
		} else {
			child := span.Child(tracing.EffectCommit)
			child.Set(tracing.EffectID(id))
			child.End(tracing.OK)
		}
	}
}

func (s *Service) proposalExecution(st *session.State, p *v1.Proposal) (*session.Execution, error) {
	if s.Store == nil || s.Store.Clock == nil {
		return nil, ErrExecutionConfiguration
	}
	return transition.ValidateExecutionForProposal(st, p, s.Store.Clock.Now())
}

func proposalDigest(p *v1.Proposal) (string, error) {
	return transition.ProposalDigest(p)
}

func lookupProposal(ctx context.Context, receipts effect.ProposalReceipts, sid, id, digest string) (*v1.SubmitProposalResponse, error) {
	row, err := receipts.GetProposalReceipt(ctx, sid, id)
	if errors.Is(err, effect.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if row.ProposalDigest != digest {
		return nil, ErrProposalConflict
	}
	result := new(v1.SubmitProposalResponse)
	if err := protojson.Unmarshal(row.ResultJSON, result); err != nil {
		return nil, fmt.Errorf("decode proposal receipt: %w", err)
	}
	return result, nil
}

func (s *Service) acceptProposal(ctx context.Context, stores ExecutionStores, st *session.State, exec *session.Execution, c *proposalPlan) (session.Decision, proposalOutcome, error) {
	var out proposalOutcome
	p := c.proposal
	if ref := p.GetNewExactSnapshotArtifactRef(); ref != "" {
		if err := s.checkSnapshotArtifact(ctx, st.SessionID, ref); err != nil {
			return session.Decision{}, out, err
		}
	}
	rows, mapping := c.plan.rows, c.plan.mapping
	// 授权依赖的工件可能在预检后被封读，使用会话事务重新核对。
	for _, ref := range c.plan.artifacts {
		if err := s.checkExecutionArtifact(ctx, st.SessionID, ref); err != nil {
			return session.Decision{}, out, err
		}
	}
	effectIDs := make([]string, 0, len(rows))
	for _, row := range rows {
		effectIDs = append(effectIDs, row.EffectID)
	}
	accepted := &v1.ProposalAccepted{
		ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, ProposalId: p.GetProposalId(), StateRev: exec.StateRev + 1,
		ConsumedSeq: p.GetConsumedSeq(), ExactSnapshot: p.GetNewExactSnapshot(), ExactSnapshotArtifactRef: p.GetNewExactSnapshotArtifactRef(),
		BizStateVersion: p.GetBizStateVersion(), EffectIds: effectIDs, ProposalSha256: c.digest,
	}
	if err := recordProposalControl(accepted, p.GetControl(), mapping, st.EffectStates); err != nil {
		return session.Decision{}, out, err
	}
	reply := &v1.SubmitProposalResponse{
		Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED, AcceptedSeq: st.Seq + 1,
		StateRev: exec.StateRev + 1, FactsThrough: st.Seq, EffectIdsByIntent: mapping,
	}
	raw, err := protojson.Marshal(reply)
	if err != nil {
		return session.Decision{}, out, err
	}
	if reply.AcceptedSeq > math.MaxInt64 {
		return session.Decision{}, out, effect.ErrInvalid
	}
	receipt := effect.ProposalReceipt{
		SessionID: st.SessionID, ProposalID: c.receiptID, ProposalDigest: c.digest, AcceptedSeq: int64(reply.AcceptedSeq), ResultJSON: raw,
	}
	var approvalEvents []*v1.Event
	createdRows, err := effect.CommitProposal(ctx, stores.Effects, stores.Proposals, receipt, rows)
	if errors.Is(err, effect.ErrProposalDigestConflict) {
		return session.Decision{}, out, ErrProposalConflict
	}
	if err != nil {
		return session.Decision{}, out, err
	}
	for i, created := range createdRows {
		if created.DispatchStage == effect.AwaitingApproval && created.SafetyProjectionProto != "" {
			var summary string
			deadline := created.CreatedAt.Add(time.Hour)
			if created.ReconcileUntil.Before(deadline) {
				deadline = created.ReconcileUntil
			}
			fields := c.plan.approvalParams[i]
			summary, err = approvalSummary(created, deadline, fields)
			if err != nil {
				return session.Decision{}, out, err
			}
			approvalEvents = append(approvalEvents, &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{
				ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, EffectId: created.EffectID, Summary: summary, Deadline: timestamppb.New(deadline),
			}}})
		}
	}
	out.response, out.createdEffects = reply, createdRows
	event := &v1.Event{
		Envelope: executionEnvelope(st, exec),
		Payload:  &v1.Event_ProposalAccepted{ProposalAccepted: accepted},
	}
	if len(c.plan.disclosures) != 0 {
		event.Envelope.Mandatory = append(event.Envelope.Mandatory, &v1.MandatoryConstraint{
			Kind: session.EffectDisclosuresConstraint, Version: 1, Value: c.plan.disclosures,
		})
	}
	wake := transition.ProposalShouldWake(len(rows), accepted.GetControlKind())
	return session.Decision{Events: append([]*v1.Event{event}, approvalEvents...), Wake: wake}, out, nil
}

func recordProposalControl(accepted *v1.ProposalAccepted, control *v1.WaitOrDone, mapping map[string]string, existing session.EffectIndex) error {
	return transition.ApplyProposalControl(accepted, control, mapping, existing)
}
