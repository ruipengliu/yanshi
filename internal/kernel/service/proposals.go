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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/spi/storage"
)

func (s *Service) SubmitProposalJSON(ctx context.Context, sid string, raw []byte, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	p, err := v1.DecodeProposalJSON(raw, mandatory)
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

// SubmitProposalWithState 复用调用方已加载的投影避免预检与事务内全量重载，并显式返回最新投影与新提交的事件。
func (s *Service) SubmitProposalWithState(ctx context.Context, st *session.State, p *v1.Proposal, mandatory v1.MandatoryValidator) (*session.State, *v1.SubmitProposalResponse, *CommittedProposal, error) {
	if st == nil || st.SessionID == "" || st.Seq == 0 {
		return st, nil, nil, ErrNotFound
	}
	// 纯状态提交在事务内随投影核对两层墓碑。若需在事务前访问外部数据，先做一次预检。
	if len(p.GetIntents()) != 0 {
		if err := s.checkSessionAccess(ctx, st); err != nil {
			return st, nil, nil, err
		}
	} else if !hasSessionAccess(ctx, st) {
		return st, nil, nil, ErrNotFound
	}
	decoded, err := v1.ValidateProposal(p, mandatory)
	if err != nil {
		return st, nil, nil, err
	}
	return s.submitProposalWithEvents(ctx, st.SessionID, st, decoded, mandatory)
}

func (s *Service) submitProposal(ctx context.Context, sid string, p *v1.Proposal, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	st, err := s.loadVisible(ctx, sid)
	if err != nil {
		return nil, err
	}
	_, res, _, err := s.submitProposalWithEvents(ctx, sid, st, p, mandatory)
	return res, err
}

func (s *Service) submitProposalWithEvents(ctx context.Context, sid string, knownSt *session.State, p *v1.Proposal, mandatory v1.MandatoryValidator) (_ *session.State, _ *v1.SubmitProposalResponse, _ *CommittedProposal, err error) {
	if s.ProposalReceipts == nil {
		return knownSt, nil, nil, ErrExecutionConfiguration
	}
	digest, err := core.ProposalDigest(p)
	if err != nil {
		return knownSt, nil, nil, err
	}
	receiptID, err := executionID("prop", sid, p.GetProposalId())
	if err != nil {
		return knownSt, nil, nil, fmt.Errorf("%w: invalid session_id", ErrInvalid)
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
			return knownSt, result, nil, err
		}
	}

	plan, early, err := s.planEffects(ctx, knownSt, p, receiptID, digest, mandatory)
	if err == nil && early != nil {
		return knownSt, early, nil, nil
	}
	if err != nil {
		if result, rerr := replay(); result != nil {
			return knownSt, result, nil, nil
		} else if rerr != nil {
			return knownSt, nil, nil, errors.Join(err, rerr)
		}
		res, cp, cerr := s.proposalConflict(ctx, knownSt, early, err)
		return knownSt, res, cp, cerr
	}

	span := s.Tracer.Start(tracing.ProposalCommit, tracing.Session(sid))
	defer func() { span.End(tracing.OutcomeFromError(err)) }()
	commit := &proposalPlan{
		proposal: p, receiptID: receiptID, digest: digest,
		plan: plan,
	}
	var outcome proposalOutcome
	updatedSt, committedEvents, err := s.updateExecutionWithState(ctx, sid, knownSt, func(tx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		plan, current, err := s.decideProposal(tx, view, st, commit, span)
		outcome = current
		return plan, err
	})
	result := outcome.response
	nextSt := knownSt
	if err == nil {
		traceProposalEffects(span, result)
		if updatedSt != nil {
			nextSt = updatedSt
			if len(committedEvents) == 0 && result != nil {
				err = s.checkSessionAccess(ctx, updatedSt)
			}
		}
	}
	if err != nil {
		if errors.Is(err, storage.ErrProposalDigestConflict) {
			err = ErrProposalConflict
		}
		res, cp, cerr := s.proposalConflict(ctx, updatedSt, result, err)
		return knownSt, res, cp, cerr
	}
	if len(committedEvents) == 0 {
		return nextSt, result, nil, nil
	}
	return nextSt, result, &CommittedProposal{events: committedEvents, seq: nextSt.Seq, created: outcome.createdEffects}, nil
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

func (s *Service) decideProposal(ctx context.Context, view storage.SessionView, st *session.State, c *proposalPlan, span *tracing.Span) (txPlan, proposalOutcome, error) {
	curExec := st.Executions.Get(c.proposal.GetExecId())
	atExpectedRev := curExec != nil && curExec.Active && curExec.ExecEpoch == c.proposal.GetExecEpoch() && curExec.StateRev == c.proposal.GetExpectedStateRev()
	if !atExpectedRev {
		prior, err := lookupProposalInView(ctx, view, c.receiptID, c.digest)
		if err != nil || prior != nil {
			return txPlan{}, proposalOutcome{response: prior}, err
		}
	}
	exec, err := s.proposalExecution(st, c.proposal)
	if err != nil {
		return txPlan{}, proposalOutcome{}, err
	}
	setExecutionTrace(span, exec)
	if conflict, err := checkCommitBarrier(st, exec, c.proposal, func(after uint64, limit int) ([]*v1.Event, error) {
		return s.Store.ReadHistoryPageInTx(ctx, st.SessionID, view, after, limit)
	}); err != nil {
		return txPlan{}, proposalOutcome{response: conflict}, err
	}
	if c.plan.seq != 0 && st.Seq != c.plan.seq {
		return txPlan{}, proposalOutcome{}, ErrConflict
	}
	return s.acceptProposal(ctx, view, st, exec, c)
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
	return core.ValidateExecutionForProposal(st, p, s.Store.Clock.Now())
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

func lookupProposalInView(ctx context.Context, view storage.SessionView, id, digest string) (*v1.SubmitProposalResponse, error) {
	row, err := view.GetProposalReceipt(ctx, id)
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

func (s *Service) acceptProposal(ctx context.Context, view storage.SessionView, st *session.State, exec *session.Execution, c *proposalPlan) (txPlan, proposalOutcome, error) {
	var out proposalOutcome
	p := c.proposal
	if ref := p.GetNewExactSnapshotArtifactRef(); ref != "" {
		if err := checkSnapshotArtifactInTx(ctx, view, ref); err != nil {
			return txPlan{}, out, err
		}
	}
	rows, mapping := c.plan.rows, c.plan.mapping
	// 授权依赖的工件可能在预检后被封读，通过封闭 SessionView 在事务内重新核对。
	for _, ref := range c.plan.artifacts {
		if err := checkExecutionArtifactInTx(ctx, view, ref); err != nil {
			return txPlan{}, out, err
		}
	}
	now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
	createdRows := make([]effect.Effect, len(rows))
	effectIDs := make([]string, 0, len(rows))
	for i, row := range rows {
		initialized, err := effect.InitializeEffect(row, now)
		if err != nil {
			return txPlan{}, out, err
		}
		createdRows[i] = initialized
		effectIDs = append(effectIDs, initialized.EffectID)
	}
	accepted := &v1.ProposalAccepted{
		ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, ProposalId: p.GetProposalId(), StateRev: exec.StateRev + 1,
		ConsumedSeq: p.GetConsumedSeq(), ExactSnapshot: p.GetNewExactSnapshot(), ExactSnapshotArtifactRef: p.GetNewExactSnapshotArtifactRef(),
		BizStateVersion: p.GetBizStateVersion(), EffectIds: effectIDs, ProposalSha256: c.digest,
		HasOutput: slices.ContainsFunc(p.GetIntents(), func(in *v1.EffectIntent) bool { return in.GetKind() == v1.EffectKind_EFFECT_KIND_OUTPUT }),
	}
	if err := core.ApplyProposalControl(accepted, p.GetControl(), mapping, st.EffectStates); err != nil {
		return txPlan{}, out, err
	}
	approvals := make([]core.ProposalApprovalSpec, 0, len(createdRows))
	for i, created := range createdRows {
		if created.DispatchStage == effect.AwaitingApproval && created.SafetyProjectionProto != "" {
			deadline := created.CreatedAt.Add(time.Hour)
			if created.ReconcileUntil.Before(deadline) {
				deadline = created.ReconcileUntil
			}
			summary, err := core.FormatApprovalSummary(effectRecord(created), deadline, c.plan.approvalParams[i])
			if err != nil {
				return txPlan{}, out, err
			}
			approvals = append(approvals, core.ProposalApprovalSpec{
				EffectID: created.EffectID,
				Summary:  summary,
				Deadline: deadline,
			})
		}
	}
	decision, reply := core.PlanProposalAcceptance(st, exec, accepted, c.plan.disclosures, approvals)
	reply.EffectIdsByIntent = mapping
	raw, err := protojson.Marshal(reply)
	if err != nil {
		return txPlan{}, out, err
	}
	if reply.AcceptedSeq > math.MaxInt64 {
		return txPlan{}, out, effect.ErrInvalid
	}
	receipt := effect.ProposalReceipt{
		SessionID: st.SessionID, ProposalID: c.receiptID, ProposalDigest: c.digest,
		AcceptedSeq: int64(reply.AcceptedSeq), ResultJSON: raw, CreatedAt: now,
	}
	out.response, out.createdEffects = reply, createdRows
	return txPlan{
		Decision: session.DecisionFromCore(decision),
		Proposal: &storage.ProposalCommit{Receipt: receipt, Effects: createdRows},
	}, out, nil
}

// CommittedProposal 仅在本次写入了新事件时返回。调用方只在同一步派发使用新建的效果，
// 不把账本行复制到会话投影。投影改变、回执重放或接管时必须回源读取。
type CommittedProposal struct {
	events  []*v1.Event
	seq     uint64
	created []effect.Effect
}

// Events 与投影只读共享。重放命中回执时无新事件。
func (c *CommittedProposal) Events() []*v1.Event {
	if c == nil {
		return nil
	}
	return c.events
}

// TakeReadyEffect 单次消费当前提交的提示，不能代替派发授权和事务内复查。
func (c *CommittedProposal) TakeReadyEffect(st *session.State, id string) (effect.Effect, bool) {
	if c != nil && st != nil && st.Seq == c.seq && id != "" {
		for i := range c.created {
			row := &c.created[i]
			if row.EffectID == id && row.SessionID == st.SessionID && row.DispatchStage == effect.Ready {
				result := *row
				*row = effect.Effect{}
				return result, true
			}
		}
	}
	return effect.Effect{}, false
}
