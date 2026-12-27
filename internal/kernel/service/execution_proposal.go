package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ruipengliu/yanshi/api/jcs"
	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

func (s *Service) SubmitProposalJSON(ctx context.Context, sid string, raw []byte, mandatory v2.MandatoryValidator) (*v2.SubmitProposalResponse, error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return nil, err
	}
	p, err := v2.DecodeProposalJSON(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, nil, p, mandatory)
}

func (s *Service) SubmitProposalProto(ctx context.Context, sid string, raw []byte, mandatory v2.MandatoryValidator) (*v2.SubmitProposalResponse, error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return nil, err
	}
	p, err := v2.DecodeProposalProto(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, nil, p, mandatory)
}

func (s *Service) SubmitProposal(ctx context.Context, sid string, p *v2.Proposal, mandatory v2.MandatoryValidator) (*v2.SubmitProposalResponse, error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return nil, err
	}
	raw, err := proto.Marshal(p)
	if err != nil {
		return nil, err
	}
	decoded, err := v2.DecodeProposalProto(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, nil, decoded, mandatory)
}

// SubmitProposalWithState 复用调用方已加载的投影避免预检与事务内全量重载，并返回新提交的事件。
func (s *Service) SubmitProposalWithState(ctx context.Context, st *session.State, p *v2.Proposal, mandatory v2.MandatoryValidator) (*v2.SubmitProposalResponse, []*v2.Event, error) {
	if st == nil || st.SessionID == "" {
		return nil, nil, ErrNotFound
	}
	raw, err := proto.Marshal(p)
	if err != nil {
		return nil, nil, err
	}
	decoded, err := v2.DecodeProposalProto(raw, mandatory)
	if err != nil {
		return nil, nil, err
	}
	return s.submitProposalWithEvents(ctx, st.SessionID, st, decoded, mandatory)
}

func (s *Service) submitProposal(ctx context.Context, sid string, knownSt *session.State, p *v2.Proposal, mandatory v2.MandatoryValidator) (*v2.SubmitProposalResponse, error) {
	res, _, err := s.submitProposalWithEvents(ctx, sid, knownSt, p, mandatory)
	return res, err
}

func (s *Service) submitProposalWithEvents(ctx context.Context, sid string, knownSt *session.State, p *v2.Proposal, mandatory v2.MandatoryValidator) (_ *v2.SubmitProposalResponse, _ []*v2.Event, err error) {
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
	replay := func(reserveErr error) (*v2.SubmitProposalResponse, []*v2.Event, error) {
		result, err := lookupProposal(ctx, s.ProposalReceipts, sid, receiptID, digest)
		if result == nil {
			if reserveErr != nil {
				err = errors.Join(reserveErr, err)
			}
			return nil, nil, err
		}
		if err := s.checkExecutionDeletion(ctx, sid); err != nil {
			return nil, nil, err
		}
		return result, nil, nil
	}
	hasKnown := knownSt != nil && knownSt.SessionID == sid && knownSt.Created != nil && knownSt.Seq > 0
	skipInitialReplay := false
	if hasKnown {
		if exec := knownSt.Executions.Get(p.GetExecId()); exec != nil && exec.StateRev == p.GetExpectedStateRev() {
			skipInitialReplay = true
		}
	}
	if !skipInitialReplay {
		if result, evs, err := replay(nil); result != nil || err != nil {
			return result, evs, err
		}
	}

	if err := s.precheckProposalSummaries(ctx, sid, p.GetSummaries()); err != nil {
		if skipInitialReplay {
			if result, evs, rerr := replay(nil); result != nil || rerr != nil {
				return result, evs, rerr
			}
		}
		return nil, nil, err
	}

	preflight, earlyConflict, err := s.precheckProposalDisclosureWithState(ctx, knownSt, sid, p, digest, mandatory)
	if err != nil {
		if skipInitialReplay {
			if result, evs, rerr := replay(nil); result != nil || rerr != nil {
				return result, evs, rerr
			}
		}
		return earlyConflict, nil, err
	}
	requests, funded, err := s.reserveProposalBudget(ctx, knownSt, sid, p, receiptID, digest, preflight)
	if err != nil {
		return replay(err)
	}
	fenceID, err := executionID("prop", sid, "budget_rejected", receiptID, digest)
	if err != nil {
		return nil, nil, err
	}

	span := s.Tracer.Start(tracing.ProposalCommit, tracing.Session(sid))
	defer func() { span.End(model.TraceOutcome(err)) }()
	commit := &proposalCommit{
		proposal: p, receiptID: receiptID, digest: digest, fenceID: fenceID,
		preflight: preflight, requests: requests, funded: funded,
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
			for _, created := range outcome.createdEffects {
				if created.DispatchStage == effect.Ready {
					updatedSt.CacheReadyEffect(created.EffectID, created)
				}
			}
			if knownSt != nil {
				*knownSt = *updatedSt
			}
		}
	}
	if len(requests) > 0 && (outcome.rejected || errors.Is(err, ErrProposalConflict) || (err == nil && result != nil)) {
		err = errors.Join(err, s.releaseRejectedBudget(context.WithoutCancel(ctx), sid, receiptID, fenceID, digest, result, requests))
	}
	if len(outcome.published) > 0 && s.RevocationChecker != nil && !errors.Is(err, session.ErrGone) {
		err = s.recheckProposalSummaries(context.WithoutCancel(ctx), sid, receiptID, digest, outcome.published, err)
	}
	if err != nil && (result == nil || result.GetStatus() != v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT || !errors.Is(err, ErrConflict)) {
		return nil, nil, err
	}
	if err == nil {
		return result, committedEvents, nil
	}
	return result, nil, err
}

// 事务外完成的预检和预算预留在提交冲突后复用，事务内必须重新验证状态和版本。
type proposalCommit struct {
	proposal                   *v2.Proposal
	receiptID, digest, fenceID string
	preflight                  *proposalDisclosure
	requests                   []usage.BudgetReserveRequest
	funded                     bool
}

// 每次事务产生独立结果。冲突重算时不能沿用上一次的回执、退款判定或摘要列表。
type proposalOutcome struct {
	response       *v2.SubmitProposalResponse
	published      []publishedSummary
	createdEffects []effect.Effect
	rejected       bool
}

func (s *Service) decideProposal(ctx context.Context, stores ExecutionStores, st *session.State, c *proposalCommit, span *tracing.Span) (session.Decision, proposalOutcome, error) {
	curExec := st.Executions.Get(c.proposal.GetExecId())
	atExpectedRev := curExec != nil && curExec.Active && curExec.ExecEpoch == c.proposal.GetExecEpoch() && curExec.StateRev == c.proposal.GetExpectedStateRev()
	if !atExpectedRev {
		prior, err := lookupProposal(ctx, stores.Proposals, st.SessionID, c.receiptID, c.digest)
		if err != nil || prior != nil {
			return session.Decision{}, proposalOutcome{response: prior}, err
		}
	}
	if len(c.requests) > 0 {
		fence, err := lookupProposal(ctx, stores.Proposals, st.SessionID, c.fenceID, c.digest)
		if err != nil || fence != nil {
			return session.Decision{}, proposalOutcome{rejected: fence != nil}, errors.Join(err, ErrConflict)
		}
	}
	if !c.funded {
		return session.Decision{}, proposalOutcome{rejected: true}, usage.ErrBudgetExceeded
	}
	exec, err := s.proposalExecution(st, c.proposal)
	if err != nil {
		return session.Decision{}, proposalOutcome{rejected: true}, err
	}
	setExecutionTrace(span, exec)
	if conflict, err := checkCommitBarrier(ctx, stores.Store.Log, st, exec, c.proposal); err != nil {
		return session.Decision{}, proposalOutcome{response: conflict, rejected: errors.Is(err, ErrConflict)}, err
	}
	if c.preflight != nil && st.Seq != c.preflight.seq {
		return session.Decision{}, proposalOutcome{rejected: true}, ErrConflict
	}
	decision, out, err := s.acceptProposal(ctx, stores, st, exec, c)
	out.rejected = errors.Is(err, ErrConflict) || errors.Is(err, ErrInvalid) || errors.Is(err, effect.ErrInvalid) ||
		errors.Is(err, effect.ErrConflict) || errors.Is(err, artifact.ErrNotFound) || errors.Is(err, usage.ErrBudgetConflict) || errors.Is(err, policy.ErrDenied)
	return decision, out, err
}

func traceProposalEffects(span *tracing.Span, result *v2.SubmitProposalResponse) {
	if span == nil || result.GetStatus() != v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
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

func (s *Service) proposalExecution(st *session.State, p *v2.Proposal) (*session.Execution, error) {
	exec := st.Executions.Get(p.GetExecId())
	if st.Closed != nil || exec == nil || !exec.Active || exec.ExecEpoch != p.GetExecEpoch() ||
		!executionSourceRunOpen(st, exec) ||
		exec.StateRev != p.GetExpectedStateRev() || exec.StateRev == math.MaxUint64 ||
		p.GetConsumedSeq() < exec.ConsumedSeq || p.GetConsumedSeq() > st.Seq {
		return nil, ErrConflict
	}
	if exec.Status == session.ExecutionWaiting {
		if s.Store.Clock == nil {
			return nil, ErrExecutionConfiguration
		}
		if ready, _ := exec.ReadyToResume(st, s.Store.Clock.Now()); !ready {
			return nil, ErrConflict
		}
	}
	return exec, nil
}

func proposalDigest(p *v2.Proposal) (string, error) {
	normalized := proto.CloneOf(p)
	seen := make(map[string]bool, len(normalized.GetIntents()))
	for _, intent := range normalized.GetIntents() {
		id := intent.GetIntentId()
		if seen[id] {
			return "", fmt.Errorf("%w: duplicate intent_id", ErrInvalid)
		}
		seen[id] = true
		if len(intent.GetParamsJson()) > 0 {
			canonical, err := jcs.Canonicalize(intent.GetParamsJson())
			if err != nil {
				return "", err
			}
			intent.ParamsJson = canonical
		}
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(normalized)
	if err != nil {
		return "", err
	}
	return sha256Hex(raw), nil
}

func lookupProposal(ctx context.Context, receipts effect.ProposalReceipts, sid, id, digest string) (*v2.SubmitProposalResponse, error) {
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
	result := new(v2.SubmitProposalResponse)
	if err := protojson.Unmarshal(row.ResultJSON, result); err != nil {
		return nil, fmt.Errorf("decode proposal receipt: %w", err)
	}
	return result, nil
}

func (s *Service) acceptProposal(ctx context.Context, stores ExecutionStores, st *session.State, exec *session.Execution, c *proposalCommit) (session.Decision, proposalOutcome, error) {
	var out proposalOutcome
	p := c.proposal
	if len(p.GetNewExactSnapshot()) > session.MaxExactSnapshotBytes ||
		(len(p.GetNewExactSnapshot()) > 0 && p.GetNewExactSnapshotArtifactRef() != "") {
		return session.Decision{}, out, ErrInvalid
	}
	if ref := p.GetNewExactSnapshotArtifactRef(); ref != "" {
		if err := s.checkSnapshotArtifact(ctx, st.SessionID, ref); err != nil {
			return session.Decision{}, out, err
		}
	}
	rows, mapping, charges, err := s.planEffects(ctx, st, exec, p, c.digest, c.preflight)
	if err != nil {
		return session.Decision{}, out, err
	}
	if !slices.EqualFunc(charges, c.requests, func(a, b usage.BudgetReserveRequest) bool {
		return a.BudgetReservationKey == b.BudgetReservationKey && a.Amount == b.Amount && a.SessionID == b.SessionID
	}) {
		return session.Decision{}, out, usage.ErrBudgetConflict
	}
	effectIDs := make([]string, 0, len(rows))
	for _, row := range rows {
		effectIDs = append(effectIDs, row.EffectID)
	}
	accepted := &v2.ProposalAccepted{
		ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, ProposalId: p.GetProposalId(), StateRev: exec.StateRev + 1,
		ConsumedSeq: p.GetConsumedSeq(), ExactSnapshot: p.GetNewExactSnapshot(), ExactSnapshotArtifactRef: p.GetNewExactSnapshotArtifactRef(),
		BizStateVersion: p.GetBizStateVersion(), EffectIds: effectIDs, ProposalSha256: c.digest,
	}
	if err := recordProposalControl(accepted, p.GetControl(), mapping, st.EffectStates); err != nil {
		return session.Decision{}, out, err
	}
	summaryEvents, pending, err := s.recordProposalSummaries(ctx, stores.Summaries, st, exec, p.GetSummaries())
	if err != nil {
		return session.Decision{}, out, err
	}
	reply := &v2.SubmitProposalResponse{
		Status: v2.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED, AcceptedSeq: st.Seq + 1,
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
	var approvalEvents []*v2.Event
	var createdRows []effect.Effect
	var receiptSaved bool
	if len(rows) > 0 {
		if batcher, ok := stores.Effects.(interface {
			CreateWithProposalReceipt(context.Context, effect.ProposalReceipts, []effect.Effect, effect.ProposalReceipt) ([]effect.Effect, effect.ProposalReceipt, error)
		}); ok {
			createdRows, _, err = batcher.CreateWithProposalReceipt(ctx, stores.Proposals, rows, receipt)
			if err != nil {
				if errors.Is(err, effect.ErrProposalDigestConflict) {
					return session.Decision{}, out, ErrProposalConflict
				}
				return session.Decision{}, out, err
			}
			receiptSaved = true
		}
	}
	if !receiptSaved {
		if len(rows) > 1 {
			if batcher, ok := stores.Effects.(interface {
				CreateMany(context.Context, []effect.Effect) ([]effect.Effect, error)
			}); ok {
				createdRows, err = batcher.CreateMany(ctx, rows)
				if err != nil {
					return session.Decision{}, out, err
				}
			}
		}
		if createdRows == nil && len(rows) > 0 {
			createdRows = make([]effect.Effect, 0, len(rows))
			for _, row := range rows {
				created, err := stores.Effects.Create(ctx, row)
				if err != nil {
					return session.Decision{}, out, err
				}
				createdRows = append(createdRows, created)
			}
		}
		if _, err := stores.Proposals.PutProposalReceipt(ctx, receipt); err != nil {
			if errors.Is(err, effect.ErrProposalDigestConflict) {
				return session.Decision{}, out, ErrProposalConflict
			}
			return session.Decision{}, out, err
		}
	}
	for i, created := range createdRows {
		if created.DispatchStage == effect.AwaitingApproval && created.SafetyProjectionProto != "" {
			var summary string
			deadline := created.CreatedAt.Add(time.Hour)
			if created.ReconcileUntil.Before(deadline) {
				deadline = created.ReconcileUntil
			}
			fields := c.preflight.intents[p.Intents[i].IntentId].binding.ApprovalParams
			summary, err = approvalSummary(created, deadline, fields)
			if err != nil {
				return session.Decision{}, out, err
			}
			approvalEvents = append(approvalEvents, &v2.Event{Payload: &v2.Event_ApprovalRequested{ApprovalRequested: &v2.ApprovalRequested{
				ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, EffectId: created.EffectID, Summary: summary, Deadline: timestamppb.New(deadline),
			}}})
		}
	}
	out.response, out.published, out.createdEffects = reply, pending, createdRows
	event := &v2.Event{
		Envelope: executionEnvelope(st, exec),
		Payload:  &v2.Event_ProposalAccepted{ProposalAccepted: accepted},
	}
	if c.preflight != nil {
		disclosures := make(map[string][]byte, len(rows))
		for intentID, id := range mapping {
			raw, err := json.Marshal(c.preflight.intents[intentID].binding)
			if err != nil {
				return session.Decision{}, out, err
			}
			disclosures[id] = raw
		}
		data, err := json.Marshal(disclosures)
		if err != nil {
			return session.Decision{}, out, err
		}
		event.Envelope.Mandatory = append(event.Envelope.Mandatory, &v2.MandatoryConstraint{Kind: session.EffectDisclosuresConstraint, Version: 1, Value: data})
	}
	kind := accepted.GetControlKind()
	wake := len(rows) > 0 || kind == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE ||
		kind == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER
	return session.Decision{Events: append(append([]*v2.Event{event}, summaryEvents...), approvalEvents...), Wake: wake}, out, nil
}

func recordProposalControl(accepted *v2.ProposalAccepted, control *v2.WaitOrDone, mapping map[string]string, existing session.EffectIndex) error {
	switch control.GetKind() {
	case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE:
		accepted.ControlKind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE
	case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS:
		accepted.ControlKind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
		ids := control.GetEffectIds()
		explicit := len(ids) != 0
		if !explicit {
			ids = accepted.GetEffectIds()
		}
		if len(ids) == 0 {
			return fmt.Errorf("%w: wait requires effects", ErrInvalid)
		}
		newEffects := make(map[string]bool, len(accepted.GetEffectIds()))
		for _, effect := range accepted.GetEffectIds() {
			newEffects[effect] = true
		}
		seen := make(map[string]bool, len(ids))
		for _, id := range ids {
			if mapped, ok := mapping[id]; ok && explicit {
				id = mapped
			}
			if _, ok := existing.Lookup(id); id == "" || (!ok && !newEffects[id]) {
				return fmt.Errorf("%w: invalid wait effect %q", ErrInvalid, id)
			}
			if !seen[id] {
				seen[id] = true
				accepted.WaitEffectIds = append(accepted.WaitEffectIds, id)
			}
		}
	case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER:
		at := control.GetResumeAt()
		if at.CheckValid() != nil || at.AsTime().IsZero() {
			return fmt.Errorf("%w: wait requires valid resume_at", ErrInvalid)
		}
		accepted.ControlKind, accepted.ResumeAt = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER, at
	case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE:
		accepted.ControlKind = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
	case v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL:
		accepted.ControlKind, accepted.FailureCode = v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, control.GetFailureCode()
	default:
		return fmt.Errorf("%w: unknown proposal control", ErrInvalid)
	}
	return nil
}
