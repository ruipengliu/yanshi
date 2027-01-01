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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/transition"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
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
	digest, err := transition.ProposalDigest(p)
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
	if conflict, err := checkCommitBarrierInTx(ctx, s.Store, view, st, exec, c.proposal); err != nil {
		return txPlan{}, proposalOutcome{response: conflict}, err
	}
	if c.plan.seq != 0 && st.Seq != c.plan.seq {
		return txPlan{}, proposalOutcome{}, ErrConflict
	}
	return s.acceptProposal(ctx, st, exec, c)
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

func (s *Service) acceptProposal(ctx context.Context, st *session.State, exec *session.Execution, c *proposalPlan) (txPlan, proposalOutcome, error) {
	var out proposalOutcome
	p := c.proposal
	if ref := p.GetNewExactSnapshotArtifactRef(); ref != "" {
		if err := s.checkSnapshotArtifact(ctx, st.SessionID, ref); err != nil {
			return txPlan{}, out, err
		}
	}
	rows, mapping := c.plan.rows, c.plan.mapping
	// 授权依赖的工件可能在预检后被封读，使用会话事务重新核对。
	for _, ref := range c.plan.artifacts {
		if err := s.checkExecutionArtifact(ctx, st.SessionID, ref); err != nil {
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
	}
	if err := transition.ApplyProposalControl(accepted, p.GetControl(), mapping, st.EffectStates); err != nil {
		return txPlan{}, out, err
	}
	approvals := make([]transition.ProposalApprovalSpec, 0, len(createdRows))
	for i, created := range createdRows {
		if created.DispatchStage == effect.AwaitingApproval && created.SafetyProjectionProto != "" {
			deadline := created.CreatedAt.Add(time.Hour)
			if created.ReconcileUntil.Before(deadline) {
				deadline = created.ReconcileUntil
			}
			summary, err := approvalSummary(created, deadline, c.plan.approvalParams[i])
			if err != nil {
				return txPlan{}, out, err
			}
			approvals = append(approvals, transition.ProposalApprovalSpec{
				EffectID: created.EffectID,
				Summary:  summary,
				Deadline: deadline,
			})
		}
	}
	decision, reply := transition.PlanProposalAcceptance(st, exec, accepted, c.plan.disclosures, approvals)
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
		Decision: decision,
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

// EffectPolicy 由受信目录和披露裁决提供，意图不能声明自身的审批或重投权限。
type EffectPolicy struct {
	ExitKind                policy.ExitKind
	LocalDestination        bool
	DestinationBusinessLine string
	AllowedDestinations     []string
	AllowUntrusted          bool
	AdapterID               string
	PolicyVersion           string
	Operation               string
	ReceiverID              string
	Capability              *v1.AdapterCapabilitySpec
	AllowWithoutApproval    bool
	RequiredParams          []string
	// Preparer 仅供事务外、经授权的参数披露。Prepared 是可信本地纯计算的结果，
	// 不得由策略覆盖层设置，也不能和外部调用同时存在。
	Preparer       effect.Preparer
	Prepared       *v1.PrepareResponse
	ReconcileUntil time.Time
}

// EffectPolicyResolver 根据 Session 权限、当前授权和输入标签裁定能力与目的端。
type EffectPolicyResolver func(context.Context, *session.State, *v1.EffectIntent) (EffectPolicy, error)

// effectPlan 是事务外授权与命令绑定的结果。计划中不保留适配器回调。
// 只有相同会话版本可以消费计划，事务冲突重试不能再次向外披露参数。
type effectPlan struct {
	seq            uint64
	rows           []effect.Effect
	mapping        map[string]string
	approvalParams [][]string
	disclosures    []byte
	artifacts      []string
}

func (s *Service) planEffects(ctx context.Context, st *session.State, p *v1.Proposal, receiptID, digest string, mandatory v1.MandatoryValidator) (*effectPlan, *v1.SubmitProposalResponse, error) {
	if len(p.GetIntents()) == 0 {
		return &effectPlan{}, nil, nil
	}
	if s.Store == nil || s.Store.Log == nil || s.Store.Clock == nil {
		return nil, nil, ErrExecutionConfiguration
	}
	if err := txscope.RequireOutside(ctx); err != nil {
		return nil, nil, errors.Join(policy.ErrDenied, err)
	}
	exec, err := s.proposalExecution(st, p)
	if err != nil {
		return nil, nil, err
	}
	if conflict, err := checkCommitBarrier(ctx, s.Store.History(), st, exec, p); err != nil {
		return nil, conflict, err
	}
	checked, err := s.checkProposalIntents(ctx, st, exec, p, digest, mandatory)
	if err != nil {
		return nil, nil, err
	}
	// 当前执行版本不能证明提案 ID 从未使用过。首次披露准备参数前查正式回执，
	// 对同一 ID 的并发提交由后续版本复查和账本唯一约束继续裁决。
	if slices.ContainsFunc(checked, func(item checkedDisclosure) bool { return item.rules.Preparer != nil }) {
		prior, err := lookupProposal(ctx, s.ProposalReceipts, st.SessionID, receiptID, digest)
		if err != nil {
			return nil, nil, err
		}
		if prior != nil {
			if err := s.checkSessionAccess(ctx, st); err != nil {
				return nil, nil, err
			}
			return nil, prior, nil
		}
	}
	plan, err := s.bindEffects(ctx, st, exec, p, checked)
	return plan, nil, err
}

func (s *Service) bindEffects(ctx context.Context, st *session.State, exec *session.Execution, p *v1.Proposal, checked []checkedDisclosure) (*effectPlan, error) {
	plan := &effectPlan{
		seq: st.Seq, rows: make([]effect.Effect, len(checked)),
		mapping: make(map[string]string, len(checked)), approvalParams: make([][]string, len(checked)),
	}
	ids := make([]string, len(checked))
	for i, item := range checked {
		ids[i] = item.effectID
		plan.mapping[p.Intents[i].IntentId] = item.effectID
	}
	if err := transition.ApplyProposalControl(&v1.ProposalAccepted{EffectIds: ids}, p.GetControl(), plan.mapping, st.EffectStates); err != nil {
		return nil, err
	}
	// 所有本地校验先结束。第二轮才允许外部 Prepare，行序始终与提案一致。
	bindings := make(map[string][]byte, len(checked))
	for _, remote := range []bool{false, true} {
		for i, item := range checked {
			if (item.rules.Preparer != nil) != remote {
				continue
			}
			intent := p.Intents[i]
			if remote {
				if err := s.prepareCommand(ctx, st, intent, &item); err != nil {
					return nil, err
				}
			}
			row, err := s.planEffect(ctx, st, exec.ExecID, p.GetProposalId(), intent, item)
			if err != nil {
				return nil, err
			}
			raw, err := encodeDisclosure(st, row.EffectID, item.binding)
			if err != nil {
				return nil, err
			}
			bindings[row.EffectID] = raw
			plan.approvalParams[i] = item.binding.ApprovalParams
			plan.artifacts = append(plan.artifacts, item.binding.ArtifactRefs...)
			plan.rows[i] = row
		}
	}
	slices.Sort(plan.artifacts)
	plan.artifacts = slices.Compact(plan.artifacts)
	var err error
	plan.disclosures, err = json.Marshal(bindings)
	return plan, err
}

func proposalEffectID(sid string, p *v1.Proposal, intent *v1.EffectIntent) (string, error) {
	return executionID("eff", sid, p.GetProposalId(), intent.GetIntentId())
}

func validateEffectShape(intent *v1.EffectIntent) error {
	switch intent.GetKind() {
	case v1.EffectKind_EFFECT_KIND_CAPABILITY,
		v1.EffectKind_EFFECT_KIND_OUTPUT,
		v1.EffectKind_EFFECT_KIND_INTERACTION,
		v1.EffectKind_EFFECT_KIND_SCHEDULE,
		v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION,
		v1.EffectKind_EFFECT_KIND_CANCEL:
	default:
		return fmt.Errorf("%w: unsupported effect kind %v", ErrInvalid, intent.GetKind())
	}
	if intent.GetSourceBinding() != nil {
		return fmt.Errorf("%w: source_binding is not supported", ErrInvalid)
	}
	return nil
}

func validateEffectIntent(intent *v1.EffectIntent, rules EffectPolicy) error {
	if err := validateEffectShape(intent); err != nil {
		return err
	}
	if rules.Capability.GetRequiresPrepare() {
		if (rules.Preparer == nil) == (rules.Prepared == nil) || rules.Prepared != nil && !rules.LocalDestination {
			return ErrExecutionConfiguration
		}
		if len(intent.GetParamsJson()) == 0 || len(rules.RequiredParams) > 0 {
			return ErrInvalid
		}
	} else if rules.Preparer != nil || rules.Prepared != nil {
		return ErrExecutionConfiguration
	}
	raw, err := proto.Marshal(rules.Capability)
	if err != nil {
		return err
	}
	spec, err := v1.DecodeAdapterCapabilitySpecProto(raw)
	if err != nil {
		return err
	}
	if rules.AdapterID == "" || intent.GetResource() == "" ||
		(intent.GetCapabilityId() != "" && intent.GetCapabilityId() != spec.GetCapabilityId()) ||
		(intent.GetCapabilityVersion() != "" && intent.GetCapabilityVersion() != spec.GetCapabilityVersion()) {
		return ErrInvalid
	}
	return nil
}

func (s *Service) planEffect(ctx context.Context, st *session.State, execID, proposalID string, intent *v1.EffectIntent, checked checkedDisclosure) (effect.Effect, error) {
	if err := validateEffectShape(intent); err != nil {
		return effect.Effect{}, err
	}
	rules, binding, id := checked.rules, checked.binding, checked.effectID
	spec := rules.Capability
	if _, err := policy.CheckBoundary(effectDisclosureRequest(st, intent, rules, binding.Taint, binding.Exit)); err != nil {
		return effect.Effect{}, err
	}
	for _, ref := range intent.GetArtifactRefs() {
		if err := s.checkExecutionArtifact(ctx, st.SessionID, ref); err != nil {
			return effect.Effect{}, err
		}
	}
	var targetEffectID string
	if intent.GetKind() == v1.EffectKind_EFFECT_KIND_CANCEL {
		var err error
		targetEffectID, err = canonicalCancelTargetID(intent)
		if err != nil {
			return effect.Effect{}, err
		}
	}
	row := effect.Effect{
		Key: effect.Key{SessionID: st.SessionID, EffectID: id}, ExecID: execID, AdapterID: rules.AdapterID,
		CapabilityID: spec.GetCapabilityId(), CapabilityVersion: spec.GetCapabilityVersion(),
		Recipient: intent.GetRecipient(), Resource: intent.GetResource(), CompensationOf: intent.GetCompensationOf(),
		TargetEffectID: targetEffectID,
		DispatchStage: effect.InitialDispatchStage(effect.DispatchPlan{
			Bound: true, AllowWithoutApproval: rules.AllowWithoutApproval, RequiresApproval: binding.RequiresApproval,
		}), IdempotencyMode: spec.GetIdempotencyMode(),
		IdempotencyWindowSeconds: spec.GetIdempotencyWindowSeconds(), ReconcileMode: spec.GetReconcileMode(),
		CancelMode: spec.GetCancelMode(), ReconcileUntil: rules.ReconcileUntil,
		AcceptsLateEvidence: intent.GetKind() != v1.EffectKind_EFFECT_KIND_INTERACTION,
	}
	in := effect.ApprovalInput{
		ApprovalTarget: approvalTarget(st, row, "", 0), RequiresPrepare: spec.GetRequiresPrepare(),
		ParamsJSON: intent.GetParamsJson(), RequiredParams: rules.RequiredParams, Projection: intent.GetSafetyProjection(),
		Prepared: checked.prepared,
	}
	if in.RequiresPrepare {
		in.ParamsJSON, in.Projection = nil, nil
	}
	approvalBinding, err := s.EffectApproval.Bind(ctx, in)
	if err != nil {
		return effect.Effect{}, err
	}
	row.ParamsSHA256, row.ProjectionSHA256 = approvalBinding.ParamsSHA256, approvalBinding.ProjectionSHA256
	row.ProposalID = proposalID
	projection := in.Projection
	if in.RequiresPrepare {
		row.PreparedCommand = string(in.Prepared.GetImmutableCommand())
		row.DisplayManifestJCS = string(in.Prepared.GetDisplayManifestJcs())
		row.ResourceVersion = in.Prepared.GetResourceVersion()
		projection = in.Prepared.GetSafetyProjection()
	} else {
		row.ParamsJSON = string(in.ParamsJSON)
	}
	if projection != nil {
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(projection)
		if err != nil {
			return effect.Effect{}, err
		}
		row.SafetyProjectionProto = string(raw)
	}
	return row, nil
}

func approvalTarget(st *session.State, row effect.Effect, approver string, revocationEpoch uint64) effect.ApprovalTarget {
	return effect.ApprovalTarget{
		Key: row.Key, Audience: row.AdapterID, Domain: st.Created.GetBusinessLine(), CapabilityID: row.CapabilityID,
		CapabilityVersion: row.CapabilityVersion, Recipient: row.Recipient, Resource: row.Resource,
		Approver: approver, RevocationEpoch: revocationEpoch,
	}
}

func canonicalCancelTargetID(intent *v1.EffectIntent) (string, error) {
	return transition.CanonicalCancelIntentTarget(intent)
}
