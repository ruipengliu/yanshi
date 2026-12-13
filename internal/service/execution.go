package service

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/capability/capname"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/ids"
	"yanshi/internal/interaction"
	"yanshi/internal/jcs"
	"yanshi/internal/lifecycle"
	"yanshi/internal/memory"
	"yanshi/internal/model"
	"yanshi/internal/outbox"
	"yanshi/internal/pg"
	"yanshi/internal/policy"
	"yanshi/internal/revocation"
	"yanshi/internal/session"
	"yanshi/internal/summary"
	"yanshi/internal/tracing"
	"yanshi/internal/usage"
	"yanshi/internal/workqueue"
)

var (
	ErrExecutionConfiguration = errors.New("execution service is not configured")
	ErrProposalConflict       = fmt.Errorf("%w: proposal_id has another digest", ErrConflict)
)

// ExecutionStores 中的日志、队列、Outbox、提案回执、效果账本与摘要须在同一 Session 事务中生效。
type ExecutionStores struct {
	Store        *session.Store
	Proposals    effect.ProposalReceipts
	Effects      effect.Effects
	Summaries    summary.Store
	Interactions interaction.Store
}

// ExecutionTransaction 在单个 Session 分片中执行回调。回调失败须回滚全部写入。
type ExecutionTransaction func(context.Context, string, func(context.Context, ExecutionStores) error) error

const ExecutionModelAudience = "model-gateway"

type DecideOptions struct {
	TokenDomain   string
	TokenAudience string
	AllowedModels []string
	Capabilities  []*v1.CapabilitySummary
	OptionalMeta  map[string]string
}

// BuildDecideRequest 从给定投影取固定上界，只向该执行提供自己的精确恢复状态。
// 启用跨分片来源撤回检查时，带来源的摘要须在 Session 事务外读取。
func (s *Service) BuildDecideRequest(ctx context.Context, st *session.State, execID string, options ...DecideOptions) (*v1.DecideRequest, error) {
	if s.Store == nil || s.Store.Log == nil {
		return nil, ErrExecutionConfiguration
	}
	if st == nil || st.Created == nil {
		return nil, ErrNotFound
	}
	if err := s.checkExecutionDeletion(ctx, st.SessionID); err != nil {
		return nil, err
	}
	exec := st.Executions[execID]
	if st.Closed != nil || exec == nil || !exec.Active || exec.ConsumedSeq > st.Seq || !executionSourceRunOpen(st, exec) {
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

	if err := s.ensureCallBudget(ctx, st, exec); err != nil {
		return nil, err
	}
	if err := s.checkSnapshotSource(ctx, st, exec.ExactSnapshotRef); err != nil {
		return nil, err
	}
	var opts DecideOptions
	if len(options) > 1 {
		return nil, ErrInvalid
	}
	if len(options) == 1 {
		opts = options[0]
	}
	req := &v1.DecideRequest{
		SessionId: st.SessionID, ExecId: execID, BizVersion: exec.BizVersion, ExecEpoch: exec.ExecEpoch,
		StateRev: exec.StateRev, ExactSnapshot: slices.Clone(exec.ExactSnapshot), ExactSnapshotArtifactRef: exec.ExactSnapshotRef,
		BizStateVersion: exec.BizStateVersion, FactsThrough: st.Seq, ConsumedSeq: exec.ConsumedSeq,
		AllowedModels: slices.Clone(opts.AllowedModels), OptionalMeta: maps.Clone(opts.OptionalMeta),
	}
	for _, cap := range opts.Capabilities {
		req.Capabilities = append(req.Capabilities, proto.CloneOf(cap))
	}
	facts, err := executionFacts(ctx, s.Store.Log, st.SessionID, req.ConsumedSeq, req.FactsThrough)
	if err != nil {
		return nil, err
	}
	facts = filterSupersededFacts(st, facts)
	req.NewFacts = facts
	taint := st.SessionTaintContext()
	for _, fact := range facts {
		taint = policy.Merge(taint, session.TaintFromEnvelope(fact.GetEnvelope()))
	}
	req.ActiveDataLabels, err = policy.NormalizeLabels(taint.Labels)
	if err != nil {
		return nil, err
	}
	req.ValidSummaries, err = s.validSummaries(ctx, st)
	if err != nil {
		return nil, err
	}
	req.EffectResults, err = s.populateEffectResultViews(ctx, st, facts)
	if err != nil {
		return nil, err
	}
	if s.KernelKeys.HasStepKeys() {
		if s.Store.Clock == nil || s.Store.IDs == nil {
			return nil, ErrExecutionConfiguration
		}
		jti, err := s.Store.IDs.ForSession("step", st.SessionID)
		if err != nil {
			return nil, err
		}
		businessLine := st.Created.GetBusinessLine()
		domain, audience := opts.TokenDomain, opts.TokenAudience
		if domain == "" {
			domain = businessLine
		}
		if audience == "" {
			audience = ExecutionModelAudience
		}
		now := s.Store.Clock.Now()
		req.StepToken, err = s.KernelKeys.SignStepToken(domain, auth.StepTokenBinding{
			Audience: audience, SessionID: st.SessionID, BusinessLine: businessLine, EndUser: st.Created.GetEndUser(),
			ExecID: execID, ExecEpoch: exec.ExecEpoch,
		}, auth.KernelTokenLifetime{JTI: jti, IssuedAt: now, ExpiresAt: now.Add(time.Minute)})
		if err != nil {
			return nil, err
		}
	}
	if err := s.checkExecutionDeletion(ctx, st.SessionID); err != nil {
		return nil, err
	}
	return req, nil
}

// AuthorizeExecutionModel 核对步令牌及仍然有效的执行代次。只在验签成功后读取存储。
func (s *Service) AuthorizeExecutionModel(ctx context.Context, token string) (*session.State, auth.StepTokenBinding, auth.KernelTokenLifetime, error) {
	var binding auth.StepTokenBinding
	var life auth.KernelTokenLifetime
	if s.Store == nil || s.Store.Clock == nil {
		return nil, binding, life, ErrExecutionConfiguration
	}
	if s.KernelKeys == nil {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	parts := strings.SplitN(token, ".", 4)
	if len(parts) != 3 {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	// 仅定位验签与随后核对的绑定。VerifyStepToken 严格验证声明、受众、域和有效期。
	var claim struct {
		SessionID    string `json:"session_id"`
		BusinessLine string `json:"business_line"`
		EndUser      string `json:"end_user"`
		ExecID       string `json:"exec_id"`
		ExecEpoch    uint64 `json:"exec_epoch"`
	}
	if json.Unmarshal(raw, &claim) != nil || claim.ExecEpoch == 0 {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	binding = auth.StepTokenBinding{Audience: ExecutionModelAudience, SessionID: claim.SessionID, BusinessLine: claim.BusinessLine,
		EndUser: claim.EndUser, ExecID: claim.ExecID, ExecEpoch: claim.ExecEpoch}
	life, err = s.KernelKeys.VerifyStepToken(token, claim.BusinessLine, binding)
	if err != nil {
		return nil, binding, life, err
	}
	st, err := s.Load(ctx, claim.SessionID)
	if err != nil {
		return nil, binding, life, err
	}
	exec := st.Executions[claim.ExecID]
	if st.Closed != nil || exec == nil || !exec.Active || exec.ExecEpoch != claim.ExecEpoch ||
		!executionSourceRunOpen(st, exec) ||
		st.Created.GetBusinessLine() != claim.BusinessLine || st.Created.GetEndUser() != claim.EndUser {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	if ready, _ := exec.ReadyToResume(st, s.Store.Clock.Now()); !ready {
		return nil, binding, life, auth.ErrInvalidKernelToken
	}
	return st, binding, life, nil
}

func (s *Service) validSummaries(ctx context.Context, st *session.State) ([]*v1.SummaryCheckpointMeta, error) {
	if s.Summaries == nil {
		return nil, nil
	}
	rows, err := s.Summaries.ListValid(ctx, st.SessionID, st.Seq)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]summary.Checkpoint, len(rows))
	for _, c := range rows {
		byID[c.SummaryID] = c
	}
	checked := make(map[string]bool, len(rows))
	var canRecall func(string) (bool, error)
	canRecall = func(id string) (bool, error) {
		if valid, ok := checked[id]; ok {
			return valid, nil
		}
		c, ok := byID[id]
		if !ok {
			return false, nil
		}
		checked[id] = false
		for _, parent := range c.ParentSummaryIDs {
			if valid, err := canRecall(parent); !valid || err != nil {
				return false, err
			}
		}
		if s.RevocationChecker != nil && len(c.SourceDependencies) > 0 && pg.CheckPool(ctx, nil) != nil {
			return false, fmt.Errorf("%w: summary revocations require a transaction-free context", ErrExecutionConfiguration)
		}
		err := summary.CheckSources(ctx, s.RevocationChecker, st.Created.GetBusinessLine(), st.Created.GetEndUser(), c.SourceDependencies)
		if errors.Is(err, summary.ErrRevoked) {
			return false, nil
		}
		checked[id] = err == nil
		return checked[id], err
	}
	var out []*v1.SummaryCheckpointMeta
	for _, c := range rows {
		valid, err := canRecall(c.SummaryID)
		if err != nil {
			return nil, err
		}
		if valid {
			out = append(out, summaryMeta(c))
		}
	}
	return out, nil
}

func summaryMeta(c summary.Checkpoint) *v1.SummaryCheckpointMeta {
	m := &v1.SummaryCheckpointMeta{
		SummaryId: c.SummaryID, BizVersion: c.BizVersion, StrategyVersion: c.StrategyVersion, SummaryRef: c.SummaryRef,
		FromSeq: c.FromSeq, ThroughSeq: c.ThroughSeq, ParentSummaryIds: slices.Clone(c.ParentSummaryIDs),
	}
	for _, src := range c.SourceDependencies {
		m.SourceDependencies = append(m.SourceDependencies, &v1.SourceVersion{
			SourceKind: src.Kind, SourceId: src.ID, SourceEpoch: src.Epoch, VersionRef: src.VersionRef,
		})
	}
	return m
}

func executionFacts(ctx context.Context, log eventlog.Log, sid string, after, through uint64) ([]*v1.Event, error) {
	var facts []*v1.Event
	for after < through {
		page, err := log.Read(ctx, sid, after, int(min(through-after, 512)))
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return nil, session.ErrGone
		}
		for _, e := range page {
			if e.GetSeq() != after+1 || e.GetSeq() > through || e.GetSessionId() != sid {
				return nil, fmt.Errorf("execution facts: invalid sequence at %d", after)
			}
			after = e.GetSeq()
			fact := proto.CloneOf(e)
			if p := fact.GetProposalAccepted(); p != nil {
				p.ExactSnapshot, p.ExactSnapshotArtifactRef, p.BizStateVersion = nil, "", ""
			}
			if envelope := fact.GetEnvelope(); envelope != nil {
				envelope.Mandatory = slices.DeleteFunc(envelope.Mandatory, func(c *v1.MandatoryConstraint) bool {
					return c.GetKind() == session.EffectDisclosuresConstraint || c.GetKind() == session.InheritedDisclosureConstraint
				})
			}
			if m := fact.GetSummaryCheckpointRecorded().GetSummary(); m != nil {
				// 事件序列可重放；摘要引用须从实时检查过有效性的 ValidSummaries 获取。
				m.SummaryRef, m.SourceDependencies = "", nil
			}
			if m := fact.GetAssistantMessage(); m != nil {
				m.LoopState, m.LoopStateVersion = nil, ""
			}
			if a := fact.GetAttemptStarted(); a != nil {
				a.LiveEndpoint = ""
			}
			facts = append(facts, fact)
		}
	}
	return facts, nil
}

func filterSupersededFacts(st *session.State, facts []*v1.Event) []*v1.Event {
	if st == nil || len(st.SupersededRuns) == 0 || len(facts) == 0 {
		return facts
	}
	out := make([]*v1.Event, 0, len(facts))
	for _, fact := range facts {
		if !st.EventSuperseded(fact) {
			out = append(out, fact)
		}
	}
	return out
}

func (s *Service) SubmitProposalJSON(ctx context.Context, sid string, raw []byte, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return nil, err
	}
	p, err := v1.DecodeProposalJSON(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, p, mandatory)
}

func (s *Service) SubmitProposalProto(ctx context.Context, sid string, raw []byte, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return nil, err
	}
	p, err := v1.DecodeProposalProto(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, p, mandatory)
}

func (s *Service) SubmitProposal(ctx context.Context, sid string, p *v1.Proposal, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return nil, err
	}
	raw, err := proto.Marshal(p)
	if err != nil {
		return nil, err
	}
	decoded, err := v1.DecodeProposalProto(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, decoded, mandatory)
}

func (s *Service) submitProposal(ctx context.Context, sid string, p *v1.Proposal, mandatory v1.MandatoryValidator) (_ *v1.SubmitProposalResponse, err error) {
	if s.ProposalReceipts == nil {
		return nil, ErrExecutionConfiguration
	}
	digest, err := proposalDigest(p)
	if err != nil {
		return nil, err
	}
	receiptID, err := executionID("prop", sid, p.GetProposalId())
	if err != nil {
		return nil, fmt.Errorf("%w: invalid session_id", ErrInvalid)
	}
	if result, err := lookupProposal(ctx, s.ProposalReceipts, sid, receiptID, digest); result != nil || err != nil {
		if err == nil {
			err = s.checkExecutionDeletion(ctx, sid)
		}
		if err != nil {
			return nil, err
		}
		return result, nil
	}

	if err := s.precheckProposalSummaries(ctx, sid, p.GetSummaries()); err != nil {
		return nil, err
	}

	var earlyConflict *v1.SubmitProposalResponse
	preflight, err := s.precheckProposalDisclosure(ctx, sid, p, digest, mandatory, &earlyConflict)
	if err != nil {
		return earlyConflict, err
	}
	requests, funded, err := s.reserveProposalBudget(ctx, sid, p, receiptID, digest, preflight)
	if err != nil {
		// 并行的同提案可能在预查结束前已提交。
		replay, readErr := lookupProposal(ctx, s.ProposalReceipts, sid, receiptID, digest)
		if readErr == nil && replay != nil {
			if err := s.checkExecutionDeletion(ctx, sid); err != nil {
				return nil, err
			}
			return replay, nil
		}
		return nil, errors.Join(err, readErr)
	}
	fenceID, err := executionID("prop", sid, "budget_rejected", receiptID, digest)
	if err != nil {
		return nil, err
	}

	span := s.Tracer.Start(tracing.ProposalCommit, tracing.Session(sid))
	defer func() { span.End(model.TraceOutcome(err)) }()
	var result *v1.SubmitProposalResponse
	var published []publishedSummary
	rejected := false
	err = s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		published, rejected = nil, false
		var err error
		result, err = lookupProposal(ctx, stores.Proposals, sid, receiptID, digest)
		if err != nil || result != nil {
			return session.Decision{}, err
		}
		if len(requests) > 0 {
			fence, err := lookupProposal(ctx, stores.Proposals, sid, fenceID, digest)
			if err != nil || fence != nil {
				rejected = fence != nil
				return session.Decision{}, errors.Join(err, ErrConflict)
			}
		}
		if !funded {
			rejected = true
			return session.Decision{}, usage.ErrBudgetExceeded
		}
		exec, err := s.proposalExecution(st, p)
		if err != nil {
			rejected = true
			return session.Decision{}, err
		}
		setExecutionTrace(span, exec)
		facts, err := checkCommitBarrier(ctx, stores.Store.Log, st, p)
		if err != nil {
			if errors.Is(err, ErrConflict) {
				rejected = true
				result = &v1.SubmitProposalResponse{Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT,
					FactsThrough: st.Seq, StateRev: exec.StateRev, NewFacts: facts, RejectionCode: "unconsumed_facts"}
			}
			return session.Decision{}, err
		}
		if preflight != nil && st.Seq != preflight.seq {
			rejected = true
			return session.Decision{}, ErrConflict
		}
		decision, err := s.acceptProposal(ctx, stores, st, exec, p, receiptID, digest, requests, preflight, &result, &published)
		rejected = errors.Is(err, ErrConflict) || errors.Is(err, ErrInvalid) || errors.Is(err, effect.ErrInvalid) ||
			errors.Is(err, effect.ErrConflict) || errors.Is(err, artifact.ErrNotFound) || errors.Is(err, usage.ErrBudgetConflict) || errors.Is(err, policy.ErrDenied)
		return decision, err
	})
	if err == nil && result.GetStatus() == v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED && span != nil {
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

	if len(requests) > 0 && (rejected || errors.Is(err, ErrProposalConflict) || (err == nil && result != nil)) {
		err = errors.Join(err, s.releaseRejectedBudget(context.WithoutCancel(ctx), sid, receiptID, fenceID, digest, result, requests))
	}
	if len(published) > 0 && s.RevocationChecker != nil && !errors.Is(err, session.ErrGone) {
		err = s.recheckProposalSummaries(context.WithoutCancel(ctx), sid, receiptID, digest, published, err)
	}
	if err != nil && (result == nil || result.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT || !errors.Is(err, ErrConflict)) {
		return nil, err
	}
	return result, err
}

func (s *Service) proposalExecution(st *session.State, p *v1.Proposal) (*session.Execution, error) {
	exec := st.Executions[p.GetExecId()]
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

// ensureCallBudget 只按已提交的启动事件建账。子执行和已有受管效果的根执行不得重建丢失的账本。
func (s *Service) ensureCallBudget(ctx context.Context, st *session.State, exec *session.Execution) error {
	if exec.CallBudget == nil || exec.CallBudget.Limit == nil {
		return nil
	}
	if s.Budgets == nil || s.Store.Clock == nil {
		return ErrExecutionConfiguration
	}
	k := executionBudgetKey(st, exec)
	b, err := s.Budgets.GetBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID)
	if errors.Is(err, usage.ErrBudgetNotFound) && exec.ExecID == exec.RootExecID && exec.StateRev == 0 {
		return s.Budgets.InitBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID, st.SessionID, map[string]int64{"calls": exec.CallBudget.GetLimit()}, s.Store.Clock.Now())
	}
	if err != nil {
		return err
	}
	if err := checkCallBudget(st, exec, b); err != nil || b.Reserved["calls"] == 0 {
		return err
	}
	// 接收方已交付证据后可能没有第二次回调。消费新事实前补做跨分片结算，
	// 据持久化回执补账，避免重新派发或再次写入工件。
	for _, id := range exec.EffectIDs {
		if !isBudgetedEffect(id) || st.EffectStates[id].OutcomeSeq <= exec.ConsumedSeq {
			continue
		}
		row, err := s.Effects.Get(ctx, effect.Key{SessionID: st.SessionID, EffectID: id})
		if err != nil {
			return err
		}
		if row.ExecID != exec.ExecID {
			return usage.ErrBudgetConflict
		}
		if err := s.replayEffectBudget(ctx, st, row); err != nil {
			return err
		}
	}
	return nil
}

func checkCallBudget(st *session.State, exec *session.Execution, b usage.ExecutionBudget) error {
	if exec.CallBudget != nil && exec.CallBudget.Limit != nil {
		if n, ok := b.Limits["calls"]; !ok || n != exec.CallBudget.GetLimit() || exec.ExecID == exec.RootExecID && b.RootSessionID != st.SessionID {
			return usage.ErrBudgetConflict
		}
	}
	return nil
}

// 新执行只按首个启动事件计费。旧 Worker 用 Run ID 作执行 ID，仅能力提案需查
// 已有树账本；独立创建的旧执行仍由适配器显式提供 BudgetCharges。
func (s *Service) chargeManagedCalls(ctx context.Context, st *session.State, exec *session.Execution, intents []*v1.EffectIntent) (bool, error) {
	if !slices.ContainsFunc(intents, func(in *v1.EffectIntent) bool { return in.GetKind() == v1.EffectKind_EFFECT_KIND_CAPABILITY }) {
		return false, nil
	}
	if exec.CallBudget != nil {
		if exec.CallBudget.Limit == nil {
			return false, nil
		}
		if s.Budgets == nil {
			return false, ErrExecutionConfiguration
		}
		return true, nil
	}
	if exec.SourceRunID != exec.ExecID {
		return false, nil
	}
	if s.Budgets == nil {
		return false, ErrExecutionConfiguration
	}
	k := executionBudgetKey(st, exec)
	b, err := s.Budgets.GetBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID)
	if errors.Is(err, usage.ErrBudgetNotFound) && !slices.ContainsFunc(exec.EffectIDs, isBudgetedEffect) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, limited := b.Limits["calls"]
	return limited, nil
}

func (s *Service) reserveProposalBudget(ctx context.Context, sid string, p *v1.Proposal, receiptID, digest string, preflight *proposalDisclosure) ([]usage.BudgetReserveRequest, bool, error) {
	if s.Budgets == nil || len(p.GetIntents()) == 0 {
		return nil, true, nil
	}
	if s.Store == nil || s.Store.Clock == nil {
		return nil, false, ErrExecutionConfiguration
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return nil, false, err
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return nil, false, err
	}
	exec, err := s.proposalExecution(st, p)
	if err != nil {
		return nil, false, err
	}
	_, _, requests, err := s.planEffects(ctx, st, exec, p, digest, preflight)
	if err != nil || len(requests) == 0 {
		return nil, err == nil, err
	}
	k := requests[0].BudgetKey
	b, err := s.Budgets.GetBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID)
	if errors.Is(err, usage.ErrBudgetNotFound) {
		return nil, false, errors.Join(usage.ErrBudgetExceeded, err)
	}
	if err != nil {
		return nil, false, err
	}
	if err := checkCallBudget(st, exec, b); err != nil {
		return nil, false, err
	}
	if err := s.checkExecutionDeletion(ctx, b.RootSessionID); err != nil {
		return nil, false, err
	}
	for i := range requests {
		requests[i].Origin = usage.BudgetOrigin{ExecID: exec.ExecID, ExecEpoch: exec.ExecEpoch, StateRev: exec.StateRev, ReceiptID: receiptID, Digest: digest}
	}
	rows, err := s.Budgets.ReserveBatch(ctx, requests)
	if errors.Is(err, usage.ErrBudgetExceeded) {
		// 接管不能等后台轮询。只在额度不足时核对此树，绝不持预算锁跨分片调用。
		open, readErr := s.Budgets.OpenReservations(ctx, k)
		if readErr != nil {
			return nil, false, readErr
		}
		if len(open) == 0 && len(b.Reserved) == 0 {
			return nil, false, err
		}
		repairErr := s.repairReservations(ctx, open)
		rows, err = s.Budgets.ReserveBatch(ctx, requests)
		if errors.Is(err, usage.ErrBudgetExceeded) && repairErr != nil {
			return nil, false, repairErr
		}
	}
	if errors.Is(err, usage.ErrBudgetNotFound) {
		return nil, false, errors.Join(usage.ErrBudgetExceeded, err)
	}
	if err != nil {
		return nil, false, err
	}
	for _, row := range rows {
		if row.State != usage.BudgetReserved {
			// 同提案的另一轮可能已提交并完成了效果。进入 Session 事务读取正式回执，
			// 但绝不让已释放的预留支持新的接受。
			return requests, false, nil
		}
	}
	return requests, true, nil
}

func (s *Service) releaseRejectedBudget(ctx context.Context, sid, receiptID, fenceID, digest string,
	result *v1.SubmitProposalResponse, requests []usage.BudgetReserveRequest) error {
	if result.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED {
		// 先用同一 Session 提交锁确认接受回执。永久拒绝时写下屏障，
		// 使已在途的同提案重试不能在退款之后接受。
		err := s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
			accepted, err := lookupProposal(ctx, stores.Proposals, sid, receiptID, digest)
			if err != nil && !errors.Is(err, ErrProposalConflict) {
				return session.Decision{}, err
			}
			result = accepted
			if accepted != nil || errors.Is(err, ErrProposalConflict) {
				return session.Decision{}, nil
			}
			if fence, readErr := lookupProposal(ctx, stores.Proposals, sid, fenceID, digest); readErr != nil || fence != nil {
				return session.Decision{}, readErr
			}
			_, err = stores.Proposals.PutProposalReceipt(ctx, effect.ProposalReceipt{
				SessionID: sid, ProposalID: fenceID, ProposalDigest: digest, AcceptedSeq: int64(st.Seq),
				ResultJSON: []byte(`{"status":"SUBMIT_PROPOSAL_STATUS_REJECTED","rejectionCode":"budget_admission_rejected"}`),
			})
			return session.Decision{}, err
		})
		if err != nil {
			return err
		}
	}
	accepted := make(map[string]bool)
	for _, id := range result.GetEffectIdsByIntent() {
		accepted[id] = true
	}
	var err error
	for _, req := range requests {
		if !accepted[req.EffectID] {
			_, releaseErr := s.Budgets.ReleaseUnstarted(ctx, req.BudgetReservationKey, s.Store.Clock.Now())
			err = errors.Join(err, releaseErr)
		}
	}
	return err
}

func (s *Service) recheckProposalSummaries(ctx context.Context, sid, receiptID, digest string, published []publishedSummary, writeErr error) error {
	if writeErr != nil {
		// 回包丢失时用同事务的回执区分已提交与已回滚，避免使另一个提案的同名摘要失效。
		committed, err := lookupProposal(ctx, s.ProposalReceipts, sid, receiptID, digest)
		if err != nil || committed == nil {
			return errors.Join(writeErr, err)
		}
	}
	for _, item := range published {
		writeErr = errors.Join(writeErr, executionSummaryError(summary.RecheckSources(ctx, s.Summaries, s.RevocationChecker,
			item.bl, item.eu, item.checkpoint, item.sources)))
	}
	return writeErr
}

func proposalDigest(p *v1.Proposal) (string, error) {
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

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func executionID(prefix, sid string, parts ...string) (string, error) {
	// 长度前缀避免提案 ID 与意图 ID 的边界歧义。
	h := sha256.New()
	for _, part := range append([]string{sid}, parts...) {
		fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	return ids.WithSession(prefix, hex.EncodeToString(h.Sum(nil)), sid)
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

func checkCommitBarrier(ctx context.Context, log eventlog.Log, st *session.State, p *v1.Proposal) ([]*v1.Event, error) {
	barrier := p.GetBarrier()
	// 终结和等待需要稳定的日志上界。首版保守地对所有效果应用控制屏障。
	allFacts := barrier == v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_FACTS ||
		p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE
	controls := barrier == v1.CommitBarrier_COMMIT_BARRIER_NO_UNCONSUMED_CONTROL_FACTS || len(p.GetIntents()) != 0
	if p.GetConsumedSeq() == st.Seq || (!allFacts && !controls) {
		return nil, nil
	}
	facts, err := executionFacts(ctx, log, st.SessionID, p.GetConsumedSeq(), st.Seq)
	if err != nil {
		return nil, err
	}
	if allFacts || slices.ContainsFunc(facts, isExecutionControlFact) {
		return facts, ErrConflict
	}
	return nil, nil
}

func isExecutionControlFact(e *v1.Event) bool {
	switch e.GetPayload().(type) {
	case *v1.Event_RunRequested, *v1.Event_Steered, *v1.Event_RunInterrupted, *v1.Event_SessionClosed,
		*v1.Event_EffectCancelRequested, *v1.Event_InteractionResponded, *v1.Event_ApprovalDecided,
		*v1.Event_AgentSwitched, *v1.Event_ScheduleCancelled, *v1.Event_BackgroundCancelled,
		*v1.Event_SummaryCheckpointInvalidated:
		return true
	default:
		return false
	}
}

type publishedSummary struct {
	checkpoint summary.Checkpoint
	sources    []summary.SourceVersion
	bl, eu     string
}

func executionSummaryError(err error) error {
	switch {
	case errors.Is(err, summary.ErrInvalid):
		return errors.Join(ErrInvalid, err)
	case errors.Is(err, summary.ErrConflict):
		return errors.Join(ErrConflict, err)
	case errors.Is(err, summary.ErrRevoked):
		return &ReasonError{Err: errors.Join(ErrConflict, err), Reason: "source_revoked"}
	default:
		return err
	}
}

func proposalSummaryCheckpoint(sid string, p *v1.SummaryProposal) summary.Checkpoint {
	c := summary.Checkpoint{
		SessionID: sid, SummaryID: p.GetSummaryId(), StrategyVersion: p.GetStrategyVersion(), SummaryRef: p.GetSummaryRef(),
		FromSeq: p.GetFromSeq(), ThroughSeq: p.GetThroughSeq(), ParentSummaryIDs: slices.Clone(p.GetParentSummaryIds()),
	}
	for _, d := range p.GetSourceDependencies() {
		c.SourceDependencies = append(c.SourceDependencies, summary.SourceVersion{
			Kind: d.GetSourceKind(), ID: d.GetSourceId(), Epoch: d.GetSourceEpoch(), VersionRef: d.GetVersionRef(),
		})
	}
	return c
}

// precheckProposalSummaries 在取得 Session 事务前检查 ByEndUser 来源。
// 同批父摘要的直接来源已包含在本批中，只需额外展开已存储的父摘要。
func (s *Service) precheckProposalSummaries(ctx context.Context, sid string, proposals []*v1.SummaryProposal) error {
	if s.RevocationChecker == nil || len(proposals) == 0 {
		return nil
	}
	if s.Summaries == nil || s.Store == nil || s.Store.Log == nil {
		return ErrExecutionConfiguration
	}
	if pg.CheckPool(ctx, nil) != nil {
		return fmt.Errorf("%w: summary revocations require a transaction-free context", ErrExecutionConfiguration)
	}
	incoming := make(map[string]bool, len(proposals))
	for _, p := range proposals {
		incoming[p.GetSummaryId()] = true
	}
	batch := summary.Checkpoint{SessionID: sid}
	for _, p := range proposals {
		c := proposalSummaryCheckpoint(sid, p)
		if err := c.Validate(); err != nil {
			return executionSummaryError(err)
		}
		batch.SourceDependencies = append(batch.SourceDependencies, c.SourceDependencies...)
		for _, id := range c.ParentSummaryIDs {
			if !incoming[id] {
				batch.ParentSummaryIDs = append(batch.ParentSummaryIDs, id)
			}
		}
	}
	sources, err := summary.Sources(ctx, s.Summaries, batch)
	if err != nil {
		return executionSummaryError(err)
	}
	if len(sources) == 0 {
		return nil
	}
	// 归属在创建事件中不可变。读取首条事件即可，预查无需加载或写入投影快照。
	events, err := s.Store.Log.Read(ctx, sid, 0, 1)
	if err != nil {
		return err
	}
	if len(events) == 0 || events[0].GetSessionCreated() == nil {
		return ErrNotFound
	}
	created := events[0].GetSessionCreated()
	return executionSummaryError(summary.CheckSources(ctx, s.RevocationChecker, created.GetBusinessLine(), created.GetEndUser(), sources))
}

func (s *Service) recordProposalSummaries(ctx context.Context, store summary.Store, st *session.State, exec *session.Execution,
	proposals []*v1.SummaryProposal) ([]*v1.Event, []publishedSummary, error) {
	if len(proposals) == 0 {
		return nil, nil, nil
	}
	if store == nil || s.Summaries == nil {
		return nil, nil, ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, st.SessionID); err != nil {
		return nil, nil, err
	}
	byID := make(map[string]summary.Checkpoint, len(proposals))
	for _, p := range proposals {
		c := proposalSummaryCheckpoint(st.SessionID, p)
		c.ExecID, c.BizVersion = exec.ExecID, exec.BizVersion
		if _, exists := byID[c.SummaryID]; exists || c.ThroughSeq > st.Seq || c.Validate() != nil {
			return nil, nil, ErrInvalid
		}
		if err := s.checkExecutionArtifact(ctx, st.SessionID, c.SummaryRef); err != nil {
			return nil, nil, err
		}
		byID[c.SummaryID] = c
	}
	bl, eu := st.Created.GetBusinessLine(), st.Created.GetEndUser()
	visiting := make(map[string]bool, len(byID))
	var events []*v1.Event
	var published []publishedSummary
	var record func(string) error
	record = func(id string) error {
		c, exists := byID[id]
		if !exists {
			return nil
		}
		if visiting[id] {
			return summary.ErrInvalid
		}
		visiting[id] = true
		for _, parent := range c.ParentSummaryIDs {
			if err := record(parent); err != nil {
				return err
			}
		}
		var sources []summary.SourceVersion
		if s.RevocationChecker != nil {
			var err error
			sources, err = summary.Sources(ctx, store, c)
			if err != nil {
				return err
			}
		}
		if err := store.Record(ctx, c); err != nil {
			return err
		}
		delete(byID, id)
		published = append(published, publishedSummary{checkpoint: c, sources: sources, bl: bl, eu: eu})
		events = append(events, &v1.Event{
			Envelope: executionEnvelope(st, exec),
			Payload:  &v1.Event_SummaryCheckpointRecorded{SummaryCheckpointRecorded: &v1.SummaryCheckpointRecorded{Summary: summaryMeta(c)}},
		})
		return nil
	}
	for _, p := range proposals {
		if err := record(p.GetSummaryId()); err != nil {
			return nil, nil, executionSummaryError(err)
		}
	}
	return events, published, nil
}

func (s *Service) acceptProposal(ctx context.Context, stores ExecutionStores, st *session.State, exec *session.Execution,
	p *v1.Proposal, receiptID, digest string, requests []usage.BudgetReserveRequest, preflight *proposalDisclosure, result **v1.SubmitProposalResponse, published *[]publishedSummary) (session.Decision, error) {
	if len(p.GetNewExactSnapshot()) > session.MaxExactSnapshotBytes ||
		(len(p.GetNewExactSnapshot()) > 0 && p.GetNewExactSnapshotArtifactRef() != "") {
		return session.Decision{}, ErrInvalid
	}
	if ref := p.GetNewExactSnapshotArtifactRef(); ref != "" {
		if err := s.checkSnapshotArtifact(ctx, st.SessionID, ref); err != nil {
			return session.Decision{}, err
		}
	}
	rows, mapping, charges, err := s.planEffects(ctx, st, exec, p, digest, preflight)
	if err != nil {
		return session.Decision{}, err
	}
	if !slices.EqualFunc(charges, requests, func(a, b usage.BudgetReserveRequest) bool {
		return a.BudgetReservationKey == b.BudgetReservationKey && a.Amount == b.Amount && a.SessionID == b.SessionID
	}) {
		return session.Decision{}, usage.ErrBudgetConflict
	}
	effectIDs := make([]string, 0, len(rows))
	for _, row := range rows {
		effectIDs = append(effectIDs, row.EffectID)
	}
	accepted := &v1.ProposalAccepted{
		ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, ProposalId: p.GetProposalId(), StateRev: exec.StateRev + 1,
		ConsumedSeq: p.GetConsumedSeq(), ExactSnapshot: p.GetNewExactSnapshot(), ExactSnapshotArtifactRef: p.GetNewExactSnapshotArtifactRef(),
		BizStateVersion: p.GetBizStateVersion(), EffectIds: effectIDs, ProposalSha256: digest,
	}
	if err := recordProposalControl(accepted, p.GetControl(), mapping, st.EffectStates); err != nil {
		return session.Decision{}, err
	}
	summaryEvents, pending, err := s.recordProposalSummaries(ctx, stores.Summaries, st, exec, p.GetSummaries())
	if err != nil {
		return session.Decision{}, err
	}
	var approvalEvents []*v1.Event
	for i, row := range rows {
		created, err := stores.Effects.Create(ctx, row)
		if err == nil && created.DispatchStage == effect.AwaitingApproval && created.SafetyProjectionProto != "" {
			var summary string
			runID := exec.SourceRunID
			if runID == "" {
				runID = exec.ExecID
			}
			deadline := created.CreatedAt.Add(time.Hour)
			if created.ReconcileUntil.Before(deadline) {
				deadline = created.ReconcileUntil
			}
			fields := preflight.intents[p.Intents[i].IntentId].binding.ApprovalParams
			summary, err = approvalSummary(created, deadline, fields)
			approvalEvents = append(approvalEvents, &v1.Event{Payload: &v1.Event_ApprovalRequested{ApprovalRequested: &v1.ApprovalRequested{CallId: created.EffectID, RunId: runID, Summary: summary, Deadline: timestamppb.New(deadline)}}})
		}
		if err != nil {
			return session.Decision{}, err
		}
	}
	reply := &v1.SubmitProposalResponse{
		Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_ACCEPTED, AcceptedSeq: st.Seq + 1,
		StateRev: exec.StateRev + 1, FactsThrough: st.Seq, EffectIdsByIntent: mapping,
	}
	raw, err := protojson.Marshal(reply)
	if err != nil {
		return session.Decision{}, err
	}
	if _, err := stores.Proposals.PutProposalReceipt(ctx, effect.ProposalReceipt{
		SessionID: st.SessionID, ProposalID: receiptID, ProposalDigest: digest, AcceptedSeq: int64(reply.AcceptedSeq), ResultJSON: raw,
	}); err != nil {
		return session.Decision{}, err
	}
	*result, *published = reply, pending
	event := &v1.Event{
		Envelope: executionEnvelope(st, exec),
		Payload:  &v1.Event_ProposalAccepted{ProposalAccepted: accepted},
	}
	if preflight != nil {
		disclosures := make(map[string][]byte, len(rows))
		for intentID, id := range mapping {
			raw, err := json.Marshal(preflight.intents[intentID].binding)
			if err != nil {
				return session.Decision{}, err
			}
			disclosures[id] = raw
		}
		data, err := json.Marshal(disclosures)
		if err != nil {
			return session.Decision{}, err
		}
		event.Envelope.Mandatory = append(event.Envelope.Mandatory, &v1.MandatoryConstraint{Kind: session.EffectDisclosuresConstraint, Version: 1, Value: data})
	}
	kind := accepted.GetControlKind()
	wake := len(rows) > 0 || kind == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE ||
		kind == v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER
	return session.Decision{Events: append(append([]*v1.Event{event}, summaryEvents...), approvalEvents...), Wake: wake}, nil
}

func recordProposalControl(accepted *v1.ProposalAccepted, control *v1.WaitOrDone, mapping map[string]string, existing map[string]session.EffectTrack) error {
	switch control.GetKind() {
	case v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE:
		accepted.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE
	case v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_EFFECTS:
		accepted.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_EFFECTS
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
			if _, ok := existing[id]; id == "" || (!ok && !newEffects[id]) {
				return fmt.Errorf("%w: invalid wait effect %q", ErrInvalid, id)
			}
			if !seen[id] {
				seen[id] = true
				accepted.WaitEffectIds = append(accepted.WaitEffectIds, id)
			}
		}
	case v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_WAIT_TIMER:
		at := control.GetResumeAt()
		if at.CheckValid() != nil || at.AsTime().IsZero() {
			return fmt.Errorf("%w: wait requires valid resume_at", ErrInvalid)
		}
		accepted.ControlKind, accepted.ResumeAt = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_WAIT_TIMER, at
	case v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_DONE:
		accepted.ControlKind = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_DONE
	case v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_FAIL:
		accepted.ControlKind, accepted.FailureCode = v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL, control.GetFailureCode()
	default:
		return fmt.Errorf("%w: unknown proposal control", ErrInvalid)
	}
	return nil
}

func (s *Service) checkSnapshotSource(ctx context.Context, st *session.State, ref string) error {
	if ref == "" {
		return nil
	}
	if err := s.checkSnapshotArtifact(ctx, st.SessionID, ref); err != nil {
		if errors.Is(err, artifact.ErrNotFound) {
			return ErrSourceErased
		}
		return err
	}
	id, _ := artifact.ParseURI(ref)
	err := summary.CheckSources(ctx, s.RevocationChecker, st.Created.GetBusinessLine(), st.Created.GetEndUser(),
		[]summary.SourceVersion{{Kind: "artifact", ID: id}})
	if errors.Is(err, summary.ErrRevoked) {
		return ErrSourceErased
	}
	return err
}

func (s *Service) checkSnapshotArtifact(ctx context.Context, sid, ref string) error {
	if store, ok := s.Artifacts.(interface {
		StatSnapshot(context.Context, string, string) (*artifact.Meta, error)
	}); ok {
		id, valid := artifact.ParseURI(ref)
		if !valid {
			return ErrInvalid
		}
		meta, err := store.StatSnapshot(ctx, sid, id)
		if err != nil {
			return err
		}
		if meta == nil || meta.ID != id || meta.SessionID != sid || meta.Blocked() {
			return ErrInvalid
		}
		return nil
	}
	return s.checkExecutionArtifact(ctx, sid, ref)
}

func (s *Service) checkExecutionArtifact(ctx context.Context, sid, ref string) error {
	_, err := s.executionArtifact(ctx, sid, ref)
	return err
}

func (s *Service) executionArtifact(ctx context.Context, sid, ref string) (*artifact.Meta, error) {
	id, ok := artifact.ParseURI(ref)
	if !ok || s.Artifacts == nil {
		return nil, fmt.Errorf("%w: expected a managed session artifact", ErrInvalid)
	}
	meta, err := s.Artifacts.Stat(ctx, sid, id)
	if err != nil {
		return nil, err
	}
	if meta == nil || meta.ID != id || meta.SessionID != sid || meta.Blocked() {
		return nil, ErrInvalid
	}
	return meta, nil
}

func setExecutionTrace(span *tracing.Span, exec *session.Execution) {
	if exec != nil {
		run := exec.SourceRunID
		if run == "" {
			run = exec.ExecID
		}
		span.Set(tracing.Run(run), tracing.BizVersion(exec.BizVersion), tracing.ExecEpoch(exec.ExecEpoch))
	}
}

// EffectSessionStatus 复用对账的关闭检查，尝试追踪沿用该次读取的执行身份。
func (s *Service) EffectSessionStatus(ctx context.Context, row effect.Effect) (effect.SessionStatus, error) {
	st, err := s.Load(ctx, row.SessionID)
	if err != nil {
		return effect.SessionStatus{}, err
	}
	status := effect.SessionStatus{Open: st.Closed == nil}
	if exec := st.Executions[row.ExecID]; exec != nil {
		status.RunID, status.BizVersion, status.ExecEpoch = exec.SourceRunID, exec.BizVersion, exec.ExecEpoch
	}
	return status, nil
}

func executionEnvelope(st *session.State, exec *session.Execution) *v1.EventEnvelope {
	e := &v1.EventEnvelope{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
		Provenance: v1.Provenance_PROVENANCE_PLATFORM_SYSTEM}
	if exec != nil {
		e.ExecId, e.ExecEpoch, e.BizVersion = exec.ExecID, exec.ExecEpoch, exec.BizVersion
	}
	return e
}

func (s *Service) checkExecutionDeletion(ctx context.Context, sid string) error {
	if s.Deletions == nil {
		return nil
	}
	gone, err := lifecycle.Deleted(ctx, s.Deletions, sid)
	if gone {
		return session.ErrGone
	}
	return err
}

// execAppendConflict 让冲突先退出事务，下一次再重新读取日志并重算。
var execAppendConflict = errors.New("execution append conflict")

type executionLog struct{ eventlog.Log }

func (l executionLog) Append(ctx context.Context, sid string, seq uint64, out []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	return executionAppendResult(l.Log.Append(ctx, sid, seq, out, events...))
}

type executionWaking struct{ eventlog.WakingLog }

func (w executionWaking) AppendAndEnqueue(ctx context.Context, sid string, seq uint64, class workqueue.Class, out []outbox.Envelope, events ...*v1.Event) (uint64, error) {
	return executionAppendResult(w.WakingLog.AppendAndEnqueue(ctx, sid, seq, class, out, events...))
}

func executionAppendResult(seq uint64, err error) (uint64, error) {
	if errors.Is(err, eventlog.ErrConflict) {
		return 0, execAppendConflict
	}
	return seq, err
}

func (s *Service) updateExecution(ctx context.Context, sid string, decide func(context.Context, ExecutionStores, *session.State) (session.Decision, error)) error {
	if s.ExecutionTransaction == nil || s.Store == nil || s.Store.Log == nil || s.Store.Clock == nil || s.Effects == nil {
		return ErrExecutionConfiguration
	}
	for range session.MaxCommitRetries {
		if err := s.checkExecutionDeletion(ctx, sid); err != nil {
			return err
		}
		err := s.ExecutionTransaction(ctx, sid, func(tx context.Context, stores ExecutionStores) error {
			if stores.Store == nil || stores.Store.Log == nil || stores.Store.IDs == nil ||
				stores.Store.Clock == nil || stores.Proposals == nil || stores.Effects == nil {
				return ErrExecutionConfiguration
			}
			store := *stores.Store
			// 加载与试写都使用事务内视图，缓存和写后删除复查留在事务外。
			store.Snapshots, store.Outbox, store.Interactions = nil, nil, nil
			store.Log = executionLog{store.Log}
			if store.Waking != nil {
				store.Waking = executionWaking{store.Waking}
			}
			stores.Store = &store
			st, err := store.Load(tx, sid)
			if err != nil {
				return err
			}
			if st.Created == nil {
				return ErrNotFound
			}
			return store.Update(tx, st, func(st *session.State) (session.Decision, error) {
				return decide(tx, stores, st)
			})
		})
		if errors.Is(err, execAppendConflict) || errors.Is(err, eventlog.ErrConflict) {
			continue
		}
		// 即使事务返回丢回包之类的错误，也可能已经成功提交。
		return s.recheckExecutionDeletion(context.WithoutCancel(ctx), sid, err)
	}
	return session.ErrTooManyConflicts
}

func (s *Service) recheckExecutionDeletion(ctx context.Context, sid string, writeErr error) error {
	gone, err := lifecycle.Recheck(ctx, s.Deletions, sid, func(ctx context.Context) error {
		t, err := s.Deletions.Get(ctx, sid)
		if err != nil {
			return err
		}
		// 已完成的墓碑不会再出现在 Pending 中。先入队以清扫迟到的唤醒并重试失败的撤回。
		err = s.enqueueJanitor(ctx, sid, t.BusinessLine)
		err = errors.Join(err, s.Effects.DeleteSession(ctx, sid))
		if s.ProposalReceipts != nil {
			err = errors.Join(err, s.ProposalReceipts.DeleteSession(ctx, sid))
		}
		if s.Store.Outbox != nil {
			err = errors.Join(err, s.Store.Outbox.DeleteSession(ctx, sid))
		}
		if s.InputAcceptances != nil {
			err = errors.Join(err, s.InputAcceptances.DeleteSession(ctx, sid))
		}
		if index := s.interactionIndex(); index != nil {
			err = errors.Join(err, index.DeleteSession(ctx, sid))
		}
		if s.Summaries != nil {
			err = errors.Join(err, s.Summaries.DeleteSession(ctx, sid))
		}
		// 未完成的清扫仍需读取日志清理外部引用。
		if t.CompletedAt.IsZero() {
			return err
		}
		if s.Store.Snapshots != nil {
			err = errors.Join(err, s.Store.Snapshots.Delete(ctx, sid))
		}
		return errors.Join(err, s.Store.Log.Delete(ctx, sid))
	})
	if gone || errors.Is(writeErr, effect.ErrDeleted) {
		return errors.Join(session.ErrGone, err)
	}
	return errors.Join(writeErr, err)
}

// EffectPolicy 由受信目录和披露裁决提供，意图不能声明自身的审批或重投权限。
type EffectPolicy struct {
	ExitKind                policy.ExitKind
	LocalDestination        bool
	DestinationBusinessLine string
	AllowedDestinations     []string
	AllowUntrusted          bool
	AdapterID               string
	Capability              *v1.AdapterCapabilitySpec
	AllowWithoutApproval    bool
	RequiredParams          []string
	Prepared                *v1.PrepareResponse
	ReconcileUntil          time.Time
	BudgetCharges           map[string]int64
}

// EffectPolicyResolver 根据 Session 权限、当前授权和输入标签裁定能力与目的端。
type EffectPolicyResolver func(context.Context, *session.State, *v1.EffectIntent) (EffectPolicy, error)

const budgetEffectPrefix = "effb"

func executionBudgetKey(st *session.State, exec *session.Execution) usage.BudgetKey {
	return usage.BudgetKey{BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(), RootExecID: exec.RootExecID}
}

func (s *Service) planEffects(ctx context.Context, st *session.State, exec *session.Execution, p *v1.Proposal, digest string, preflight *proposalDisclosure) (
	[]effect.Effect, map[string]string, []usage.BudgetReserveRequest, error,
) {
	if len(p.GetIntents()) == 0 {
		return nil, nil, nil, nil
	}
	if s.ResolveEffect == nil {
		return nil, nil, nil, ErrExecutionConfiguration
	}
	rows := make([]effect.Effect, 0, len(p.GetIntents()))
	mapping := make(map[string]string, len(p.GetIntents()))
	var requests []usage.BudgetReserveRequest
	for _, intent := range p.GetIntents() {
		checked := preflight.intents[intent.GetIntentId()]
		rules := checked.rules
		id, err := proposalEffectID(st.SessionID, p, digest, intent, rules)
		if len(rules.BudgetCharges) > 0 {
			if s.Budgets == nil {
				return nil, nil, nil, ErrExecutionConfiguration
			}
			for dim, amount := range rules.BudgetCharges {
				if dim == "" || amount <= 0 {
					return nil, nil, nil, usage.ErrBudgetConflict
				}
				requests = append(requests, usage.BudgetReserveRequest{
					BudgetReservationKey: usage.BudgetReservationKey{BudgetKey: executionBudgetKey(st, exec), EffectID: id, Dimension: dim},
					SessionID:            st.SessionID, Amount: amount, At: s.Store.Clock.Now(),
				})
			}
		}
		if err != nil {
			return nil, nil, nil, err
		}
		row, err := s.planEffect(ctx, st, exec.ExecID, p.GetProposalId(), id, intent, rules, checked.binding)
		if err != nil {
			return nil, nil, nil, err
		}
		rows = append(rows, row)
		mapping[intent.GetIntentId()] = id
	}
	slices.SortFunc(requests, func(a, b usage.BudgetReserveRequest) int {
		if order := strings.Compare(a.EffectID, b.EffectID); order != 0 {
			return order
		}
		return strings.Compare(a.Dimension, b.Dimension)
	})
	return rows, mapping, requests, nil
}

func proposalEffectID(sid string, p *v1.Proposal, digest string, intent *v1.EffectIntent, rules EffectPolicy) (string, error) {
	if len(rules.BudgetCharges) == 0 {
		return executionID("eff", sid, p.GetProposalId(), intent.GetIntentId())
	}
	// 绑定提案内容和额度，防止异摘要重试或目录变更共用同一预留。
	charges, err := json.Marshal(rules.BudgetCharges)
	if err != nil {
		return "", err
	}
	return executionID(budgetEffectPrefix, sid, p.GetProposalId(), digest, intent.GetIntentId(), string(charges))
}

func (s *Service) planEffect(ctx context.Context, st *session.State, execID, proposalID, id string, intent *v1.EffectIntent, rules EffectPolicy, binding disclosureBinding) (effect.Effect, error) {
	raw, err := proto.Marshal(rules.Capability)
	if err != nil {
		return effect.Effect{}, err
	}
	spec, err := v1.DecodeAdapterCapabilitySpecProto(raw)
	if err != nil {
		return effect.Effect{}, err
	}
	if rules.AdapterID == "" || intent.GetResource() == "" ||
		(intent.GetCapabilityId() != "" && intent.GetCapabilityId() != spec.GetCapabilityId()) ||
		(intent.GetCapabilityVersion() != "" && intent.GetCapabilityVersion() != spec.GetCapabilityVersion()) {
		return effect.Effect{}, ErrInvalid
	}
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
		Prepared: rules.Prepared,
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
	if !in.RequiresPrepare {
		row.ParamsJSON = string(intent.GetParamsJson())
		if proj := intent.GetSafetyProjection(); proj != nil {
			projBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(proj)
			if err != nil {
				return effect.Effect{}, err
			}
			row.SafetyProjectionProto = string(projBytes)
		}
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

// EffectDispatchAdapter 是 L0 注册的派发端。接收方在执行前仍须核对命令、凭证和截止时间。
type EffectDispatchAdapter struct {
	ID                 string
	InitialReconcileAt time.Time
	Command            effect.ApprovalInput
	Dispatch           func(context.Context, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error)
}

// DispatchEffect 原子提交第一笔派发记录后才把命令交给适配器。
func (s *Service) DispatchEffect(ctx context.Context, sid, effectID string, adapter EffectDispatchAdapter, proof effect.ApprovalProof) (err error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return err
	}
	if adapter.ID == "" || adapter.Dispatch == nil || effectID == "" {
		return ErrInvalid
	}
	span := s.Tracer.Start(tracing.EffectDispatch, tracing.Session(sid), tracing.EffectID(effectID))
	defer func() { span.End(model.TraceOutcome(err)) }()
	key := effect.Key{SessionID: sid, EffectID: effectID}
	var rootSessionID string
	if isBudgetedEffect(effectID) {
		var err error
		rootSessionID, err = s.checkEffectBudgetForDispatch(ctx, key)
		if err != nil {
			return err
		}
	}
	command := adapter.Command
	command.ParamsJSON = slices.Clone(command.ParamsJSON)
	command.RequiredParams = slices.Clone(command.RequiredParams)
	command.Projection = proto.CloneOf(command.Projection)
	command.Prepared = proto.CloneOf(command.Prepared)
	checkedAt, err := s.checkEffectDisclosure(ctx, key, adapter.ID, command, &proof)
	if err != nil {
		return err
	}
	var sent effect.Effect
	err = s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		if st.Closed != nil || st.DispatchedEffects[effectID] || st.Seq != checkedAt {
			return session.Decision{}, ErrConflict
		}
		if _, ok := st.EffectStates[effectID]; !ok {
			return session.Decision{}, ErrNotFound
		}
		row, err := stores.Effects.Get(ctx, key)
		if err != nil {
			return session.Decision{}, err
		}
		if row.Key != key || row.AdapterID != adapter.ID {
			return session.Decision{}, ErrInvalid
		}
		exec := st.Executions[row.ExecID]
		if exec != nil && !executionSourceRunOpen(st, exec) {
			return session.Decision{}, ErrConflict
		}
		setExecutionTrace(span, exec)
		command.ApprovalTarget = approvalTarget(st, row, command.Approver, command.RevocationEpoch)
		verified, err := s.authorizeEffectDispatch(ctx, stores.Effects, row, command, proof)
		if err != nil {
			return session.Decision{}, err
		}
		reconcileAt := stores.Store.Clock.Now().Add(effectCallTimeout)
		if !adapter.InitialReconcileAt.IsZero() {
			reconcileAt = adapter.InitialReconcileAt
		}
		sent, err = stores.Effects.MarkDispatchStarted(ctx, key, effect.Dispatch{
			Proof: verified, ReconcileAt: reconcileAt,
		})
		if err != nil {
			return session.Decision{}, err
		}
		event := &v1.Event{
			Envelope: executionEnvelope(st, st.Executions[sent.ExecID]),
			Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: sent.EffectID, AdapterId: sent.AdapterID, CapabilityVersion: sent.CapabilityVersion,
				DeliveryNo: uint64(sent.DeliveryNo), DispatchEpoch: uint64(sent.DispatchEpoch),
				ParamsSha256: sent.ParamsSHA256, ApprovalProofId: sent.ApprovalProofID, Recipient: sent.Recipient,
			}},
		}
		return session.Decision{Events: []*v1.Event{event}}, nil
	})
	if err != nil {
		return err
	}
	if err := s.checkDispatchStillOpen(ctx, sid, key); err != nil {
		return err
	}
	if rootSessionID != "" && rootSessionID != sid {
		if err := s.checkExecutionDeletion(ctx, rootSessionID); err != nil {
			return err
		}
	}
	if _, err := s.checkEffectDisclosure(ctx, key, adapter.ID, command, &proof); err != nil {
		return err
	}
	remaining := sent.ReconcileUntil.Sub(s.Store.Clock.Now())
	if remaining <= 0 {
		return effect.ErrTransition
	}
	callCtx, cancel := context.WithTimeout(span.Context(ctx), min(remaining, effectCallTimeout))
	proof.ID = sent.ApprovalProofID
	ev, callErr := adapter.Dispatch(callCtx, sent, command, proof)
	cancel()
	if ev == nil {
		return callErr
	}
	if ev.Key != key {
		return errors.Join(callErr, effect.ErrInvalid)
	}
	return errors.Join(callErr, s.RecordEffectEvidence(context.WithoutCancel(ctx), *ev))
}

func isBudgetedEffect(id string) bool { return strings.HasPrefix(id, budgetEffectPrefix+"_v1_") }

type InteractionOpenRequest struct {
	EffectID, InteractionID, Kind string
	Version                       uint64
	ResponderScope                []string
	Deadline                      time.Time
	PayloadRef                    string
}

type InteractionResponse struct {
	EffectID, InteractionID, ResponseID, Responder, ResponseSHA256, ResponseRef string
	Version                                                                     uint64
	Provenance                                                                  v1.Provenance
	DataLabels                                                                  []string
}

// FindInteractionResponse 查询已落盘的同幂等键交互响应，供 HTTP 内联重试复用已有响应工件引用而不重复写入工件。
func (s *Service) FindInteractionResponse(ctx context.Context, sid, interactionID, responseID, responseSHA256 string) (InteractionResponse, bool, error) {
	index := s.interactionIndex()
	if s == nil || index == nil || s.Store == nil || s.Store.Log == nil {
		return InteractionResponse{}, false, nil
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return InteractionResponse{}, false, err
	}
	indexed, err := index.Lookup(ctx, sid, interactionID, st.Seq)
	if err != nil {
		if errors.Is(err, interaction.ErrNotReady) {
			return InteractionResponse{}, false, nil
		}
		return InteractionResponse{}, false, err
	}
	if indexed.RespondedSeq == 0 || indexed.ResponseID != responseID || indexed.ResponseDigest != responseSHA256 {
		return InteractionResponse{}, false, nil
	}
	prior, err := readInteractionEvent(ctx, s.Store.Log, sid, indexed.RespondedSeq)
	if err != nil {
		return InteractionResponse{}, false, err
	}
	r := prior.GetInteractionResponded()
	if r == nil {
		return InteractionResponse{}, false, nil
	}
	return InteractionResponse{
		EffectID:       r.GetInteractionId(),
		InteractionID:  r.GetInteractionId(),
		ResponseID:     r.GetResponseId(),
		Responder:      r.GetResponder(),
		ResponseSHA256: r.GetResponseSha256(),
		ResponseRef:    r.GetResponseRef(),
		Version:        r.GetVersion(),
	}, true, nil
}

// OpenInteraction 将端侧可见的开启事件与开始派发的账本记录原子提交。
func (s *Service) OpenInteraction(ctx context.Context, sid string, req InteractionOpenRequest) (err error) {
	defer func() { err = interactionEffectError(err) }()
	if req.EffectID == "" || req.Version == 0 || (req.InteractionID != "" && req.InteractionID != req.EffectID) {
		return ErrInvalid
	}
	var deadline *timestamppb.Timestamp
	if !req.Deadline.IsZero() {
		deadline = timestamppb.New(req.Deadline)
		if err := deadline.CheckValid(); err != nil {
			return ErrInvalid
		}
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return err
	}
	key := effect.Key{SessionID: sid, EffectID: req.EffectID}
	if isBudgetedEffect(req.EffectID) {
		if _, err := s.checkEffectBudgetForDispatch(ctx, key); err != nil {
			return err
		}
	}
	if s.Effects == nil {
		return ErrExecutionConfiguration
	}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	command := effect.ApprovalInput{}
	if req.PayloadRef != "" {
		if err := s.checkExecutionArtifact(ctx, sid, req.PayloadRef); err != nil {
			return err
		}
		command.Projection = &v1.SafetyProjection{ArtifactRefs: []string{req.PayloadRef}}
	}
	var proofPtr *effect.ApprovalProof
	if row.ApprovalProofID != "" {
		p := ApprovalProofFromEffect(row)
		proofPtr = &p
	}
	checkedAt, err := s.checkEffectDisclosure(ctx, key, row.AdapterID, command, proofPtr)
	if err != nil {
		return err
	}
	span := s.Tracer.Start(tracing.InteractionOpen, tracing.Session(sid), tracing.EffectID(req.EffectID))
	defer func() { span.End(model.TraceOutcome(err)) }()
	return s.updateInteraction(ctx, sid, key.EffectID, func(ctx context.Context, stores ExecutionStores, st *session.State, indexed interaction.Row) (session.Decision, error) {
		if st.Closed != nil || indexed.OpenedSeq != 0 || st.DispatchedEffects[key.EffectID] || st.Seq != checkedAt {
			return session.Decision{}, ErrConflict
		}
		track, ok := st.EffectStates[key.EffectID]
		if !ok {
			return session.Decision{}, ErrNotFound
		}
		if track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			return session.Decision{}, ErrConflict
		}
		row, err := interactionEffect(ctx, stores, st, key)
		if err != nil {
			return session.Decision{}, err
		}
		exec := st.Executions[row.ExecID]
		setExecutionTrace(span, exec)
		if exec != nil && !executionSourceRunOpen(st, exec) {
			return session.Decision{}, ErrConflict
		}
		reconcileAt := row.ReconcileUntil
		if deadline != nil {
			if !req.Deadline.After(stores.Store.Clock.Now()) || req.Deadline.After(row.ReconcileUntil) {
				return session.Decision{}, ErrInvalid
			}
			reconcileAt = req.Deadline
		}
		if req.PayloadRef != "" {
			if err := s.checkExecutionArtifact(ctx, sid, req.PayloadRef); err != nil {
				return session.Decision{}, err
			}
		}
		var verified effect.VerifiedApproval
		if row.ApprovalProofID != "" {
			cmd, cmdErr := approvalInputFromEffect(st, row)
			if cmdErr != nil {
				return session.Decision{}, cmdErr
			}
			verified, err = s.authorizeEffectDispatch(ctx, stores.Effects, row, cmd, ApprovalProofFromEffect(row))
			if err != nil {
				return session.Decision{}, err
			}
		}
		row, err = stores.Effects.MarkDispatchStarted(ctx, key, effect.Dispatch{Proof: verified, ReconcileAt: reconcileAt})
		if err != nil {
			return session.Decision{}, err
		}
		return session.Decision{Events: []*v1.Event{
			{Envelope: executionEnvelope(st, exec), Payload: &v1.Event_EffectDispatched{EffectDispatched: &v1.EffectDispatched{
				EffectId: row.EffectID, AdapterId: row.AdapterID, CapabilityVersion: row.CapabilityVersion,
				DeliveryNo: uint64(row.DeliveryNo), DispatchEpoch: uint64(row.DispatchEpoch),
				ParamsSha256: row.ParamsSHA256, ApprovalProofId: row.ApprovalProofID, Recipient: row.Recipient,
			}}},
			{Envelope: executionEnvelope(st, exec), Payload: &v1.Event_InteractionOpened{InteractionOpened: &v1.InteractionOpened{
				InteractionId: key.EffectID, ExecId: row.ExecID, Kind: req.Kind, Version: req.Version,
				ResponderScope: slices.Clone(req.ResponderScope), Deadline: deadline, PayloadRef: req.PayloadRef,
			}}},
		}}, nil
	})
}

// RespondInteraction 只允许首个有效设备响应完成效果，随后用日志核对重放。
func (s *Service) RespondInteraction(ctx context.Context, sid string, resp InteractionResponse) (err error) {
	defer func() { err = interactionEffectError(err) }()
	digest, digestErr := hex.DecodeString(resp.ResponseSHA256)
	if resp.EffectID == "" || resp.ResponseID == "" || resp.Responder == "" || resp.Version == 0 ||
		(resp.InteractionID != "" && resp.InteractionID != resp.EffectID) ||
		digestErr != nil || len(digest) != sha256.Size || hex.EncodeToString(digest) != resp.ResponseSHA256 {
		return ErrInvalid
	}
	if _, ok := v1.Provenance_name[int32(resp.Provenance)]; !ok {
		return policy.ErrDenied
	}
	labels, err := policy.NormalizeLabels(resp.DataLabels)
	if err != nil {
		return err
	}
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return err
	}
	key := effect.Key{SessionID: sid, EffectID: resp.EffectID}
	span := s.Tracer.Start(tracing.InteractionRespond, tracing.Session(sid), tracing.EffectID(resp.EffectID))
	defer func() { span.End(model.TraceOutcome(err)) }()
	var budget usage.BudgetKey
	var committed effect.Effect
	err = s.updateInteraction(ctx, sid, key.EffectID, func(ctx context.Context, stores ExecutionStores, st *session.State, indexed interaction.Row) (session.Decision, error) {
		budget, committed = usage.BudgetKey{}, effect.Effect{}
		if st.Closed != nil && indexed.RespondedSeq == 0 {
			return session.Decision{}, ErrConflict
		}
		row, err := interactionEffect(ctx, stores, st, key)
		if err != nil {
			return session.Decision{}, err
		}
		user := st.Created.GetEndUser()
		userDevice := user != "" && (resp.Responder == user || strings.HasPrefix(resp.Responder, user+"/"))
		if !userDevice && resp.Responder != row.Recipient {
			return session.Decision{}, policy.ErrDenied
		}
		provenance := resp.Provenance
		if provenance == v1.Provenance_PROVENANCE_UNSPECIFIED {
			provenance = v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED
			if userDevice {
				provenance = v1.Provenance_PROVENANCE_USER_DIRECT
			}
		}
		if !userDevice && !policy.ExternalProvenance(provenance) {
			return session.Decision{}, policy.ErrDenied
		}
		exec := st.Executions[row.ExecID]
		setExecutionTrace(span, exec)
		response := &v1.InteractionResponded{InteractionId: key.EffectID, Version: resp.Version,
			ResponseId: resp.ResponseID, Responder: resp.Responder, ResponseSha256: resp.ResponseSHA256, ResponseRef: resp.ResponseRef}
		if indexed.OpenedSeq == 0 || indexed.ExecID != row.ExecID {
			return session.Decision{}, ErrConflict
		}
		if scope := indexed.ResponderScope; len(scope) > 0 &&
			!slices.Contains(scope, resp.Responder) && !(userDevice && slices.Contains(scope, user)) {
			return session.Decision{}, policy.ErrDenied
		}
		if indexed.RespondedSeq != 0 {
			if indexed.ResponseDigest != resp.ResponseSHA256 || indexed.ResponseID != resp.ResponseID {
				return session.Decision{}, ErrConflict
			}
			prior, err := readInteractionEvent(ctx, stores.Store.Log, sid, indexed.RespondedSeq)
			if err != nil {
				return session.Decision{}, err
			}
			if !proto.Equal(prior.GetInteractionResponded(), response) ||
				!interactionResponseTaintMatches(prior.GetEnvelope(), provenance, labels) {
				return session.Decision{}, ErrConflict
			}
			if isBudgetedEffect(key.EffectID) {
				budget, committed = executionBudgetKey(st, exec), row
			}
			return session.Decision{}, nil
		}
		track, ok := st.EffectStates[key.EffectID]
		if !ok || !st.DispatchedEffects[key.EffectID] ||
			track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE ||
			track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING ||
			indexed.InvalidatedSeq != 0 || st.SupersededRuns[indexed.SourceRunID] || indexed.Version != resp.Version {
			return session.Decision{}, ErrConflict
		}
		if resp.ResponseRef != "" {
			meta, err := s.executionArtifact(ctx, sid, resp.ResponseRef)
			if err != nil {
				return session.Decision{}, err
			}
			if meta.SHA256 != resp.ResponseSHA256 {
				return session.Decision{}, ErrInvalid
			}
		}
		deadline := indexed.Deadline
		if deadline.IsZero() {
			deadline = row.ReconcileUntil
		}
		if !stores.Store.Clock.Now().Before(deadline) {
			return session.Decision{}, ErrConflict
		}
		row, inserted, err := stores.Effects.RecordEvidence(ctx, effect.Evidence{
			Key: key, ReceiverReceiptID: resp.ResponseID, AdapterID: row.AdapterID, Recipient: row.Recipient,
			ParamsSHA256: row.ParamsSHA256, DispatchEpoch: row.DispatchEpoch, Outcome: effect.Succeeded, EvidenceRef: resp.ResponseRef,
		})
		if err != nil {
			return session.Decision{}, err
		}
		if !inserted || row.OutcomeKnowledge != effect.Succeeded || row.CancelDisposition != effect.CancelNone {
			return session.Decision{}, ErrConflict
		}
		if isBudgetedEffect(key.EffectID) {
			budget, committed = executionBudgetKey(st, exec), row
		}
		var envelope *v1.EventEnvelope
		if len(labels) > 0 || provenance != v1.Provenance_PROVENANCE_USER_DIRECT {
			envelope = executionEnvelope(st, exec)
			declared := session.TaintEnvelope(st, policy.DeclareConsentLabels(labels, st.Created.GetBusinessLine()))
			envelope.Provenance, envelope.DataLabels, envelope.Mandatory = provenance, declared.DataLabels, declared.Mandatory
		}
		return session.Decision{Wake: true, Events: []*v1.Event{
			{Envelope: envelope, Payload: &v1.Event_InteractionResponded{InteractionResponded: response}},
			{Envelope: executionEnvelope(st, exec), Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: key.EffectID, FactId: resp.ResponseID, ReceiverReceiptId: resp.ResponseID,
				DispatchEpoch: uint64(row.DispatchEpoch), OutcomeKnowledge: v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED,
				CancelDisposition: v1.CancelDisposition_CANCEL_DISPOSITION_NONE, EvidenceRef: resp.ResponseRef,
			}}},
		}}, nil
	})
	if !budget.Valid() || errors.Is(err, session.ErrGone) {
		return err
	}
	post := context.WithoutCancel(ctx)
	if err != nil {
		// 事务回包可能丢失。回读确认已经成功后才结算预算。
		current, readErr := s.Effects.Get(post, committed.Key)
		if readErr != nil {
			return errors.Join(err, readErr)
		}
		committed = current
	}
	if committed.OutcomeKnowledge == effect.Succeeded {
		return errors.Join(err, s.reconcileEffectBudget(post, budget, committed, effect.Succeeded))
	}
	return err
}

func interactionEffectError(err error) error {
	if errors.Is(err, effect.ErrNotFound) {
		return errors.Join(ErrNotFound, err)
	}
	return err
}

func interactionResponseTaintMatches(prior *v1.EventEnvelope, provenance v1.Provenance, labels []string) bool {
	// 用户直源且无标签的旧事件省略信封。执行代次属于派发上下文。
	priorProvenance := prior.GetProvenance()
	if prior == nil {
		priorProvenance = v1.Provenance_PROVENANCE_USER_DIRECT
	}
	priorLabels, err := policy.NormalizeLabels(prior.GetDataLabels())
	return err == nil && priorProvenance == provenance && slices.Equal(priorLabels, labels)
}

func isInteractionEffect(st *session.State, id string) bool {
	var binding disclosureBinding
	return json.Unmarshal(st.EffectDisclosures[id], &binding) == nil && binding.Kind == v1.EffectKind_EFFECT_KIND_INTERACTION
}

func interactionEffect(ctx context.Context, stores ExecutionStores, st *session.State, key effect.Key) (effect.Effect, error) {
	row, err := stores.Effects.Get(ctx, key)
	if err != nil {
		return effect.Effect{}, err
	}
	if row.Key != key || st.Executions[row.ExecID] == nil {
		return effect.Effect{}, ErrExecutionConfiguration
	}
	if !isInteractionEffect(st, key.EffectID) {
		return effect.Effect{}, ErrInvalid
	}
	return row, nil
}

func (s *Service) checkEffectBudgetForDispatch(ctx context.Context, key effect.Key) (string, error) {
	if s.Budgets == nil || s.Effects == nil {
		return "", ErrExecutionConfiguration
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return "", err
	}
	st, err := s.Load(ctx, key.SessionID)
	if err != nil {
		return "", err
	}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return "", err
	}
	exec := st.Executions[row.ExecID]
	if exec == nil {
		return "", ErrConflict
	}
	k := executionBudgetKey(st, exec)
	b, err := s.Budgets.GetBudget(ctx, k.BusinessLine, k.EndUser, k.RootExecID)
	if err != nil {
		return "", err
	}
	if err := checkCallBudget(st, exec, b); err != nil {
		return "", err
	}
	if err := s.checkExecutionDeletion(ctx, b.RootSessionID); err != nil {
		return "", err
	}
	rows, err := s.effectBudgetRows(ctx, k, key)
	if err != nil {
		return "", err
	}
	for _, r := range rows {
		if r.State != usage.BudgetReserved {
			return "", usage.ErrBudgetTransition
		}
	}
	deleted, err := lifecycle.EndUserDeleted(ctx, s.Deletions, k.BusinessLine, k.EndUser)
	if deleted {
		return "", session.ErrGone
	}
	return b.RootSessionID, err
}

func (s *Service) effectBudgetRows(ctx context.Context, k usage.BudgetKey, key effect.Key) ([]usage.BudgetReservation, error) {
	if s.Budgets == nil || !k.Valid() {
		return nil, ErrExecutionConfiguration
	}
	rows, err := s.Budgets.ListReservations(ctx, k, key.EffectID)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, usage.ErrBudgetNotFound
	}
	for _, row := range rows {
		if row.SessionID != key.SessionID {
			return nil, usage.ErrBudgetConflict
		}
	}
	return rows, nil
}

// CancelEffect 先提交取消事实，只有确认未派发才能释放占用。重复请求继续补做对账。
func (s *Service) CancelEffect(ctx context.Context, sid, effectID string) error {
	return s.cancelEffect(ctx, sid, effectID, "")
}

func (s *Service) cancelExecutionEffects(ctx context.Context, st *session.State, runID, reason string) error {
	if st == nil || st.Closed != nil || s.Effects == nil || s.ExecutionTransaction == nil {
		return nil
	}
	var errs []error
	for _, exec := range st.RunExecutions(runID) {
		for _, effectID := range exec.PendingEffectIDs(st) {
			if err := s.cancelEffect(ctx, st.SessionID, effectID, reason); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *Service) cancelEffect(ctx context.Context, sid, effectID, reason string) error {
	return s.cancelEffectWithProof(ctx, sid, effectID, reason, "")
}

// CancelExpiredApproval 仅消费账本上已过期、尚未派发的批准。并发派发获胜时继续走对账。
func (s *Service) CancelExpiredApproval(ctx context.Context, key effect.Key) error {
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	if row.ApprovalProofID == "" || row.DispatchStage != effect.Ready {
		return ErrConflict
	}
	if row.CancelDisposition == effect.CancelNone {
		st, err := s.Load(ctx, key.SessionID)
		if err != nil {
			return err
		}
		if err := row.CheckApprovalLifetime(st.Created.GetBusinessLine(), s.KernelKeys, s.Store.Clock.Now()); !errors.Is(err, auth.ErrApprovalExpired) {
			if err != nil {
				return err
			}
			return ErrConflict
		}
	}
	return s.cancelEffectWithProof(ctx, key.SessionID, key.EffectID, "approval_expired", row.ApprovalProofID)
}

func (s *Service) cancelEffectWithProof(ctx context.Context, sid, effectID, reason, proofID string) error {
	key := effect.Key{SessionID: sid, EffectID: effectID}
	var cancelled effect.Effect
	var budget usage.BudgetKey
	err := s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		cancelled, budget = effect.Effect{}, usage.BudgetKey{}
		track, exists := st.EffectStates[effectID]
		if !exists {
			return session.Decision{}, ErrNotFound
		}
		isReplay := track.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE
		var row effect.Effect
		var err error
		if isReplay {
			row, err = stores.Effects.Get(ctx, key)
		} else {
			if st.Closed != nil {
				return session.Decision{}, ErrConflict
			}
			if proofID != "" {
				current, err := stores.Effects.Get(ctx, key)
				if err != nil {
					return session.Decision{}, err
				}
				if current.DispatchStage != effect.Ready || current.ApprovalProofID != proofID || current.DeliveryNo != 0 || st.DispatchedEffects[effectID] {
					return session.Decision{}, ErrConflict
				}
			}
			row, err = stores.Effects.RequestCancel(ctx, key)
		}
		if err != nil {
			return session.Decision{}, err
		}
		cancelled = row
		exec := st.Executions[row.ExecID]
		if isBudgetedEffect(effectID) {
			if exec == nil {
				return session.Decision{}, ErrExecutionConfiguration
			}
			budget = executionBudgetKey(st, exec)
		}
		if isReplay {
			return session.Decision{}, nil
		}
		env := executionEnvelope(st, exec)
		events := []*v1.Event{{
			Envelope: env,
			Payload:  &v1.Event_EffectCancelRequested{EffectCancelRequested: &v1.EffectCancelRequested{EffectId: effectID, Reason: reason}},
		}}
		if row.AdapterID == effect.OutputAdapterID && row.CancelDisposition == effect.CancelledBeforeDispatch && exec != nil {
			runID := exec.SourceRunID
			if runID == "" {
				runID = exec.ExecID
			}
			if r := st.Run(runID); r != nil && (!r.Status.Terminal() || r.Status == session.RunInterrupted) {
				blockReason := reason
				if blockReason == "" {
					blockReason = "interrupted"
				}
				events = append(events, &v1.Event{
					Envelope: env,
					Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
						RunId: runID, Attempt: r.Attempt, ProposalId: row.ProposalID, EffectId: effectID, Reason: blockReason,
					}},
				})
			}
		}
		return session.Decision{Events: events, Wake: true}, nil
	})
	if err == nil && budget.Valid() && cancelled.CancelDisposition == effect.CancelledBeforeDispatch {
		return s.reconcileEffectBudget(context.WithoutCancel(ctx), budget, cancelled, effect.Pending)
	}
	return err
}

const effectCallTimeout = 5 * time.Second

func (s *Service) authorizeEffectDispatch(ctx context.Context, ledger effect.Effects, row effect.Effect,
	command effect.ApprovalInput, proof effect.ApprovalProof) (effect.VerifiedApproval, error) {
	var verified effect.VerifiedApproval
	if row.DispatchStage == effect.Ready && row.ApprovalProofID == "" {
		binding, err := s.EffectApproval.Bind(ctx, command)
		if err == nil && (binding.ParamsSHA256 != row.ParamsSHA256 || binding.ProjectionSHA256 != row.ProjectionSHA256) {
			err = effect.ErrInvalid
		}
		return verified, err
	}
	if s.KernelKeys == nil {
		return verified, ErrExecutionConfiguration
	}
	if row.DispatchStage == effect.AwaitingApproval || row.DispatchStage == effect.Planned {
		approved, err := s.EffectApproval.VerifyApproval(ctx, s.KernelKeys, proof.Token, command)
		if err != nil {
			return verified, err
		}
		if _, err := ledger.Approve(ctx, row.Key, approved); err != nil {
			return verified, err
		}
	}
	return s.EffectApproval.VerifyDispatch(ctx, s.KernelKeys, proof.Token, command)
}

func (s *Service) checkDispatchStillOpen(ctx context.Context, sid string, key effect.Key) error {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return err
	}
	st, err := s.Store.Load(ctx, sid)
	if err != nil {
		return err
	}
	if st.Created == nil || st.Closed != nil || !st.DispatchedEffects[key.EffectID] {
		return ErrConflict
	}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	if row.CancelDisposition != effect.CancelNone || row.OutcomeKnowledge != effect.Pending || !s.Store.Clock.Now().Before(row.ReconcileUntil) {
		return ErrConflict
	}
	return s.checkExecutionDeletion(ctx, sid)
}

// RecordEffectEvidence 只接收已认证适配器传入、绑定到现有效果的证据。
func (s *Service) RecordEffectEvidence(ctx context.Context, ev effect.Evidence) error {
	return s.recordEffectEvidenceWithEvents(ctx, ev, nil)
}

func (s *Service) recordEffectEvidenceWithEvents(ctx context.Context, ev effect.Evidence, preEvents []*v1.Event) (err error) {
	defer func() {
		// 对账器按效果错误判断已经清理的认领，同时保留服务调用方原有的错误分类。
		switch {
		case errors.Is(err, session.ErrGone):
			err = errors.Join(err, effect.ErrDeleted)
		case errors.Is(err, ErrNotFound):
			err = errors.Join(err, effect.ErrNotFound)
		}
	}()
	if err := s.checkExecutionDeletion(ctx, ev.SessionID); err != nil {
		return err
	}
	span := s.Tracer.Start(tracing.EffectReconcile, tracing.Session(ev.SessionID), tracing.EffectID(ev.EffectID))
	defer func() { span.End(model.TraceOutcome(err)) }()
	var budget usage.BudgetKey
	var committed effect.Effect
	err = s.updateExecution(ctx, ev.SessionID, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		budget, committed = usage.BudgetKey{}, effect.Effect{}
		if !st.DispatchedEffects[ev.EffectID] {
			return session.Decision{}, effect.ErrTransition
		}
		ev.AfterClose = st.Closed != nil
		// 旧交互账本可能仍标记为可收迟到证据，关闭屏障以已固化的效果类型为准。
		if ev.AfterClose && isInteractionEffect(st, ev.EffectID) {
			return session.Decision{}, effect.ErrTransition
		}
		row, inserted, err := stores.Effects.RecordEvidence(ctx, ev)
		if err != nil {
			return session.Decision{}, err
		}
		exec := st.Executions[row.ExecID]
		setExecutionTrace(span, exec)
		if isBudgetedEffect(row.EffectID) {
			if exec == nil {
				return session.Decision{}, ErrExecutionConfiguration
			}
			budget = executionBudgetKey(st, exec)
			committed = row
		}
		if !inserted {
			return session.Decision{}, nil
		}
		factID, err := executionID("fact", st.SessionID, ev.EffectID, ev.ReceiverReceiptID)
		if err != nil {
			return session.Decision{}, err
		}
		outcome, cancel := effectKnowledge(row.OutcomeKnowledge), effectCancellation(row.CancelDisposition)
		if outcome == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED || cancel == v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
			return session.Decision{}, effect.ErrInvalid
		}
		env := executionEnvelope(st, exec)
		if len(ev.Labels) > 0 {
			labels, err := policy.NormalizeLabels(ev.Labels)
			if err != nil {
				return session.Decision{}, err
			}
			tainted := session.TaintEnvelope(st, policy.TaintContext{Labels: labels})
			if env == nil {
				env = tainted
			} else {
				env = proto.CloneOf(env)
				env.DataLabels = tainted.GetDataLabels()
				env.Provenance = tainted.GetProvenance()
			}
		}
		event := &v1.Event{
			Envelope: env,
			Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: ev.EffectID, FactId: factID, ReceiverReceiptId: ev.ReceiverReceiptID,
				DispatchEpoch: uint64(row.DispatchEpoch), OutcomeKnowledge: outcome, CancelDisposition: cancel,
				EvidenceRef: ev.EvidenceRef, EvidenceSha256: ev.EvidenceSHA256, EvidenceMediaType: ev.EvidenceMediaType,
			}},
		}
		events := make([]*v1.Event, 0, len(preEvents)+1)
		events = append(events, preEvents...)
		events = append(events, event)
		prior := st.EffectStates[ev.EffectID]
		wake := !ev.AfterClose && (prior.OutcomeKnowledge != outcome || prior.CancelDisposition != cancel)
		return session.Decision{Events: events, Wake: wake}, nil
	})

	if !budget.Valid() || errors.Is(err, session.ErrGone) {
		return err
	}
	post := context.WithoutCancel(ctx)
	if err != nil {
		// 事务回包可能丢失。只有独立读到持久的结果才补对账。
		current, readErr := s.Effects.Get(post, committed.Key)
		if readErr != nil {
			return errors.Join(err, readErr)
		}
		return errors.Join(err, s.reconcileEffectBudget(post, budget, current, effect.Pending))
	}
	return s.reconcileEffectBudget(post, budget, committed, ev.Outcome)
}

// HoldUnknownEffectBudget 补记对账器直接写下的未知结论。会话关闭后也要保留占用。
func (s *Service) HoldUnknownEffectBudget(ctx context.Context, key effect.Key) error {
	if !isBudgetedEffect(key.EffectID) {
		return nil
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return err
	}
	post := context.WithoutCancel(ctx)
	st, err := s.Load(post, key.SessionID)
	if err != nil {
		return err
	}
	row, err := s.Effects.Get(post, key)
	if err != nil || row.OutcomeKnowledge != effect.Unknown {
		return err
	}
	return s.replayEffectBudget(post, st, row)
}

func (s *Service) replayEffectBudget(ctx context.Context, st *session.State, row effect.Effect) error {
	exec := st.Executions[row.ExecID]
	if exec == nil {
		return ErrExecutionConfiguration
	}
	return s.reconcileEffectBudget(ctx, executionBudgetKey(st, exec), row, row.OutcomeKnowledge)
}

func (s *Service) reconcileEffectBudget(ctx context.Context, k usage.BudgetKey, row effect.Effect, incoming effect.OutcomeKnowledge) error {
	outcome := row.OutcomeKnowledge
	if outcome == effect.Pending && incoming == effect.Unknown {
		outcome = effect.Unknown
	}
	if outcome == effect.Pending {
		return nil
	}
	rows, err := s.effectBudgetRows(ctx, k, row.Key)
	if err != nil {
		return err
	}
	for _, r := range rows {
		err = errors.Join(err, s.applyBudgetOutcome(ctx, row, outcome, r))
	}
	return err
}

func (s *Service) applyBudgetOutcome(ctx context.Context, row effect.Effect, outcome effect.OutcomeKnowledge, r usage.BudgetReservation) error {
	if row.CancelDisposition == effect.CancelledBeforeDispatch && outcome == effect.FailedConfirmed && row.DeliveryNo == 0 && row.DispatchStage != effect.DispatchStarted {
		_, err := s.Budgets.ReleaseUnstarted(ctx, r.BudgetReservationKey, s.Store.Clock.Now())
		return err
	}
	var updateErr error
	switch outcome {
	case effect.Succeeded, effect.FailedConfirmed:
		if row.DispatchStage != effect.DispatchStarted || row.CancelDisposition == effect.CancelledBeforeDispatch {
			return usage.ErrBudgetConflict
		}
		amount := int64(0)
		// 调用次数按派发计费，业务失败也已占用接收方。其他维度保留原结算规则。
		if outcome == effect.Succeeded || r.Dimension == "calls" {
			amount = r.ReservedAmount
		}
		_, updateErr = s.Budgets.Settle(ctx, r.BudgetReservationKey, amount, s.Store.Clock.Now())
	case effect.Unknown, effect.ConflictedReview:
		current, markErr := s.Budgets.MarkUnknown(ctx, r.BudgetReservationKey, s.Store.Clock.Now())
		// 迟到的未知通知可能和真实回执的结清并行。
		if !errors.Is(markErr, usage.ErrBudgetTransition) || current.State != usage.BudgetSettled {
			updateErr = markErr
		}
	}
	return updateErr
}

func effectKnowledge(outcome effect.OutcomeKnowledge) v1.OutcomeKnowledge {
	switch outcome {
	case effect.Pending:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING
	case effect.Succeeded:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_SUCCEEDED
	case effect.FailedConfirmed:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_FAILED_CONFIRMED
	case effect.Unknown:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN
	case effect.ConflictedReview:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_CONFLICTED_REVIEW
	default:
		return v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED
	}
}

func effectCancellation(cancel effect.CancelDisposition) v1.CancelDisposition {
	switch cancel {
	case effect.CancelNone:
		return v1.CancelDisposition_CANCEL_DISPOSITION_NONE
	case effect.CancelRequested:
		return v1.CancelDisposition_CANCEL_DISPOSITION_CANCEL_REQUESTED
	case effect.CancelledBeforeDispatch:
		return v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLED_BEFORE_DISPATCH
	case effect.CancellationAcknowledged:
		return v1.CancelDisposition_CANCEL_DISPOSITION_CANCELLATION_ACKNOWLEDGED
	default:
		return v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED
	}
}

type disclosureBinding struct {
	ConsentVersion      uint32 `json:",omitempty"`
	Exit                policy.ExitKind
	Kind                v1.EffectKind
	Taint               policy.TaintContext
	ArtifactRefs        []string
	RequiresApproval    bool
	ApprovalParams      []string          `json:",omitempty"`
	SourceBinding       *v1.SourceBinding `json:",omitempty"`
	SourceBindingSHA256 string            `json:",omitempty"`
	SourceConsumedSeq   uint64            `json:",omitempty"`
	ModelParams         []byte            `json:",omitempty"`
	BoundParams         []byte            `json:",omitempty"`
}

type checkedDisclosure struct {
	rules   EffectPolicy
	binding disclosureBinding
}

type proposalDisclosure struct {
	seq     uint64
	intents map[string]checkedDisclosure
}

func (s *Service) disclosureEvaluator() *policy.Evaluator {
	if s.Policy != nil {
		return s.Policy
	}
	e := &policy.Evaluator{Consents: s.Consents, CheckContext: func(ctx context.Context) error { return pg.CheckPool(ctx, nil) }}
	if s.Revocations != nil {
		e.Revocations = revocation.Checker{Store: s.Revocations, Deletions: s.Deletions}
	}
	if s.Artifacts != nil {
		e.ArtifactBlocked = s.Artifacts.Stat
	}
	if s.Store != nil {
		e.Clock = s.Store.Clock
	}
	return e
}

func intentExit(kind v1.EffectKind, explicit policy.ExitKind) policy.ExitKind {
	var mapped policy.ExitKind
	switch kind {
	case v1.EffectKind_EFFECT_KIND_OUTPUT:
		mapped = policy.ExitReplyArtifact
	case v1.EffectKind_EFFECT_KIND_INTERACTION:
		mapped = policy.ExitInteractionCard
	case v1.EffectKind_EFFECT_KIND_SCHEDULE:
		mapped = policy.ExitMemoryScheduleWrite
	case v1.EffectKind_EFFECT_KIND_CAPABILITY:
		if explicit == policy.ExitThirdPartyA2A {
			return explicit
		}
		mapped = policy.ExitCapabilityAdapter
	case v1.EffectKind_EFFECT_KIND_CHILD_EXECUTION, v1.EffectKind_EFFECT_KIND_CANCEL:
		mapped = policy.ExitCapabilityAdapter
	}
	if explicit != 0 && explicit != mapped {
		return 0
	}
	return mapped
}

func intentSourceRefs(deps []*v1.SourceVersion, businessLine string) ([]policy.SourceRef, error) {
	if len(deps) == 0 {
		return nil, nil
	}
	out := make([]policy.SourceRef, 0, len(deps))
	for _, dep := range deps {
		if err := validateExternalSourceKind(dep.GetSourceKind()); err != nil {
			return nil, err
		}
		if dep.GetSourceId() == "" || dep.GetSourceEpoch() > math.MaxInt64 {
			return nil, fmt.Errorf("%w: invalid source dependency", ErrInvalid)
		}
		out = append(out, policy.SourceRef{
			BusinessLine: businessLine,
			Kind:         dep.GetSourceKind(),
			ID:           dep.GetSourceId(),
			Epoch:        dep.GetSourceEpoch(),
			VersionRef:   dep.GetVersionRef(),
		})
	}
	return out, nil
}

func effectDisclosureRequest(st *session.State, intent *v1.EffectIntent, rules EffectPolicy, t policy.TaintContext, exit policy.ExitKind) policy.DisclosureRequest {
	allowed := rules.Capability.GetAllowedDataLabels()
	if allowed == nil {
		allowed = []string{}
	}
	capability := &v1.CapabilityVersion{CapabilityId: rules.Capability.GetCapabilityId(), CapabilityVersion: rules.Capability.GetCapabilityVersion()}
	// 发给本会话用户的内置回复不是目录工具。与标准回复一样保留目的端、来源和披露限制。
	if intent.Kind == v1.EffectKind_EFFECT_KIND_OUTPUT && rules.AdapterID == effect.OutputAdapterID && exit == policy.ExitReplyArtifact && rules.LocalDestination && intent.Recipient == st.Created.GetEndUser() && intent.Resource == st.SessionID {
		capability = nil
		allowed = rules.Capability.GetAllowedDataLabels()
	}
	return policy.DisclosureRequest{
		Exit: exit, TaintContext: t, SessionID: st.SessionID, BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
		Destination: intent.GetRecipient(), DestinationBusinessLine: rules.DestinationBusinessLine,
		Local: rules.LocalDestination, AllowUntrusted: rules.AllowUntrusted && !localMemoryEffect(st, intent, rules), AllowedLabels: allowed,
		Capability: capability,
	}
}

func localMemoryEffect(st *session.State, intent *v1.EffectIntent, rules EffectPolicy) bool {
	return intent.GetKind() == v1.EffectKind_EFFECT_KIND_CAPABILITY && intent.GetCapabilityId() == capname.MemorySaveCapability &&
		rules.Capability.GetCapabilityId() == capname.MemorySaveCapability && intent.GetRecipient() == "memory" &&
		rules.LocalDestination && (rules.DestinationBusinessLine == "" || rules.DestinationBusinessLine == st.Created.GetBusinessLine())
}

func effectIntentExit(st *session.State, intent *v1.EffectIntent, rules EffectPolicy) policy.ExitKind {
	if rules.AdapterID == effect.ThirdPartyA2AAdapterID {
		return intentExit(intent.GetKind(), policy.ExitThirdPartyA2A)
	}
	if localMemoryEffect(st, intent, rules) && (rules.ExitKind == 0 || rules.ExitKind == policy.ExitMemoryScheduleWrite) {
		return policy.ExitMemoryScheduleWrite
	}
	return intentExit(intent.GetKind(), rules.ExitKind)
}

func (s *Service) verifyEffectSource(ctx context.Context, st *session.State, exec *session.Execution, id string,
	intent *v1.EffectIntent, rules EffectPolicy, binding disclosureBinding, params []byte) (policy.TaintContext, string, error) {
	if s.SourceWrite == nil || exec == nil || !localMemoryEffect(st, intent, rules) || binding.Exit != policy.ExitMemoryScheduleWrite ||
		rules.Capability.GetRequiresPrepare() || intent.GetCompensationOf() != "" {
		return policy.TaintContext{}, "", policy.ErrDenied
	}
	return s.SourceWrite.VerifySourceWrite(ctx, s.Store, st, memory.SourceWrite{
		RunID: exec.SourceRunID, CommandID: id, Destination: intent.GetRecipient(), Resource: intent.GetResource(),
		Capability: &v1.CapabilityVersion{CapabilityId: rules.Capability.GetCapabilityId(), CapabilityVersion: rules.Capability.GetCapabilityVersion()},
		Binding:    binding.SourceBinding, ConsumedSeq: binding.SourceConsumedSeq, Digest: binding.SourceBindingSHA256,
		ModelParams: binding.ModelParams, Params: params,
	})
}

func (s *Service) precheckProposalDisclosure(ctx context.Context, sid string, p *v1.Proposal, digest string, mandatory v1.MandatoryValidator, conflict **v1.SubmitProposalResponse) (*proposalDisclosure, error) {
	if len(p.GetIntents()) == 0 {
		return nil, nil
	}
	if s.Store == nil || s.Store.Log == nil {
		return nil, ErrExecutionConfiguration
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return nil, errors.Join(policy.ErrDenied, err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return nil, err
	}
	exec, err := s.proposalExecution(st, p)
	if err != nil {
		return nil, err
	}
	facts, err := checkCommitBarrier(ctx, s.Store.Log, st, p)
	if err != nil {
		if errors.Is(err, ErrConflict) {
			*conflict = &v1.SubmitProposalResponse{Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT,
				FactsThrough: st.Seq, StateRev: exec.StateRev, NewFacts: facts, RejectionCode: "unconsumed_facts"}
		}
		return nil, err
	}
	if s.ResolveEffect == nil {
		return nil, ErrExecutionConfiguration
	}
	chargeCalls, err := s.chargeManagedCalls(ctx, st, exec, p.GetIntents())
	if err != nil {
		return nil, err
	}
	checked := &proposalDisclosure{seq: st.Seq, intents: make(map[string]checkedDisclosure, len(p.GetIntents()))}
	base := st.SessionTaintContext()
	evaluator := s.disclosureEvaluator()
	for _, intent := range p.GetIntents() {
		rules, err := s.ResolveEffect(ctx, st, proto.CloneOf(intent))
		if err != nil {
			return nil, err
		}
		// 旧执行可能由适配器按多单位计费，不能用新版单次费率覆盖。
		_, manualCalls := rules.BudgetCharges["calls"]
		if chargeCalls && intent.GetKind() == v1.EffectKind_EFFECT_KIND_CAPABILITY && (exec.CallBudget != nil || !manualCalls) {
			charges := make(map[string]int64)
			maps.Copy(charges, rules.BudgetCharges)
			charges["calls"] = 1
			rules.BudgetCharges = charges
		}
		exit := effectIntentExit(st, intent, rules)
		binding := disclosureBinding{Exit: exit, Kind: intent.GetKind(), ConsentVersion: 2}
		source := base
		if intent.GetSourceBinding() != nil {
			id, err := proposalEffectID(st.SessionID, p, digest, intent, rules)
			if err != nil {
				return nil, err
			}
			candidate := binding
			candidate.SourceBinding, candidate.SourceConsumedSeq = intent.GetSourceBinding(), p.GetConsumedSeq()
			candidate.ModelParams, candidate.BoundParams = intent.GetModelParamsJson(), intent.GetParamsJson()
			boundTaint, sourceDigest, err := s.verifyEffectSource(ctx, st, exec, id, intent, rules, candidate, candidate.BoundParams)
			if err != nil {
				return nil, err
			}
			if evaluator.Revocations == nil {
				// 审批凭证仍绑定将派发的参数。没有撤回权威时，不固化免审来源。
				binding.RequiresApproval = true
			} else {
				candidate.SourceBindingSHA256 = sourceDigest
				binding, source = candidate, boundTaint
			}
		} else if len(intent.GetModelParamsJson()) != 0 {
			return nil, policy.ErrDenied
		}
		if exit == policy.ExitThirdPartyA2A {
			if err := s.checkA2AAncestors(ctx, st); err != nil {
				return nil, err
			}
		}
		intentSources, err := intentSourceRefs(intent.GetSourceDependencies(), st.Created.GetBusinessLine())
		if err != nil {
			return nil, err
		}
		declared := policy.DeclareConsentLabels(intent.GetDataLabels(), st.Created.GetBusinessLine())
		declared.Sources = intentSources
		declared.Mandatory = slices.Concat(p.GetMandatory(), intent.GetMandatory())
		t := policy.Merge(source, declared)
		t = policy.Merge(t, policy.TaintContext{Destinations: rules.AllowedDestinations, RestrictDestinations: rules.AllowedDestinations != nil})
		req := effectDisclosureRequest(st, intent, rules, t, exit)
		req.MandatoryValidator = mandatory
		req.ArtifactRefs = slices.Concat(intent.GetArtifactRefs(), intent.GetSafetyProjection().GetArtifactRefs(), rules.Prepared.GetSafetyProjection().GetArtifactRefs())
		d, err := evaluator.AuthorizeDisclosure(ctx, req)
		if err != nil {
			return nil, err
		}
		t.Labels, t.Destinations, t.RestrictDestinations = d.Labels, d.Destinations, d.RestrictDestinations
		t.ConsentOrigins = d.ConsentOrigins
		// L1 的强制字段已在严格解码与门控中解释；派发重新核对内核继承约束。
		t.Mandatory = source.Mandatory
		binding.Taint, binding.ArtifactRefs = t, req.ArtifactRefs
		binding.RequiresApproval = binding.RequiresApproval || d.RequiredApproval ||
			(localMemoryEffect(st, intent, rules) && binding.SourceBinding == nil && st.MemoryWriteTainted())
		if (!rules.AllowWithoutApproval || binding.RequiresApproval) && !rules.Capability.GetRequiresPrepare() {
			if fields := s.ApprovalFields[rules.AdapterID]; fields != nil {
				names, err := fields(proto.CloneOf(intent))
				if err != nil {
					return nil, err
				}
				rules.RequiredParams = slices.Clone(rules.RequiredParams)
				for _, name := range names {
					if !slices.Contains(rules.RequiredParams, name) {
						rules.RequiredParams = append(rules.RequiredParams, name)
					}
				}
			}
			binding.ApprovalParams = slices.Clone(rules.RequiredParams)
			if err := s.checkApprovalText(ctx, st, intent, rules); err != nil {
				return nil, err
			}
		}
		checked.intents[intent.GetIntentId()] = checkedDisclosure{rules, binding}
	}
	return checked, nil
}

func (s *Service) checkEffectDisclosure(ctx context.Context, key effect.Key, adapterID string, command effect.ApprovalInput, proof *effect.ApprovalProof) (uint64, error) {
	if s.Store == nil || s.Effects == nil {
		return 0, ErrExecutionConfiguration
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return 0, errors.Join(policy.ErrDenied, err)
	}
	st, err := s.Load(ctx, key.SessionID)
	if err != nil {
		return 0, err
	}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return 0, err
	}
	if row.Key != key || row.AdapterID != adapterID {
		return 0, ErrInvalid
	}
	t := st.SessionTaintContext()
	data := st.EffectDisclosures[key.EffectID]
	if adapterID == effect.ThirdPartyA2AAdapterID && len(data) == 0 {
		return 0, policy.ErrDenied
	}
	if len(data) == 0 && s.Policy == nil && !t.Restricted() &&
		(row.CapabilityID != capname.MemorySaveCapability || !st.MemoryWriteTainted()) {
		return st.Seq, nil
	}
	binding := disclosureBinding{Exit: policy.ExitCapabilityAdapter, Kind: v1.EffectKind_EFFECT_KIND_CAPABILITY}
	if len(data) != 0 && json.Unmarshal(data, &binding) != nil {
		return 0, policy.ErrDenied
	}
	switch binding.ConsentVersion {
	case 0:
		if len(binding.Taint.ConsentOrigins) == 0 {
			binding.Taint = binding.Taint.BindLegacyConsentOrigins(st.Created.GetBusinessLine())
		}
	case 2:
		if !policy.ValidConsentOrigins(binding.Taint.Labels, binding.Taint.ConsentOrigins) {
			return 0, policy.ErrDenied
		}
	default:
		return 0, policy.ErrDenied
	}
	if s.ResolveEffect == nil {
		return 0, ErrExecutionConfiguration
	}
	targetEffectID := row.TargetEffectID
	if binding.Kind == v1.EffectKind_EFFECT_KIND_CANCEL && targetEffectID == "" && len(command.ParamsJSON) > 0 {
		var cp struct {
			TargetEffectID string `json:"target_effect_id"`
		}
		if json.Unmarshal(command.ParamsJSON, &cp) == nil {
			targetEffectID = cp.TargetEffectID
		}
	}
	intent := &v1.EffectIntent{IntentId: row.EffectID, Kind: binding.Kind, CapabilityId: row.CapabilityID, CapabilityVersion: row.CapabilityVersion,
		Recipient: row.Recipient, Resource: row.Resource, CompensationOf: row.CompensationOf, TargetEffectId: targetEffectID,
		DataLabels: binding.Taint.Labels, ArtifactRefs: binding.ArtifactRefs, ParamsJson: command.ParamsJSON, SafetyProjection: command.Projection}
	if binding.Kind == v1.EffectKind_EFFECT_KIND_CAPABILITY && row.AdapterID == effect.CapabilityAdapterID && len(intent.ParamsJson) == 0 && proof == nil {
		// 对账器重投没有现场命令，检查器必须复核账本中的实际参数。
		intent.ParamsJson = []byte(row.ParamsJSON)
	}
	bound := binding.SourceBinding != nil
	if bound {
		if binding.SourceBindingSHA256 == "" {
			return 0, policy.ErrDenied
		}
		if len(command.ParamsJSON) == 0 && proof == nil {
			intent.ParamsJson = binding.BoundParams
		}
		paramsSHA, err := jcs.ParamsSHA256(intent.GetParamsJson())
		if err != nil || paramsSHA != row.ParamsSHA256 {
			return 0, policy.ErrDenied
		}
	} else if binding.SourceBindingSHA256 != "" || len(binding.ModelParams) != 0 || len(binding.BoundParams) != 0 {
		return 0, policy.ErrDenied
	}
	rules, err := s.ResolveEffect(ctx, st, intent)
	if err != nil {
		return 0, err
	}
	if rules.AdapterID != row.AdapterID || rules.Capability.GetCapabilityId() != row.CapabilityID ||
		rules.Capability.GetCapabilityVersion() != row.CapabilityVersion || effectIntentExit(st, intent, rules) != binding.Exit {
		return 0, policy.ErrDenied
	}
	if binding.Exit == policy.ExitThirdPartyA2A {
		if err := s.checkA2AAncestors(ctx, st); err != nil {
			return 0, err
		}
	}
	if bound {
		t, _, err = s.verifyEffectSource(ctx, st, st.Executions[row.ExecID], row.EffectID, intent, rules, binding, intent.GetParamsJson())
		if err != nil {
			return 0, err
		}
		// 来源约束已从原事件恢复，附加已固化的收紧项即可。
		binding.Taint.Mandatory = nil
	}
	t = policy.Merge(t, binding.Taint)
	t = policy.Merge(t, policy.TaintContext{Destinations: rules.AllowedDestinations, RestrictDestinations: rules.AllowedDestinations != nil})
	req := effectDisclosureRequest(st, intent, rules, t, binding.Exit)
	req.ArtifactRefs = slices.Concat(binding.ArtifactRefs, command.Projection.GetArtifactRefs(), command.Prepared.GetSafetyProjection().GetArtifactRefs())
	d, err := s.disclosureEvaluator().AuthorizeDisclosure(ctx, req)
	if err != nil {
		return 0, err
	}
	if d.RequiredApproval || binding.RequiresApproval || !rules.AllowWithoutApproval ||
		(!bound && localMemoryEffect(st, intent, rules) && st.MemoryWriteTainted()) {
		if proof == nil {
			// 重投由账本核对本次 VerifiedApproval。没有原批准的效果不能走免审重投。
			if row.ApprovalProofID == "" {
				return 0, policy.ErrDenied
			}
			return st.Seq, nil
		}
		if binding.Exit == policy.ExitThirdPartyA2A && proof.Token == "" {
			return 0, policy.ErrDenied
		}
		if s.KernelKeys == nil {
			return 0, ErrExecutionConfiguration
		}
		command.ApprovalTarget = approvalTarget(st, row, command.Approver, command.RevocationEpoch)
		if _, err := s.EffectApproval.VerifyDispatch(ctx, s.KernelKeys, proof.Token, command); err != nil {
			return 0, errors.Join(policy.ErrDenied, err)
		}
		if row.DispatchStage == effect.Ready && row.ApprovalProofID == "" {
			// 此时账本没有可消费的批准，不能把原先免审的效果当成已审批。
			return 0, policy.ErrDenied
		}
	}
	return st.Seq, nil
}

// 旧子会话的创建事件可能早于旁听标签。核对同一用户的权威祖先投影，避免旧委托脱落限制。
func (s *Service) checkA2AAncestors(ctx context.Context, st *session.State) error {
	seen := map[string]bool{st.SessionID: true}
	businessLine, endUser := st.Created.GetBusinessLine(), st.Created.GetEndUser()
	for parent := st.Created.GetParent(); parent != nil; parent = st.Created.GetParent() {
		id := parent.GetSessionId()
		if id == "" || seen[id] {
			return policy.ErrDenied
		}
		seen[id] = true
		var err error
		st, err = s.Load(ctx, id)
		if err != nil {
			return errors.Join(policy.ErrDenied, err)
		}
		if st.Created.GetBusinessLine() != businessLine || st.Created.GetEndUser() != endUser {
			return policy.ErrDenied
		}
		t := st.SessionTaintContext()
		if slices.Contains(t.Labels, policy.NoThirdPartyA2A) || t.Provenance == v1.Provenance_PROVENANCE_OTHER_SPEAKER {
			return policy.ErrDenied
		}
	}
	return nil
}

func executionSourceRunOpen(st *session.State, exec *session.Execution) bool {
	if st == nil || exec == nil || st.Closed != nil || st.SupersededRuns[exec.SourceRunID] {
		return false
	}
	switch exec.Status {
	case session.ExecutionFailed, session.ExecutionInterrupted, session.ExecutionClosed:
		return false
	}
	if exec.SourceRunID == "" {
		return true
	}
	runBound := exec.ExecID == exec.SourceRunID || exec.RootExecID == exec.SourceRunID
	if r := st.Run(exec.SourceRunID); r != nil {
		if runBound && r.Status.Terminal() {
			return false
		}
		if runBound && r.Attempt > 0 && exec.ExecEpoch < uint64(r.Attempt) {
			return false
		}
		return true
	}
	if runBound {
		for _, past := range st.Past {
			if past.ID == exec.SourceRunID && past.Status.Terminal() {
				return false
			}
		}
	}
	return true
}

// FinishUnknownEffect 将对账超时向 Unknown 的状态转移与事件发布/唤醒放进同一个 Session 事务中原子提交；
// 任意一步失败则整事务回滚并保留对账调度以便下轮重试。
func (s *Service) FinishUnknownEffect(ctx context.Context, row effect.Effect, claim int64) (effect.Effect, error) {
	if s == nil || s.Store == nil || s.Effects == nil || s.ExecutionTransaction == nil {
		return effect.Effect{}, ErrExecutionConfiguration
	}
	if err := s.checkExecutionDeletion(ctx, row.SessionID); err != nil {
		return effect.Effect{}, err
	}
	var updated effect.Effect
	err := s.updateExecution(ctx, row.SessionID, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		var err error
		updated, err = stores.Effects.FinishReconcile(ctx, row.Key, claim, time.Time{})
		if err != nil {
			return session.Decision{}, err
		}
		if st.Closed != nil || !st.DispatchedEffects[row.EffectID] || updated.OutcomeKnowledge != effect.Unknown {
			return session.Decision{}, nil
		}
		track, ok := st.EffectStates[row.EffectID]
		if !ok || track.OutcomeKnowledge != v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING {
			return session.Decision{}, nil
		}
		factID, err := executionID("fact", st.SessionID, row.EffectID, "unknown")
		if err != nil {
			return session.Decision{}, err
		}
		cancel := effectCancellation(updated.CancelDisposition)
		if cancel == v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
			cancel = v1.CancelDisposition_CANCEL_DISPOSITION_NONE
		}
		return session.Decision{
			Events: []*v1.Event{{
				Envelope: executionEnvelope(st, st.Executions[updated.ExecID]),
				Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
					EffectId:          row.EffectID,
					FactId:            factID,
					ReceiverReceiptId: "reconcile:unknown",
					DispatchEpoch:     uint64(updated.DispatchEpoch),
					OutcomeKnowledge:  v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNKNOWN,
					CancelDisposition: cancel,
				}},
			}},
			Wake: true,
		}, nil
	})
	if err != nil {
		switch {
		case errors.Is(err, session.ErrGone):
			return effect.Effect{}, errors.Join(err, effect.ErrDeleted)
		case errors.Is(err, ErrNotFound):
			return effect.Effect{}, errors.Join(err, effect.ErrNotFound)
		default:
			return effect.Effect{}, err
		}
	}
	if updated.OutcomeKnowledge == effect.Unknown {
		if bErr := s.HoldUnknownEffectBudget(context.WithoutCancel(ctx), row.Key); bErr != nil {
			return updated, bErr
		}
	}
	return updated, nil
}

func canonicalCancelTargetID(intent *v1.EffectIntent) (string, error) {
	if intent == nil {
		return "", ErrInvalid
	}
	var fromParams string
	if len(intent.GetParamsJson()) > 0 {
		var params struct {
			TargetEffectID string `json:"target_effect_id"`
		}
		if err := json.Unmarshal(intent.GetParamsJson(), &params); err != nil {
			return "", fmt.Errorf("%w: invalid cancel params", ErrInvalid)
		}
		fromParams = params.TargetEffectID
	}
	target := intent.GetTargetEffectId()
	if target != "" && fromParams != "" && target != fromParams {
		return "", fmt.Errorf("%w: mismatched cancel target_effect_id", ErrInvalid)
	}
	if target == "" {
		target = fromParams
	}
	if target == "" {
		return "", fmt.Errorf("%w: missing cancel target_effect_id", ErrInvalid)
	}
	return target, nil
}

// AuthorizeEffectRetry 在对账器重投前复查已固化的披露约束；对账器独立校验绑定的批准凭证。
func (s *Service) AuthorizeEffectRetry(ctx context.Context, key effect.Key) error {
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return err
	}
	_, err = s.checkEffectDisclosure(ctx, key, row.AdapterID, effect.ApprovalInput{}, nil)
	return err
}
