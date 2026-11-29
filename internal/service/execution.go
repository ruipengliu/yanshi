package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/artifact"
	"yanshi/internal/auth"
	"yanshi/internal/effect"
	"yanshi/internal/eventlog"
	"yanshi/internal/ids"
	"yanshi/internal/jcs"
	"yanshi/internal/lifecycle"
	"yanshi/internal/outbox"
	"yanshi/internal/session"
	"yanshi/internal/workqueue"
)

var (
	ErrExecutionConfiguration = errors.New("execution service is not configured")
	ErrProposalConflict       = fmt.Errorf("%w: proposal_id has another digest", ErrConflict)
)

// ExecutionStores 中的日志、队列、Outbox、提案回执与效果账本须在同一 Session 事务中生效。
type ExecutionStores struct {
	Store     *session.Store
	Proposals effect.ProposalReceipts
	Effects   effect.Effects
}

// ExecutionTransaction 在单个 Session 分片中执行回调。回调失败须回滚全部写入。
type ExecutionTransaction func(context.Context, string, func(context.Context, ExecutionStores) error) error

type DecideOptions struct {
	TokenDomain   string
	TokenAudience string
	AllowedModels []string
}

// BuildDecideRequest 从给定投影取固定上界，只向该执行提供自己的精确恢复状态。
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
	if st.Closed != nil || exec == nil || !exec.Active || exec.ConsumedSeq > st.Seq {
		return nil, ErrConflict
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
		AllowedModels: slices.Clone(opts.AllowedModels),
	}
	facts, err := executionFacts(ctx, s.Store.Log, st.SessionID, req.ConsumedSeq, req.FactsThrough)
	if err != nil {
		return nil, err
	}
	req.NewFacts = facts
	if s.KernelKeys != nil {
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
			audience = "model-gateway"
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

func (s *Service) SubmitProposalJSON(ctx context.Context, sid string, raw []byte, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return nil, err
	}
	p, err := v1.DecodeProposalJSON(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, p)
}

func (s *Service) SubmitProposalProto(ctx context.Context, sid string, raw []byte, mandatory v1.MandatoryValidator) (*v1.SubmitProposalResponse, error) {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return nil, err
	}
	p, err := v1.DecodeProposalProto(raw, mandatory)
	if err != nil {
		return nil, err
	}
	return s.submitProposal(ctx, sid, p)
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
	return s.submitProposal(ctx, sid, decoded)
}

func (s *Service) submitProposal(ctx context.Context, sid string, p *v1.Proposal) (*v1.SubmitProposalResponse, error) {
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

	var result *v1.SubmitProposalResponse
	err = s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		var err error
		result, err = lookupProposal(ctx, stores.Proposals, sid, receiptID, digest)
		if err != nil || result != nil {
			return session.Decision{}, err
		}
		if st.Closed != nil {
			return session.Decision{}, ErrConflict
		}
		exec := st.Executions[p.GetExecId()]
		if exec == nil || !exec.Active || exec.ExecEpoch != p.GetExecEpoch() || exec.StateRev != p.GetExpectedStateRev() ||
			exec.StateRev == math.MaxUint64 || p.GetConsumedSeq() < exec.ConsumedSeq || p.GetConsumedSeq() > st.Seq {
			return session.Decision{}, ErrConflict
		}
		facts, err := checkCommitBarrier(ctx, stores.Store.Log, st, p)
		if err != nil {
			if errors.Is(err, ErrConflict) {
				result = &v1.SubmitProposalResponse{Status: v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT,
					FactsThrough: st.Seq, StateRev: exec.StateRev, NewFacts: facts, RejectionCode: "unconsumed_facts"}
			}
			return session.Decision{}, err
		}
		return s.acceptProposal(ctx, stores, st, exec, p, receiptID, digest, &result)
	})
	if err != nil && (result == nil || result.GetStatus() != v1.SubmitProposalStatus_SUBMIT_PROPOSAL_STATUS_CONFLICT || !errors.Is(err, ErrConflict)) {
		return nil, err
	}
	return result, err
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

func (s *Service) acceptProposal(ctx context.Context, stores ExecutionStores, st *session.State, exec *session.Execution,
	p *v1.Proposal, receiptID, digest string, result **v1.SubmitProposalResponse) (session.Decision, error) {
	if len(p.GetNewExactSnapshot()) > session.MaxExactSnapshotBytes ||
		(len(p.GetNewExactSnapshot()) > 0 && p.GetNewExactSnapshotArtifactRef() != "") || len(p.GetSummaries()) > 0 {
		return session.Decision{}, ErrInvalid
	}
	if ref := p.GetNewExactSnapshotArtifactRef(); ref != "" {
		if err := s.checkExecutionArtifact(ctx, st.SessionID, ref); err != nil {
			return session.Decision{}, err
		}
	}
	rows, mapping, err := s.planEffects(ctx, st, p)
	if err != nil {
		return session.Decision{}, err
	}
	effectIDs := make([]string, 0, len(rows))
	for _, row := range rows {
		if _, err := stores.Effects.Create(ctx, row); err != nil {
			return session.Decision{}, err
		}
		effectIDs = append(effectIDs, row.EffectID)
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
	*result = reply
	event := &v1.Event{
		Envelope: executionEnvelope(st, exec),
		Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
			ExecId: exec.ExecID, ExecEpoch: exec.ExecEpoch, ProposalId: p.GetProposalId(), StateRev: reply.StateRev,
			ConsumedSeq: p.GetConsumedSeq(), ExactSnapshot: p.GetNewExactSnapshot(), ExactSnapshotArtifactRef: p.GetNewExactSnapshotArtifactRef(),
			BizStateVersion: p.GetBizStateVersion(), EffectIds: effectIDs, ProposalSha256: digest,
		}},
	}
	return session.Decision{Events: []*v1.Event{event}, Wake: len(rows) > 0 || p.GetControl().GetKind() != v1.WaitOrDoneKind_WAIT_OR_DONE_KIND_CONTINUE}, nil
}

func (s *Service) checkExecutionArtifact(ctx context.Context, sid, ref string) error {
	id, ok := artifact.ParseURI(ref)
	if !ok || s.Artifacts == nil {
		return fmt.Errorf("%w: expected a managed session artifact", ErrInvalid)
	}
	meta, err := s.Artifacts.Stat(ctx, sid, id)
	if err != nil {
		return err
	}
	if meta == nil || meta.ID != id || meta.SessionID != sid {
		return ErrInvalid
	}
	return nil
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
			store.Snapshots, store.Outbox = nil, nil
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
			return store.Update(tx, st, func(st *session.State) (session.Decision, error) { return decide(tx, stores, st) })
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
	AdapterID            string
	Capability           *v1.AdapterCapabilitySpec
	AllowWithoutApproval bool
	RequiredParams       []string
	Prepared             *v1.PrepareResponse
	ReconcileUntil       time.Time
}

// EffectPolicyResolver 根据 Session 权限、当前授权和输入标签裁定能力与目的端。
type EffectPolicyResolver func(context.Context, *session.State, *v1.EffectIntent) (EffectPolicy, error)

func (s *Service) planEffects(ctx context.Context, st *session.State, p *v1.Proposal) ([]effect.Effect, map[string]string, error) {
	if len(p.GetIntents()) == 0 {
		return nil, nil, nil
	}
	if s.ResolveEffect == nil {
		return nil, nil, ErrExecutionConfiguration
	}
	rows := make([]effect.Effect, 0, len(p.GetIntents()))
	mapping := make(map[string]string, len(p.GetIntents()))
	for _, intent := range p.GetIntents() {
		id, err := executionID("eff", st.SessionID, p.GetProposalId(), intent.GetIntentId())
		if err != nil {
			return nil, nil, err
		}
		row, err := s.planEffect(ctx, st, p.GetExecId(), id, intent)
		if err != nil {
			return nil, nil, err
		}
		rows = append(rows, row)
		mapping[intent.GetIntentId()] = id
	}
	return rows, mapping, nil
}

func (s *Service) planEffect(ctx context.Context, st *session.State, execID, id string, intent *v1.EffectIntent) (effect.Effect, error) {
	policy, err := s.ResolveEffect(ctx, st, proto.CloneOf(intent))
	if err != nil {
		return effect.Effect{}, err
	}
	raw, err := proto.Marshal(policy.Capability)
	if err != nil {
		return effect.Effect{}, err
	}
	spec, err := v1.DecodeAdapterCapabilitySpecProto(raw)
	if err != nil {
		return effect.Effect{}, err
	}
	if policy.AdapterID == "" || intent.GetResource() == "" ||
		(intent.GetCapabilityId() != "" && intent.GetCapabilityId() != spec.GetCapabilityId()) ||
		(intent.GetCapabilityVersion() != "" && intent.GetCapabilityVersion() != spec.GetCapabilityVersion()) {
		return effect.Effect{}, ErrInvalid
	}
	for _, label := range intent.GetDataLabels() {
		if !slices.Contains(spec.GetAllowedDataLabels(), label) {
			return effect.Effect{}, ErrInvalid
		}
	}
	for _, ref := range intent.GetArtifactRefs() {
		if err := s.checkExecutionArtifact(ctx, st.SessionID, ref); err != nil {
			return effect.Effect{}, err
		}
	}
	row := effect.Effect{
		Key: effect.Key{SessionID: st.SessionID, EffectID: id}, ExecID: execID, AdapterID: policy.AdapterID,
		CapabilityID: spec.GetCapabilityId(), CapabilityVersion: spec.GetCapabilityVersion(),
		Recipient: intent.GetRecipient(), Resource: intent.GetResource(), CompensationOf: intent.GetCompensationOf(),
		DispatchStage: effect.AwaitingApproval, IdempotencyMode: spec.GetIdempotencyMode(),
		IdempotencyWindowSeconds: spec.GetIdempotencyWindowSeconds(), ReconcileMode: spec.GetReconcileMode(),
		CancelMode: spec.GetCancelMode(), ReconcileUntil: policy.ReconcileUntil, AcceptsLateEvidence: true,
	}
	if policy.AllowWithoutApproval {
		row.DispatchStage = effect.Ready
	}
	in := effect.ApprovalInput{
		ApprovalTarget: approvalTarget(st, row, "", 0), RequiresPrepare: spec.GetRequiresPrepare(),
		ParamsJSON: intent.GetParamsJson(), RequiredParams: policy.RequiredParams, Projection: intent.GetSafetyProjection(),
		Prepared: policy.Prepared,
	}
	if in.RequiresPrepare {
		in.ParamsJSON, in.Projection = nil, nil
	}
	binding, err := s.EffectApproval.Bind(ctx, in)
	if err != nil {
		return effect.Effect{}, err
	}
	row.ParamsSHA256, row.ProjectionSHA256 = binding.ParamsSHA256, binding.ProjectionSHA256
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
	ID       string
	Command  effect.ApprovalInput
	Dispatch func(context.Context, effect.Effect, effect.ApprovalInput, effect.ApprovalProof) (*effect.Evidence, error)
}

// DispatchEffect 原子提交第一笔派发记录后才把命令交给适配器。
func (s *Service) DispatchEffect(ctx context.Context, sid, effectID string, adapter EffectDispatchAdapter, proof effect.ApprovalProof) error {
	if err := s.checkExecutionDeletion(ctx, sid); err != nil {
		return err
	}
	if adapter.ID == "" || adapter.Dispatch == nil || effectID == "" {
		return ErrInvalid
	}
	key := effect.Key{SessionID: sid, EffectID: effectID}
	command := adapter.Command
	command.ParamsJSON = slices.Clone(command.ParamsJSON)
	command.RequiredParams = slices.Clone(command.RequiredParams)
	command.Projection = proto.CloneOf(command.Projection)
	command.Prepared = proto.CloneOf(command.Prepared)
	var sent effect.Effect
	err := s.updateExecution(ctx, sid, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		if st.Closed != nil || st.DispatchedEffects[effectID] {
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
		command.ApprovalTarget = approvalTarget(st, row, command.Approver, command.RevocationEpoch)
		verified, err := s.authorizeEffectDispatch(ctx, stores.Effects, row, command, proof)
		if err != nil {
			return session.Decision{}, err
		}
		sent, err = stores.Effects.MarkDispatchStarted(ctx, key, effect.Dispatch{
			Proof: verified, ReconcileAt: stores.Store.Clock.Now().Add(effectCallTimeout),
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
	remaining := sent.ReconcileUntil.Sub(s.Store.Clock.Now())
	if remaining <= 0 {
		return effect.ErrTransition
	}
	callCtx, cancel := context.WithTimeout(ctx, min(remaining, effectCallTimeout))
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
func (s *Service) RecordEffectEvidence(ctx context.Context, ev effect.Evidence) (err error) {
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
	return s.updateExecution(ctx, ev.SessionID, func(ctx context.Context, stores ExecutionStores, st *session.State) (session.Decision, error) {
		if !st.DispatchedEffects[ev.EffectID] {
			return session.Decision{}, effect.ErrTransition
		}
		ev.AfterClose = st.Closed != nil
		row, inserted, err := stores.Effects.RecordEvidence(ctx, ev)
		if err != nil || !inserted {
			return session.Decision{}, err
		}
		factID, err := executionID("fact", st.SessionID, ev.EffectID, ev.ReceiverReceiptID)
		if err != nil {
			return session.Decision{}, err
		}
		outcome, cancel := effectKnowledge(row.OutcomeKnowledge), effectCancellation(row.CancelDisposition)
		if outcome == v1.OutcomeKnowledge_OUTCOME_KNOWLEDGE_UNSPECIFIED || cancel == v1.CancelDisposition_CANCEL_DISPOSITION_UNSPECIFIED {
			return session.Decision{}, effect.ErrInvalid
		}
		event := &v1.Event{
			Envelope: executionEnvelope(st, st.Executions[row.ExecID]),
			Payload: &v1.Event_EffectEvidenceRecorded{EffectEvidenceRecorded: &v1.EffectEvidenceRecorded{
				EffectId: ev.EffectID, FactId: factID, ReceiverReceiptId: ev.ReceiverReceiptID,
				DispatchEpoch: uint64(row.DispatchEpoch), OutcomeKnowledge: outcome, CancelDisposition: cancel, EvidenceRef: ev.EvidenceRef,
			}},
		}
		prior := st.EffectStates[ev.EffectID]
		wake := !ev.AfterClose && (prior.OutcomeKnowledge != outcome || prior.CancelDisposition != cancel)
		return session.Decision{Events: []*v1.Event{event}, Wake: wake}, nil
	})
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
