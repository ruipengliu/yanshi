package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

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
	Capability              *v2.AdapterCapabilitySpec
	AllowWithoutApproval    bool
	RequiredParams          []string
	// Preparer 仅供事务外、经授权的参数披露。Prepared 是可信本地纯计算的结果，
	// 不得由策略覆盖层设置，也不能和外部调用同时存在。
	Preparer       effect.Preparer
	Prepared       *v2.PrepareResponse
	ReconcileUntil time.Time
	BudgetCharges  map[string]int64
}

// EffectPolicyResolver 根据 Session 权限、当前授权和输入标签裁定能力与目的端。
type EffectPolicyResolver func(context.Context, *session.State, *v2.EffectIntent) (EffectPolicy, error)

// effectPlan 是事务外授权、命令绑定与预算预留的结果。计划中不保留适配器回调。
// 只有相同会话版本可以消费计划，事务冲突重试不能再次向外披露参数。
type effectPlan struct {
	seq            uint64
	rows           []effect.Effect
	mapping        map[string]string
	approvalParams [][]string
	disclosures    []byte
	artifacts      []string
	requests       []usage.BudgetReserveRequest
	funded         bool
}

func (s *Service) planEffects(ctx context.Context, st *session.State, p *v2.Proposal, receiptID, digest string, mandatory v2.MandatoryValidator) (*effectPlan, *v2.SubmitProposalResponse, error) {
	if len(p.GetIntents()) == 0 {
		return &effectPlan{funded: true}, nil, nil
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
	if conflict, err := checkCommitBarrier(ctx, s.Store.Log, st, exec, p); err != nil {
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
			if err := s.checkProposalAccess(ctx, st); err != nil {
				return nil, nil, err
			}
			return nil, prior, nil
		}
	}
	plan, err := s.bindEffects(ctx, st, exec, p, checked)
	if err != nil {
		return nil, nil, err
	}
	plan.funded, err = s.reserveProposalBudget(ctx, st, exec, receiptID, digest, plan.requests)
	return plan, nil, err
}

func (s *Service) bindEffects(ctx context.Context, st *session.State, exec *session.Execution, p *v2.Proposal, checked []checkedDisclosure) (*effectPlan, error) {
	plan := &effectPlan{
		seq: st.Seq, rows: make([]effect.Effect, len(checked)),
		mapping: make(map[string]string, len(checked)), approvalParams: make([][]string, len(checked)),
	}
	ids := make([]string, len(checked))
	for i, item := range checked {
		ids[i] = item.effectID
		plan.mapping[p.Intents[i].IntentId] = item.effectID
		for dim, amount := range item.rules.BudgetCharges {
			if s.Budgets == nil {
				return nil, ErrExecutionConfiguration
			}
			if dim == "" || amount <= 0 {
				return nil, usage.ErrBudgetConflict
			}
			plan.requests = append(plan.requests, usage.BudgetReserveRequest{
				BudgetReservationKey: usage.BudgetReservationKey{BudgetKey: executionBudgetKey(st, exec), EffectID: item.effectID, Dimension: dim},
				SessionID:            st.SessionID, Amount: amount, At: s.Store.Clock.Now(),
			})
		}
	}
	if err := recordProposalControl(&v2.ProposalAccepted{EffectIds: ids}, p.GetControl(), plan.mapping, st.EffectStates); err != nil {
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
	slices.SortFunc(plan.requests, func(a, b usage.BudgetReserveRequest) int {
		if order := strings.Compare(a.EffectID, b.EffectID); order != 0 {
			return order
		}
		return strings.Compare(a.Dimension, b.Dimension)
	})
	var err error
	plan.disclosures, err = json.Marshal(bindings)
	return plan, err
}

func proposalEffectID(sid string, p *v2.Proposal, digest string, intent *v2.EffectIntent, rules EffectPolicy) (string, error) {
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

func validateEffectShape(intent *v2.EffectIntent) error {
	if intent.GetSourceBinding() != nil {
		return fmt.Errorf("%w: source_binding is not supported", ErrInvalid)
	}
	if len(intent.GetModelParamsJson()) != 0 {
		return fmt.Errorf("%w: model_params_json is not supported", ErrInvalid)
	}
	if intent.GetKind() == v2.EffectKind_EFFECT_KIND_STREAM_COMMAND {
		return fmt.Errorf("%w: unsupported effect kind %s", ErrInvalid, intent.GetKind())
	}
	return nil
}

func validateEffectIntent(intent *v2.EffectIntent, rules EffectPolicy) error {
	if err := validateEffectShape(intent); err != nil {
		return err
	}
	// 账本没有独立口播列，交付时只能从已绑定的 params_json 还原口播文本。
	if speech := intent.GetSpeechText(); speech != "" && (rules.Capability.GetRequiresPrepare() || extractSpeechText(intent.GetParamsJson()) != speech) {
		return fmt.Errorf("%w: speech_text must match persisted params_json.speech_text", ErrInvalid)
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
	spec, err := v2.DecodeAdapterCapabilitySpecProto(raw)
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

func (s *Service) planEffect(ctx context.Context, st *session.State, execID, proposalID string, intent *v2.EffectIntent, checked checkedDisclosure) (effect.Effect, error) {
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
	if intent.GetKind() == v2.EffectKind_EFFECT_KIND_CANCEL {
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
		AcceptsLateEvidence: intent.GetKind() != v2.EffectKind_EFFECT_KIND_INTERACTION,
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

func canonicalCancelTargetID(intent *v2.EffectIntent) (string, error) {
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
