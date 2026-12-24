package service

import (
	"context"
	"encoding/json"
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
	Prepared                *v2.PrepareResponse
	ReconcileUntil          time.Time
	BudgetCharges           map[string]int64
}

// EffectPolicyResolver 根据 Session 权限、当前授权和输入标签裁定能力与目的端。
type EffectPolicyResolver func(context.Context, *session.State, *v2.EffectIntent) (EffectPolicy, error)

func (s *Service) planEffects(ctx context.Context, st *session.State, exec *session.Execution, p *v2.Proposal, digest string, preflight *proposalDisclosure) (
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

func (s *Service) planEffect(ctx context.Context, st *session.State, execID, proposalID, id string, intent *v2.EffectIntent, rules EffectPolicy, binding disclosureBinding) (effect.Effect, error) {
	if intent.GetSourceBinding() != nil {
		return effect.Effect{}, fmt.Errorf("%w: source_binding is not supported", ErrInvalid)
	}
	if len(intent.GetModelParamsJson()) != 0 {
		return effect.Effect{}, fmt.Errorf("%w: model_params_json is not supported", ErrInvalid)
	}
	if intent.GetKind() == v2.EffectKind_EFFECT_KIND_STREAM_COMMAND {
		return effect.Effect{}, fmt.Errorf("%w: unsupported effect kind %s", ErrInvalid, intent.GetKind())
	}
	// 账本没有独立口播列，交付时只能从已绑定的 params_json 还原口播文本。
	if speech := intent.GetSpeechText(); speech != "" && (rules.Capability.GetRequiresPrepare() || extractSpeechText(intent.GetParamsJson()) != speech) {
		return effect.Effect{}, fmt.Errorf("%w: speech_text must match persisted params_json.speech_text", ErrInvalid)
	}
	raw, err := proto.Marshal(rules.Capability)
	if err != nil {
		return effect.Effect{}, err
	}
	spec, err := v2.DecodeAdapterCapabilitySpecProto(raw)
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
