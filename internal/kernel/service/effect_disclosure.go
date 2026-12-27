package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
)

type checkedDisclosure struct {
	effectID string
	prepared *v2.PrepareResponse
	rules    EffectPolicy
	binding  disclosureBinding
}

func (s *Service) disclosureEvaluator() *policy.Evaluator {
	if s.Policy != nil {
		return s.Policy
	}
	e := &policy.Evaluator{Consents: s.Consents}
	if s.Revocations != nil {
		e.Revocations = revocation.Checker{Store: s.Revocations, Deletions: s.Deletions}
	}
	if s.Artifacts != nil {
		e.ArtifactBlocked = s.Artifacts.Stat
		e.CheckSnapshotSource = s.CheckSnapshotSource
	}
	if s.Store != nil {
		e.Clock = s.Store.Clock
	}
	return e
}

func intentExit(kind v2.EffectKind, explicit policy.ExitKind) policy.ExitKind {
	var mapped policy.ExitKind
	switch kind {
	case v2.EffectKind_EFFECT_KIND_OUTPUT:
		mapped = policy.ExitReplyArtifact
	case v2.EffectKind_EFFECT_KIND_INTERACTION:
		mapped = policy.ExitInteractionCard
	case v2.EffectKind_EFFECT_KIND_SCHEDULE:
		mapped = policy.ExitMemoryScheduleWrite
	case v2.EffectKind_EFFECT_KIND_CAPABILITY:
		if explicit == policy.ExitThirdPartyA2A {
			return explicit
		}
		mapped = policy.ExitCapabilityAdapter
	case v2.EffectKind_EFFECT_KIND_CHILD_EXECUTION, v2.EffectKind_EFFECT_KIND_CANCEL:
		mapped = policy.ExitCapabilityAdapter
	}
	if explicit != 0 && explicit != mapped {
		return 0
	}
	return mapped
}

func intentSourceRefs(deps []*v2.SourceVersion, businessLine string) ([]policy.SourceRef, error) {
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

func effectDisclosureRequest(st *session.State, intent *v2.EffectIntent, rules EffectPolicy, t policy.TaintContext, exit policy.ExitKind) policy.DisclosureRequest {
	allowed := rules.Capability.GetAllowedDataLabels()
	if allowed == nil {
		allowed = []string{}
	}
	capability := &v2.CapabilityVersion{CapabilityId: rules.Capability.GetCapabilityId(), CapabilityVersion: rules.Capability.GetCapabilityVersion()}
	// 发给本会话用户的内置回复或本地交互不是目录工具。保留目的端、来源和披露限制。
	localOutput := intent.Kind == v2.EffectKind_EFFECT_KIND_OUTPUT && rules.AdapterID == effect.OutputAdapterID && exit == policy.ExitReplyArtifact && rules.LocalDestination && intent.Recipient == st.Created.GetEndUser() && intent.Resource != ""
	localInteraction := intent.GetKind() == v2.EffectKind_EFFECT_KIND_INTERACTION && rules.AdapterID == effect.InteractionAdapterID && exit == policy.ExitInteractionCard && rules.LocalDestination && intent.GetRecipient() == st.Created.GetEndUser()
	if localOutput || localInteraction {
		capability = nil
		allowed = rules.Capability.GetAllowedDataLabels()
	}
	return policy.DisclosureRequest{
		Exit: exit, TaintContext: t, SessionID: st.SessionID, BusinessLine: st.Created.GetBusinessLine(), EndUser: st.Created.GetEndUser(),
		Destination: intent.GetRecipient(), DestinationBusinessLine: rules.DestinationBusinessLine,
		Local: rules.LocalDestination, AllowUntrusted: rules.AllowUntrusted, AllowedLabels: allowed,
		Capability: capability,
	}
}

func effectIntentExit(intent *v2.EffectIntent, rules EffectPolicy) policy.ExitKind {
	if rules.AdapterID == effect.ThirdPartyA2AAdapterID {
		return intentExit(intent.GetKind(), policy.ExitThirdPartyA2A)
	}
	return intentExit(intent.GetKind(), rules.ExitKind)
}

func (s *Service) checkProposalIntents(ctx context.Context, st *session.State, exec *session.Execution, p *v2.Proposal, digest string, mandatory v2.MandatoryValidator) ([]checkedDisclosure, error) {
	if s.ResolveEffect == nil {
		return nil, ErrExecutionConfiguration
	}
	chargeCalls, err := s.chargeManagedCalls(exec, p.GetIntents())
	if err != nil {
		return nil, err
	}
	checked := make([]checkedDisclosure, len(p.GetIntents()))
	base := st.SessionTaintContext()
	evaluator := s.disclosureEvaluator()
	for i, intent := range p.GetIntents() {
		rules, err := s.ResolveEffect(ctx, st, proto.CloneOf(intent))
		if err != nil {
			return nil, err
		}
		// 旧执行可能由适配器按多单位计费，不能用新版单次费率覆盖。
		_, manualCalls := rules.BudgetCharges["calls"]
		if chargeCalls && intent.GetKind() == v2.EffectKind_EFFECT_KIND_CAPABILITY && (exec.CallBudget != nil || !manualCalls) {
			charges := make(map[string]int64)
			maps.Copy(charges, rules.BudgetCharges)
			charges["calls"] = 1
			rules.BudgetCharges = charges
		}
		id, err := proposalEffectID(st.SessionID, p, digest, intent, rules)
		if err != nil {
			return nil, err
		}
		exit := effectIntentExit(intent, rules)
		binding := disclosureBinding{
			Exit: exit, Kind: intent.GetKind(),
			CanonicalizerVersion: rules.Capability.GetCanonicalizerVersion(), PolicyVersion: rules.PolicyVersion,
			Operation: rules.Operation, ReceiverID: rules.ReceiverID, SessionSeq: st.Seq,
		}
		source := base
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
		if err := validateEffectIntent(intent, rules); err != nil {
			return nil, err
		}
		t.Labels, t.Destinations, t.RestrictDestinations = d.Labels, d.Destinations, d.RestrictDestinations
		t.ConsentOrigins = d.ConsentOrigins
		// 强制字段已在严格解码与门控中解释；派发重新核对内核继承约束。
		t.Mandatory = source.Mandatory
		binding.Taint, binding.ArtifactRefs = t, req.ArtifactRefs
		binding.RequiresApproval = binding.RequiresApproval || d.RequiredApproval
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
		if rules.Preparer != nil && d.RequiredApproval {
			// 参数披露本身需要审批时，不能先发送参数生成审批清单。
			return nil, policy.ErrDenied
		}
		checked[i] = checkedDisclosure{effectID: id, rules: rules, binding: binding, prepared: proto.CloneOf(rules.Prepared)}
	}
	return checked, nil
}

func (s *Service) loadForEffectCheck(ctx context.Context, key effect.Key, wrapDenied bool) (*session.State, effect.Effect, error) {
	if s.Store == nil || s.Effects == nil {
		return nil, effect.Effect{}, ErrExecutionConfiguration
	}
	if err := txscope.RequireOutside(ctx); err != nil {
		if wrapDenied {
			return nil, effect.Effect{}, errors.Join(policy.ErrDenied, err)
		}
		return nil, effect.Effect{}, err
	}
	st, err := s.Load(ctx, key.SessionID)
	if err != nil {
		return nil, effect.Effect{}, err
	}
	row, err := s.Effects.Get(ctx, key)
	if err != nil {
		return nil, effect.Effect{}, err
	}
	return st, row, nil
}

func (s *Service) checkEffectDisclosure(ctx context.Context, key effect.Key, adapterID string, command effect.ApprovalInput, proof *effect.ApprovalProof) (uint64, error) {
	st, row, err := s.loadForEffectCheck(ctx, key, true)
	if err != nil {
		return 0, err
	}
	return s.checkEffectDisclosureWith(ctx, st, row, adapterID, command, proof)
}

func (s *Service) checkEffectDisclosureWith(ctx context.Context, st *session.State, row effect.Effect, adapterID string, command effect.ApprovalInput, proof *effect.ApprovalProof) (uint64, error) {
	seq, err := s.evaluateEffectDisclosure(ctx, st, row, adapterID, command, proof)
	if err != nil {
		return 0, err
	}
	// 策略钩子、授权查询与审批核验可能跨过注销或接管。外发、轮询与重试共用此检查。
	if err := s.checkLiveHead(ctx, st); err != nil {
		return 0, err
	}
	return seq, nil
}

// evaluateEffectDisclosure 只评估给定的投影。调用方仍须检查当前版本或在同一版本的事务中提交。
func (s *Service) evaluateEffectDisclosure(ctx context.Context, st *session.State, row effect.Effect, adapterID string, command effect.ApprovalInput, proof *effect.ApprovalProof) (uint64, error) {
	if s.Store == nil || s.Effects == nil {
		return 0, ErrExecutionConfiguration
	}
	if err := txscope.RequireOutside(ctx); err != nil {
		return 0, errors.Join(policy.ErrDenied, err)
	}
	key := effect.Key{SessionID: st.SessionID, EffectID: row.EffectID}
	if row.Key != key || row.AdapterID != adapterID {
		return 0, ErrInvalid
	}
	if err := bindDispatchEpoch(row, &command); err != nil {
		return 0, err
	}
	t := st.SessionTaintContext()
	binding, err := effectDisclosure(ctx, s.Store, st, key.EffectID)
	if err != nil {
		return 0, err
	}
	if s.ResolveEffect == nil {
		return 0, ErrExecutionConfiguration
	}
	targetEffectID := row.TargetEffectID
	if binding.Kind == v2.EffectKind_EFFECT_KIND_CANCEL && targetEffectID == "" && len(command.ParamsJSON) > 0 {
		var cp struct {
			TargetEffectID string `json:"target_effect_id"`
		}
		if json.Unmarshal(command.ParamsJSON, &cp) == nil {
			targetEffectID = cp.TargetEffectID
		}
	}
	intent := &v2.EffectIntent{IntentId: row.EffectID, Kind: binding.Kind, CapabilityId: row.CapabilityID, CapabilityVersion: row.CapabilityVersion,
		Recipient: row.Recipient, Resource: row.Resource, CompensationOf: row.CompensationOf, TargetEffectId: targetEffectID,
		DataLabels: binding.Taint.Labels, ArtifactRefs: binding.ArtifactRefs, ParamsJson: command.ParamsJSON, SafetyProjection: command.Projection}
	if binding.Kind == v2.EffectKind_EFFECT_KIND_CAPABILITY && len(intent.ParamsJson) == 0 && len(row.ParamsJSON) > 0 && proof == nil {
		// 对账器重投没有现场命令，检查器必须复核账本中的实际参数。
		intent.ParamsJson = []byte(row.ParamsJSON)
	}
	// 解析器可以改写自己的输入，不能借用已绑定命令或投影的切片。
	rules, err := s.ResolveEffect(ctx, st, proto.CloneOf(intent))
	if err != nil {
		return 0, err
	}
	if rules.Capability.GetRequiresPrepare() != (row.PreparedCommand != "") ||
		rules.AdapterID != row.AdapterID || rules.Capability.GetCapabilityId() != row.CapabilityID ||
		rules.Capability.GetCapabilityVersion() != row.CapabilityVersion || effectIntentExit(intent, rules) != binding.Exit ||
		rules.ReceiverID != binding.ReceiverID ||
		rules.PolicyVersion != binding.PolicyVersion ||
		rules.Operation != binding.Operation ||
		rules.Capability.GetCanonicalizerVersion() != binding.CanonicalizerVersion {
		return 0, policy.ErrDenied
	}
	if rules.Capability.GetRequiresPrepare() {
		stored, err := ApprovalInputFromEffect(st, row)
		if err != nil {
			return 0, err
		}
		if proof != nil && (!command.RequiresPrepare || !proto.Equal(stored.Prepared, command.Prepared)) {
			return 0, policy.ErrDenied
		}
		command.Prepared = stored.Prepared
	}
	if binding.Exit == policy.ExitThirdPartyA2A {
		if err := s.checkA2AAncestors(ctx, st); err != nil {
			return 0, err
		}
	}
	t = policy.Merge(t, binding.Taint)
	t = policy.Merge(t, policy.TaintContext{Destinations: rules.AllowedDestinations, RestrictDestinations: rules.AllowedDestinations != nil})
	req := effectDisclosureRequest(st, intent, rules, t, binding.Exit)
	req.ArtifactRefs = slices.Concat(binding.ArtifactRefs, command.Projection.GetArtifactRefs(), command.Prepared.GetSafetyProjection().GetArtifactRefs())
	d, err := s.disclosureEvaluator().AuthorizeDisclosure(ctx, req)
	if err != nil {
		return 0, err
	}
	if d.RequiredApproval || binding.RequiresApproval || !rules.AllowWithoutApproval {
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
		if slices.Contains(t.Labels, policy.NoThirdPartyA2A) || t.Provenance == v2.Provenance_PROVENANCE_OTHER_PARTY {
			return policy.ErrDenied
		}
	}
	return nil
}
