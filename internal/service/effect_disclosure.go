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

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/effect"
	"yanshi/internal/jcs"
	"yanshi/internal/memory"
	"yanshi/internal/pg"
	"yanshi/internal/policy"
	"yanshi/internal/revocation"
	"yanshi/internal/session"
)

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

func (s *Service) precheckProposalDisclosure(ctx context.Context, sid string, p *v1.Proposal, digest string, mandatory v1.MandatoryValidator) (*proposalDisclosure, *v1.SubmitProposalResponse, error) {
	if len(p.GetIntents()) == 0 {
		return nil, nil, nil
	}
	if s.Store == nil || s.Store.Log == nil {
		return nil, nil, ErrExecutionConfiguration
	}
	if err := pg.CheckPool(ctx, nil); err != nil {
		return nil, nil, errors.Join(policy.ErrDenied, err)
	}
	st, err := s.Load(ctx, sid)
	if err != nil {
		return nil, nil, err
	}
	exec, err := s.proposalExecution(st, p)
	if err != nil {
		return nil, nil, err
	}
	if conflict, err := checkCommitBarrier(ctx, s.Store.Log, st, exec, p); err != nil {
		return nil, conflict, err
	}
	checked, err := s.checkProposalIntents(ctx, st, exec, p, digest, mandatory)
	return checked, nil, err
}

func (s *Service) checkProposalIntents(ctx context.Context, st *session.State, exec *session.Execution, p *v1.Proposal, digest string, mandatory v1.MandatoryValidator) (*proposalDisclosure, error) {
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
