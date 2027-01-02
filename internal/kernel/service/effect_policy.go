package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/core"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
	"github.com/ruipengliu/yanshi/internal/platform/txscope"
	"github.com/ruipengliu/yanshi/spi/storage"
)

type (
	disclosureBinding = core.DisclosureBinding
	disclosureRecord  = core.DisclosureRecord
)

const disclosureVersion = core.DisclosureVersion

func effectDisclosure(ctx context.Context, store *session.Store, st *session.State, id string) (*disclosureBinding, error) {
	data, err := session.EffectDisclosure(ctx, st, store.History(), id)
	if err != nil {
		return nil, err
	}
	return core.DecodeEffectDisclosure(st, id, data)
}

func effectDisclosureInTx(ctx context.Context, store *session.Store, view storage.SessionView, st *session.State, id string) (*disclosureBinding, error) {
	data, err := session.EffectDisclosure(ctx, st, viewLogAdapter{store: store, view: view}, id)
	if err != nil {
		return nil, err
	}
	return core.DecodeEffectDisclosure(st, id, data)
}

type viewLogAdapter struct {
	store *session.Store
	view  storage.SessionView
}

func (a viewLogAdapter) Read(ctx context.Context, sid string, after uint64, limit int) ([]*v1.Event, error) {
	return a.store.ReadHistoryPageInTx(ctx, sid, a.view, after, limit)
}

func (viewLogAdapter) Wait(context.Context, string, uint64) (uint64, error) {
	return 0, storage.ErrInvalid
}

func (viewLogAdapter) Delete(context.Context, string) error {
	return storage.ErrInvalid
}

type viewArtifactReader struct {
	storage.ArtifactMetaStore
	view storage.SessionView
}

func (v viewArtifactReader) Get(ctx context.Context, sid, id string) (*artifact.Meta, error) {
	if sid != v.view.Scope().SessionID {
		return nil, artifact.ErrNotFound
	}
	return v.view.GetArtifactMeta(ctx, id)
}

func (s *Service) approvalInTx(view storage.SessionView) effect.Approval {
	a := s.EffectApproval
	if a.Artifacts != nil {
		a.Artifacts = viewArtifactReader{ArtifactMetaStore: a.Artifacts, view: view}
	}
	return a
}

type checkedDisclosure struct {
	effectID string
	prepared *v1.PrepareResponse
	rules    EffectPolicy
	binding  disclosureBinding
}

func (s *Service) disclosureEvaluator() *policy.Evaluator {
	if s.Policy != nil {
		return s.Policy
	}
	e := &policy.Evaluator{}
	if s.Artifacts != nil {
		e.ArtifactBlocked = s.Artifacts.Stat
		e.CheckSnapshotSource = s.CheckSnapshotSource
	}
	if s.Store != nil {
		e.Clock = s.Store.Clock
	}
	return e
}

func effectDisclosureRequest(st *session.State, intent *v1.EffectIntent, rules EffectPolicy, t policy.TaintContext, exit policy.ExitKind) policy.DisclosureRequest {
	return core.BuildEffectDisclosureRequest(st, intent, core.IntentDisclosureSpec{
		AdapterID:               rules.AdapterID,
		Capability:              rules.Capability,
		DestinationBusinessLine: rules.DestinationBusinessLine,
		LocalDestination:        rules.LocalDestination,
		AllowUntrusted:          rules.AllowUntrusted,
		AllowedDestinations:     rules.AllowedDestinations,
		ExitKind:                rules.ExitKind,
	}, t, exit)
}

func effectIntentExit(intent *v1.EffectIntent, rules EffectPolicy) policy.ExitKind {
	return core.IntentExit(intent.GetKind(), rules.ExitKind)
}

func (s *Service) checkProposalIntents(ctx context.Context, st *session.State, _ *session.Execution, p *v1.Proposal, _ string, mandatory v1.MandatoryValidator) ([]checkedDisclosure, error) {
	if s.ResolveEffect == nil {
		return nil, ErrExecutionConfiguration
	}
	checked := make([]checkedDisclosure, len(p.GetIntents()))
	base := st.SessionTaintContext()
	evaluator := s.disclosureEvaluator()
	for i, intent := range p.GetIntents() {
		rules, err := s.ResolveEffect(ctx, st, proto.CloneOf(intent))
		if err != nil {
			return nil, err
		}
		id, err := proposalEffectID(st.SessionID, p, intent)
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
		t := core.MergeProposalIntentTaint(source, p.GetMandatory(), intent, rules.AllowedDestinations)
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
	if binding.Kind == v1.EffectKind_EFFECT_KIND_CAPABILITY && len(intent.ParamsJson) == 0 && len(row.ParamsJSON) > 0 && proof == nil {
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

// ErrPrepareUnavailable 表示未收到明确拒绝，调用者可持原提案和效果身份重试。
var ErrPrepareUnavailable = tracing.NewError("prepare_unavailable", "adapter preparation unavailable")

// prepareCommand 只在提案的事务外预检调用。派发、重投和审批均从账本重建命令。
func (s *Service) prepareCommand(ctx context.Context, st *session.State, intent *v1.EffectIntent, item *checkedDisclosure) error {
	// 持有的投影可能早于撤回、插话或目标变更，不能仅靠最终提交时的版本检查保护本次披露。
	current, err := s.Load(ctx, st.SessionID)
	if err != nil {
		return err
	}
	if current.Seq != st.Seq {
		return ErrConflict
	}
	b := &item.binding
	b.Taint = policy.Merge(current.SessionTaintContext(), b.Taint)
	recheck := func() error {
		req := effectDisclosureRequest(current, intent, item.rules, b.Taint, b.Exit)
		req.ArtifactRefs = slices.Clone(b.ArtifactRefs)
		d, err := s.disclosureEvaluator().AuthorizeDisclosure(ctx, req)
		if err != nil {
			return err
		}
		if d.RequiredApproval {
			return policy.ErrDenied
		}
		b.Taint.Labels, b.Taint.Destinations, b.Taint.RestrictDestinations = d.Labels, d.Destinations, d.RestrictDestinations
		// 策略或工件查询本身也可能阻塞。核对后才可披露参数或沿用返回的命令。
		return s.checkLiveHead(ctx, current)
	}
	if err := recheck(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	spec := item.rules.Capability
	callCtx, cancel := context.WithTimeout(ctx, s.effectCallTimeout())
	defer cancel()
	resp, err := item.rules.Preparer(callCtx, &v1.PrepareRequest{
		EffectId: item.effectID, CapabilityId: spec.GetCapabilityId(), CapabilityVersion: spec.GetCapabilityVersion(),
		ParamsJson: slices.Clone(intent.GetParamsJson()), Recipient: intent.GetRecipient(), Resource: intent.GetResource(),
	})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil || callCtx.Err() != nil {
		return ErrPrepareUnavailable
	}
	if resp == nil || resp.GetRejectionCode() != "" {
		return fmt.Errorf("%w: adapter prepare rejected", ErrInvalid)
	}
	item.prepared = proto.CloneOf(resp)
	item.rules.Preparer = nil
	// 适配器无法通过返回新工件扩大既有授权。绑定前复查撤回与所有工件引用。
	b.ArtifactRefs = slices.Concat(b.ArtifactRefs, item.prepared.GetSafetyProjection().GetArtifactRefs())
	return recheck()
}

// 旧待办缺少可复核的清单时只允许否决和到期取消。JWT 使用整秒，剩余不足一秒不能签发。
func (s *Service) checkedApprovalDeadlineWith(st *session.State, row effect.Effect, binding *disclosureBinding) (time.Time, error) {
	track := st.EffectStates.Get(row.EffectID)
	a := track.Approval
	if a == nil || st.Closed != nil || binding == nil {
		return time.Time{}, ErrConflict
	}
	deadline := a.Deadline.AsTime()
	summary, err := core.FormatApprovalSummary(effectRecord(row), deadline, binding.ApprovalParams)
	if err != nil || summary != a.Summary || deadline.After(row.ReconcileUntil) || deadline.Sub(s.Store.Clock.Now()) < time.Second {
		return time.Time{}, ErrConflict
	}
	return deadline, nil
}

func (s *Service) checkedApprovalDeadline(ctx context.Context, store *session.Store, st *session.State, row effect.Effect) (time.Time, error) {
	binding, err := effectDisclosure(ctx, store, st, row.EffectID)
	if err != nil {
		return time.Time{}, ErrConflict
	}
	return s.checkedApprovalDeadlineWith(st, row, binding)
}

func (s *Service) checkedApprovalDeadlineInTx(ctx context.Context, view storage.SessionView, st *session.State, row effect.Effect) (time.Time, error) {
	binding, err := effectDisclosureInTx(ctx, s.Store, view, st, row.EffectID)
	if err != nil {
		return time.Time{}, ErrConflict
	}
	return s.checkedApprovalDeadlineWith(st, row, binding)
}

// Decide 记录用户对效果审批的决定（批准签发凭证，拒绝则请求取消）。
func (s *Service) Decide(ctx context.Context, sid, id string, approve bool, by string) error {
	if _, err := s.Load(ctx, sid); err != nil {
		return err
	}
	return s.decideEffect(ctx, sid, id, approve, by)
}

// ExpireEffectApproval 和用户决定争用同一事务。过期仅能终止尚未获批的效果。
func (s *Service) ExpireEffectApproval(ctx context.Context, sid, id string) error {
	return s.decideEffect(ctx, sid, id, false, "timeout")
}

func (s *Service) decideEffect(ctx context.Context, sid, id string, approve bool, by string) error {
	return s.updateExecution(ctx, sid, func(ctx context.Context, view storage.SessionView, st *session.State) (txPlan, error) {
		var fallbackExecID string
		if st != nil && st.EffectStates.Get(id).Approval.GetExecId() == "" {
			if row, err := view.GetEffect(ctx, id); err == nil {
				fallbackExecID = row.ExecID
			}
		}
		idempotent, a, err := core.ValidateApprovalDecision(st, id, fallbackExecID, approve, by, s.Store.Clock.Now())
		if err != nil || idempotent {
			return txPlan{}, err
		}
		row, err := view.GetEffect(ctx, id)
		if err != nil {
			return txPlan{}, err
		}
		if row.DispatchStage != effect.AwaitingApproval || row.CancelDisposition != effect.CancelNone {
			return txPlan{}, ErrConflict
		}
		var mut storage.EffectMutation
		if approve {
			deadline, err := s.checkedApprovalDeadlineInTx(ctx, view, st, row)
			if err != nil {
				return txPlan{}, err
			}
			cmd, err := ApprovalInputFromEffect(st, row)
			if err != nil {
				return txPlan{}, err
			}
			cmd.ApprovalTarget = approvalTarget(st, row, by, row.AuthorizationEpoch)
			approval := s.approvalInTx(view)
			proof, err := approval.SignUntil(ctx, s.KernelKeys, cmd, effect.MaxApprovalTTL, deadline)
			if err != nil {
				return txPlan{}, err
			}
			verified, err := approval.VerifyApproval(ctx, s.KernelKeys, proof.Token, cmd)
			if err != nil {
				return txPlan{}, err
			}
			mut = storage.EffectMutation{
				EffectID: id,
				Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
					now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
					before := *e
					if err := effect.ApplyApprove(e, verified, now); err != nil {
						return err
					}
					if *e != before {
						e.UpdatedAt = now
					}
					return nil
				},
			}
		} else {
			mut = storage.EffectMutation{
				EffectID: id,
				Apply: func(e *storage.Effect, _ storage.PutEffectReceipt) error {
					now := s.Store.Clock.Now().UTC().Truncate(time.Microsecond)
					before := *e
					effect.ApplyRequestCancel(e, now)
					if *e != before {
						e.UpdatedAt = now
					}
					return nil
				},
			}
		}
		return txPlan{
			Decision: session.DecisionFromCore(core.PlanApprovalDecision(st, a.GetExecId(), row.ExecID, id, approve, by)),
			Effects:  []storage.EffectMutation{mut},
		}, nil
	})
}
