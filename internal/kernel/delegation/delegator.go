package delegation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/moderation"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/revocation"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
	"github.com/ruipengliu/yanshi/internal/kernel/workqueue"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// Dispatcher 派发与撤回路由调用（runtime.Dispatcher、service.Canceler）。
type Dispatcher interface {
	Dispatch(ctx context.Context, endUser, nodeID string, inv *v2.Invoke, class workqueue.Class) error
	Cancel(ctx context.Context, endUser, nodeID, callID string) error
}

// Router 把委托目标交给 Delegator，其余交给 Next（设备与沙箱）。
type Router struct {
	Next      Dispatcher
	Delegator *Delegator
}

func (r *Router) Dispatch(ctx context.Context, endUser, nodeID string, inv *v2.Invoke, class workqueue.Class) error {
	if IsNode(nodeID) {
		return r.Delegator.Dispatch(ctx, nodeID, inv)
	}
	return r.Next.Dispatch(ctx, endUser, nodeID, inv, class)
}

func (r *Router) Cancel(ctx context.Context, endUser, nodeID, callID string) error {
	if IsNode(nodeID) {
		return r.Delegator.Cancel(ctx, nodeID, callID)
	}
	return r.Next.Cancel(ctx, endUser, nodeID, callID)
}

// Delegator 派生子 Session、撤回委托，并把子 Execution 的终态写回父效果。
type Delegator struct {
	DeliveredText func(*v2.OutputDelivered) string
	Policy        *policy.Evaluator
	Service       *service.Service
	Tracer        *tracing.Tracer
	// Artifacts 复制委托交接的工件；nil 时委托不能带工件，子执行回复也不交回工件。
	Artifacts *artifact.Service
	Logger    *slog.Logger
	// BeforeCreate 非 nil 时在创建子 Session 之前调用：模拟测试在这里注入"子 Session 恰好此时被删除"。
	BeforeCreate func(ctx context.Context, child string)
}

func (d *Delegator) log() *slog.Logger {
	if d.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return d.Logger
}

// Dispatch 派生子 Session 并提交任务；重复调用幂等（子 Session ID 与输入 ID 都由调用推导）。
func (d *Delegator) Dispatch(ctx context.Context, nodeID string, inv *v2.Invoke) error {
	child := ChildSession(nodeID)
	svc := d.Service
	if gone, err := lifecycle.Deleted(ctx, svc.Deletions, child); err != nil || gone {
		if gone {
			return d.result(ctx, inv.GetSessionId(), inv.GetExecId(), inv.GetCallId(), "the delegated session was deleted", true)
		}
		return err
	}
	if gone, err := lifecycle.Deleted(ctx, svc.Deletions, inv.GetSessionId()); err != nil || gone {
		return err
	}
	parent, err := svc.Store.Load(ctx, inv.GetSessionId())
	if err != nil {
		return err
	}
	if parent.Created == nil || parent.Closed != nil {
		return nil
	}
	expected, err := ChildSessionID(parent.SessionID, inv.GetCallId(), parent.Created.GetEndUser())
	if err != nil {
		return err
	}
	if nodeID != NodeID(expected) {
		return fmt.Errorf("%w: delegation target does not match parent", service.ErrInvalid)
	}
	args, err := ParseArgs(inv.GetArgumentsJson())
	if err != nil {
		return d.result(ctx, inv.GetSessionId(), inv.GetExecId(), inv.GetCallId(), err.Error(), true)
	}
	if msg, err := d.checkArtifacts(ctx, parent.SessionID, args.Artifacts); err != nil || msg != "" {
		if msg != "" {
			return d.result(ctx, inv.GetSessionId(), inv.GetExecId(), inv.GetCallId(), msg, true)
		}
		return err
	}
	ancestors := append([]*v2.TargetRef{parent.Target}, parent.Created.GetParent().GetAncestors()...)
	if d.BeforeCreate != nil {
		d.BeforeCreate(ctx, child)
	}
	req := parent.DisclosureRequest(policy.ExitCapabilityAdapter, inv.GetCapability())
	req.Local, req.AllowUntrusted = true, true
	if tr, ok := parent.EffectStates.Lookup(inv.GetCallId()); ok && tr.Decision != nil && tr.Decision.GetApproved() && tr.Approval != nil {
		req.ExplicitApproved, req.ApprovalExpiresAt = true, tr.Approval.GetDeadline().AsTime()
	}
	for _, id := range args.Artifacts {
		req.ArtifactRefs = append(req.ArtifactRefs, artifact.URI(id))
	}
	evaluator := d.disclosureEvaluator(parent)
	if evaluator != nil {
		decision, err := evaluator.AuthorizeDisclosure(ctx, req)
		if err != nil || decision.Decision != policy.Allow {
			return d.result(ctx, parent.SessionID, inv.GetExecId(), inv.GetCallId(), policy.ErrDenied.Error(), true)
		}
		req.Labels, req.Destinations, req.RestrictDestinations = decision.Labels, decision.Destinations, decision.RestrictDestinations
		req.ConsentOrigins = decision.ConsentOrigins
	}
	taint := policy.Merge(req.TaintContext, policy.TaintContext{Provenance: v2.Provenance_PROVENANCE_MODEL_RELAY})
	if evaluator != nil && evaluator.Revocations != nil {
		for _, id := range args.Artifacts {
			taint.Sources = append(taint.Sources, policy.SourceRef{Kind: "artifact", ID: id, VersionRef: artifact.URI(id)})
		}
	}
	if svc.CapabilityScope != nil {
		current, err := svc.CurrentCapabilityScope(ctx, parent)
		if err != nil {
			return err
		}
		var ref *v2.TargetRef
		if existing, loadErr := svc.Load(ctx, child); loadErr == nil && existing.Target != nil {
			ref = existing.Target
		} else if loadErr != nil && !errors.Is(loadErr, service.ErrNotFound) {
			return loadErr
		} else {
			if svc.Targets == nil {
				return d.result(ctx, parent.SessionID, inv.GetExecId(), inv.GetCallId(), "the delegated target is unavailable", true)
			}
			ref, err = svc.Targets.SelectTarget(parent.Created.GetBusinessLine(), inv.GetCapability(), "")
			if err != nil {
				return d.result(ctx, parent.SessionID, inv.GetExecId(), inv.GetCallId(), "the delegated target is unavailable", true)
			}
		}
		planned := &session.State{SessionID: child, Target: ref, Created: &v2.SessionCreated{
			BusinessLine: parent.Created.GetBusinessLine(), EndUser: parent.Created.GetEndUser(), Parent: &v2.ParentRef{Ancestors: ancestors},
		}}
		childScope, err := svc.CapabilityScope(ctx, planned)
		if err != nil {
			return err
		}
		taint = policy.Merge(taint, policy.TaintContext{CapabilityScope: policy.IntersectCapabilityScope(current.Allowed, childScope), RestrictCapabilities: true})
	}
	envelope := session.TaintEnvelope(parent, taint)
	envelope.BizVersion = parent.CreatedEnvelope.GetBizVersion()
	_, err = svc.Create(ctx, service.CreateRequest{
		DeleteAt:  taint.ExpiresAt,
		Envelope:  envelope,
		TimeZone:  parent.Created.GetTimeZone(),
		SessionID: child, BusinessLine: parent.Created.GetBusinessLine(), EndUser: parent.Created.GetEndUser(), TargetID: inv.GetCapability(),
		Parent: &v2.ParentRef{SessionId: inv.GetSessionId(), ExecId: inv.GetExecId(), EffectId: inv.GetCallId(), Ancestors: ancestors},
	})
	if err != nil {
		if errors.Is(err, service.ErrNotFound) {
			return d.result(ctx, inv.GetSessionId(), inv.GetExecId(), inv.GetCallId(), "the delegated session was deleted", true)
		}
		if errors.Is(err, service.ErrInvalid) || errors.Is(err, service.ErrConflict) {
			return d.result(ctx, inv.GetSessionId(), inv.GetExecId(), inv.GetCallId(), delegationFailureText(err), true)
		}
		return err
	}
	if gone, err := lifecycle.Recheck(ctx, svc.Deletions, child, func(ctx context.Context) error {
		return d.withdrawChild(ctx, parent.Created.GetEndUser(), child)
	}); err != nil || gone {
		if gone {
			return d.result(ctx, inv.GetSessionId(), inv.GetExecId(), inv.GetCallId(), "the delegated session was deleted", true)
		}
		return err
	}
	if gone, err := lifecycle.Recheck(ctx, svc.Deletions, inv.GetSessionId(), func(ctx context.Context) error {
		t, err := svc.Deletions.Get(ctx, inv.GetSessionId())
		if err != nil {
			return err
		}
		reason := "parent_deleted"
		if lifecycle.KeepsMemory(t.Reason) {
			reason = t.Reason
		}
		return svc.Delete(ctx, child, reason, "")
	}); err != nil || gone {
		return err
	}
	if evaluator != nil {
		if checked, err := evaluator.AuthorizeDisclosure(ctx, req); err != nil || checked.Decision != policy.Allow {
			return d.result(ctx, parent.SessionID, inv.GetExecId(), inv.GetCallId(), policy.ErrDenied.Error(), true)
		}
	}
	input, copies, err := d.handOver(ctx, parent.SessionID, child, inv.GetCallId(), args)
	if err != nil {
		if errors.Is(err, artifact.ErrNotFound) {
			return d.result(ctx, inv.GetSessionId(), inv.GetExecId(), inv.GetCallId(), delegationFailureText(err), true)
		}
		return err
	}
	_, err = svc.SubmitDelegated(ctx, child, InputID(inv.GetCallId()), input, copies)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, service.ErrNotFound), errors.Is(err, service.ErrConflict), errors.Is(err, service.ErrInvalid),
		errors.Is(err, usage.ErrExceeded), errors.Is(err, moderation.ErrRejected):
		return d.result(ctx, inv.GetSessionId(), inv.GetExecId(), inv.GetCallId(), delegationFailureText(err), true)
	default:
		return err
	}
}

func delegationFailureText(err error) string {
	switch {
	case errors.Is(err, artifact.ErrNotFound):
		return "cannot delegate: artifact not found"
	case errors.Is(err, usage.ErrExceeded):
		return "cannot delegate: quota exceeded"
	case errors.Is(err, moderation.ErrRejected):
		return "cannot delegate: content rejected"
	case errors.Is(err, service.ErrNotFound):
		return "the delegated session was deleted"
	case errors.Is(err, service.ErrConflict):
		return "cannot delegate: conflicting delegation state"
	case errors.Is(err, service.ErrInvalid):
		return "cannot delegate: invalid delegation request"
	default:
		return "cannot delegate: unavailable"
	}
}

func (d *Delegator) withdrawChild(ctx context.Context, endUser, child string) error {
	svc := d.Service
	t, err := svc.Deletions.Get(ctx, child)
	if err != nil {
		return err
	}
	if !t.CompletedAt.IsZero() {
		if err := svc.Store.Log.Delete(ctx, child); err != nil {
			return err
		}
		if svc.Store.Snapshots != nil {
			if err := svc.Store.Snapshots.Delete(ctx, child); err != nil {
				return err
			}
		}
		if svc.Index != nil {
			if err := svc.Index.Delete(ctx, endUser, child); err != nil {
				return err
			}
		}
	}
	err = svc.Delete(ctx, child, t.Reason, t.RequestID)
	if errors.Is(err, service.ErrNotFound) {
		return nil
	}
	return err
}

func (d *Delegator) checkArtifacts(ctx context.Context, parentSession string, refs []string) (string, error) {
	if len(refs) == 0 {
		return "", nil
	}
	if d.Artifacts == nil {
		return "cannot delegate: artifacts are not available", nil
	}
	for _, id := range refs {
		if _, err := d.Artifacts.Stat(ctx, parentSession, id); errors.Is(err, artifact.ErrNotFound) {
			return fmt.Sprintf("cannot delegate: artifact %s not found in this session", id), nil
		} else if err != nil {
			return "", err
		}
	}
	return "", nil
}

func (d *Delegator) handOver(ctx context.Context, parentSession, child, effectID string, args Args) ([]*v2.ContentBlock, []*v2.ArtifactCopied, error) {
	input := model.TextBlocks(args.Input())
	if len(args.Artifacts) == 0 {
		return input, nil, nil
	}
	st, err := d.Service.Store.Load(ctx, child)
	if err != nil {
		return nil, nil, err
	}
	if st.DelegatedExecID != "" {
		return input, nil, nil
	}
	var copies []*v2.ArtifactCopied
	for _, src := range args.Artifacts {
		m, c, err := d.copy(ctx, parentSession, src, child, effectID)
		if err != nil {
			return nil, nil, err
		}
		input = append(input, m.Block())
		copies = append(copies, c)
	}
	return input, copies, nil
}

func (d *Delegator) copy(ctx context.Context, srcSession, srcID, dstSession, effectID string) (*artifact.Meta, *v2.ArtifactCopied, error) {
	dst, err := CopyID(dstSession, effectID, srcID)
	if err != nil {
		return nil, nil, err
	}
	m, err := d.Artifacts.Copy(ctx, srcSession, srcID, dstSession, dst)
	if err != nil {
		return nil, nil, fmt.Errorf("artifact %s: %w", srcID, err)
	}
	return m, &v2.ArtifactCopied{EffectId: effectID, SourceSessionId: srcSession, SourceArtifactId: srcID, ArtifactId: m.ID}, nil
}

// Cancel 中断子 Session 中由这次委托开始的执行（父执行被中断或委托超时）。
func (d *Delegator) Cancel(ctx context.Context, nodeID, _ string) error {
	child := ChildSession(nodeID)
	st, err := d.Service.Store.Load(ctx, child)
	if err != nil || st.Created == nil || st.DelegatedExecID == "" {
		return err
	}
	err = d.Service.InterruptExecution(ctx, child, st.DelegatedExecID, "parent")
	if errors.Is(err, service.ErrNotFound) {
		return nil
	}
	return err
}

func (d *Delegator) disclosureEvaluator(st *session.State) *policy.Evaluator {
	if d.Policy != nil {
		return d.Policy
	}
	if d.Service.Policy != nil {
		return d.Service.Policy
	}
	if !st.HasDisclosureConstraints() {
		return nil
	}
	e := &policy.Evaluator{Clock: d.Service.Store.Clock, Consents: d.Service.Consents}
	if d.Artifacts != nil {
		e.ArtifactBlocked = d.Artifacts.Stat
	}
	if d.Service.Revocations != nil {
		e.Revocations = revocation.Checker{Store: d.Service.Revocations, Deletions: d.Service.Deletions}
	}
	return e
}
