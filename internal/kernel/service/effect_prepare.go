package service

import (
	"context"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ErrPrepareUnavailable 表示未收到明确拒绝，调用者可持原提案和效果身份重试。
var ErrPrepareUnavailable = tracing.NewError("prepare_unavailable", "adapter preparation unavailable")

// prepareCommand 只在提案的事务外预检调用。派发、重投和审批均从账本重建命令。
func (s *Service) prepareCommand(ctx context.Context, st *session.State, intent *v2.EffectIntent, item *checkedDisclosure) error {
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
		b.Taint.ConsentOrigins = d.ConsentOrigins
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
	callCtx, cancel := context.WithTimeout(ctx, effectCallTimeout)
	defer cancel()
	resp, err := item.rules.Preparer(callCtx, &v2.PrepareRequest{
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
