package runtime

import (
	"context"
	"errors"
	"slices"
	"time"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/target"
	"github.com/ruipengliu/yanshi/internal/platform/pg"
	"github.com/ruipengliu/yanshi/internal/platform/shard"
)

func (w *Worker) authorizeV2Disclosure(ctx context.Context, tgt *target.Target, req *v2.DecideRequest) error {
	if w.st == nil {
		return policy.ErrDenied
	}
	if (tgt == nil || tgt.Decider.URL == "") && w.cfg.Policy == nil && !w.st.HasDisclosureConstraints() {
		return ctx.Err()
	}
	return AuthorizeDecideRequest(ctx, w.st, req, w.disclosureEvaluator(), w.cfg.AcceptRelay)
}

// AuthorizeDecideRequest 对 Worker 和 HTTP 暴露的决策视图执行相同的目的端校验。
// 历史和恢复快照是必需输入，证据正文则逐项裁决，拒绝时保留引用。
func AuthorizeDecideRequest(ctx context.Context, st *session.State, req *v2.DecideRequest, evaluator *policy.Evaluator, acceptRelay policy.RelayPolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if evaluator == nil || st == nil || st.SessionID == "" || req.GetSessionId() != st.SessionID ||
		st.Created.GetBusinessLine() == "" || st.Target.GetTargetId() == "" {
		return policy.ErrDenied
	}
	base, err := st.DecisionDisclosure(ctx, acceptRelay)
	if err != nil {
		if failure := decideCheckFailure(ctx, err); failure != nil {
			return failure
		}
		return policy.ErrDenied
	}
	base.ExactSnapshotArtifactRef = req.GetExactSnapshotArtifactRef()
	var extraRefs []string
	for _, view := range req.GetEffectResults() {
		if view.GetInlineBody() == nil {
			continue
		}
		ref := view.GetEvidenceRef()
		if ref == "" || slices.Contains(base.ArtifactRefs, ref) || slices.Contains(extraRefs, ref) {
			continue
		}
		extraRefs = append(extraRefs, ref)
	}
	if len(evaluator.Hooks) == 0 && len(extraRefs) > 0 {
		allReq := base
		allReq.ArtifactRefs = append(slices.Clip(base.ArtifactRefs), extraRefs...)
		d, err := evaluator.AuthorizeDisclosure(ctx, allReq)
		if failure := decideCheckFailure(ctx, err); failure != nil {
			return failure
		}
		if err == nil && d.Decision == policy.Allow {
			return ctx.Err()
		}
	}
	d, err := evaluator.AuthorizeDisclosure(ctx, base)
	if failure := decideCheckFailure(ctx, err); failure != nil {
		return failure
	}
	if err != nil || d.Decision != policy.Allow {
		return policy.ErrDenied
	}
	for _, view := range req.GetEffectResults() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if view.GetInlineBody() == nil {
			continue
		}
		if slices.Contains(base.ArtifactRefs, view.GetEvidenceRef()) {
			continue
		}
		checkReq := base
		checkReq.ArtifactRefs = append(slices.Clip(base.ArtifactRefs), view.GetEvidenceRef())
		d, err := evaluator.AuthorizeDisclosure(ctx, checkReq)
		if failure := decideCheckFailure(ctx, err); failure != nil {
			return failure
		}
		if errors.Is(err, policy.ErrSnapshotUnavailable) {
			return policy.ErrDenied
		}
		if err != nil || d.Decision != policy.Allow {
			view.InlineBody = nil
			view.InlineOmitted = true
		}
	}
	return ctx.Err()
}

// 核验故障也带有 ErrDenied，须先取回原始错误，避免误报策略拒绝或省略证据。
func decideCheckFailure(ctx context.Context, err error) error {
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	if err == nil {
		return nil
	}
	if failure, ok := errors.AsType[*policy.DisclosureFailure](err); ok {
		err = failure.Cause
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, policy.ErrCheckUnavailable) ||
		errors.Is(err, shard.ErrUnavailable) || pg.IsUnavailable(err) {
		return err
	}
	return nil
}

func earliestDisclosureExpiry(req policy.DisclosureRequest) time.Time {
	var exp time.Time
	if !req.ExpiresAt.IsZero() {
		exp = req.ExpiresAt
	}
	if req.ExplicitApproved && !req.ApprovalExpiresAt.IsZero() && (exp.IsZero() || req.ApprovalExpiresAt.Before(exp)) {
		exp = req.ApprovalExpiresAt
	}
	return exp
}
