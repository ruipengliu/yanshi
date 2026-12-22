package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability"
	"yanshi/internal/capture"
	"yanshi/internal/model"
	"yanshi/internal/moderation"
	"yanshi/internal/session"
	"yanshi/internal/summary"
)

// attestedPage 先整页审核，违规时逐段复核，组合违规时整页占位；不把提供商错误带进日志。
func (w *Worker) attestedPage(ctx context.Context, inv capability.Invocation, raw json.RawMessage) ([]*v1.ContentBlock, error) {
	if w.cfg.CaptureRenderer == nil {
		return nil, fmt.Errorf("可信片段渲染器未配置")
	}
	source := capture.Scope{BusinessLine: inv.BusinessLine, EndUser: inv.EndUser, SessionID: inv.SessionID}
	if inv.State == nil {
		return nil, fmt.Errorf("可信片段的来源不可用")
	}
	scope := capture.Scope{BusinessLine: inv.State.Created.GetBusinessLine(), EndUser: inv.State.Created.GetEndUser(), SessionID: inv.State.SessionID}
	if source != scope || scope.BusinessLine == "" || scope.EndUser == "" || scope.SessionID == "" {
		return nil, fmt.Errorf("可信片段的来源不可用")
	}
	var budget int
	if inv.Agent != nil {
		budget = inv.Agent.Context.MaxToolResult
	}
	layout, err := w.cfg.CaptureRenderer.DecodePage(raw, budget)
	if err != nil {
		return nil, err
	}
	if layout == nil {
		return nil, fmt.Errorf("可信片段渲染器未返回排版")
	}
	proofs, err := capture.LegacyEvidence(raw, source, inv.State.CreatedDisclosureBounds().ExpiresAt)
	if err != nil {
		return nil, err
	}
	if len(proofs) > 0 && w.cfg.HistoryRendering.CaptureText == nil {
		return nil, errCaptureFormatterMissing
	}
	revoked, err := w.captureRevoked(ctx, scope, inv.State, proofs)
	if err != nil {
		return nil, err
	}
	segments := make([]*v1.CaptureSegment, 0, len(proofs))
	now := w.now()
	for _, proof := range proofs {
		if err := proof.Validate(scope, now, revoked); err != nil {
			return nil, err
		}
		segments = append(segments, proof.Original)
	}
	if w.cfg.Moderator != nil && len(segments) > 0 {
		check := func(text string) (bool, error) {
			v, err := moderation.Check(ctx, w.cfg.Moderator, moderation.Request{Stage: moderation.Input, BusinessLine: inv.BusinessLine, SessionID: inv.SessionID, Text: text})
			return v.Block, err
		}
		texts := make([]string, len(segments))
		for i, g := range segments {
			texts[i] = g.GetText()
		}
		block, err := check(strings.Join(texts, "\n"))
		if err != nil {
			return nil, fmt.Errorf("旁听页的内容安全检查暂不可用，稍后再读")
		}
		if block {
			blocked, n := make([]bool, len(texts)), 0
			for i, text := range texts {
				blocked[i], err = check(text)
				if err != nil {
					return nil, fmt.Errorf("旁听页的内容安全检查暂不可用，稍后再读")
				}
				if blocked[i] {
					n++
				}
			}
			for i, g := range segments {
				if blocked[i] || n == 0 {
					g.Text, g.Redacted = "", true
				}
			}
		}
	}
	blocks, err := layout(cloneCaptureSegments(segments))
	if err != nil {
		return nil, err
	}
	blocks, err = capture.BindLayout(blocks, segments)
	if err != nil {
		return nil, err
	}
	expanded, err := expandCaptureBlocks(blocks, w.cfg.HistoryRendering.CaptureText)
	if err != nil {
		return nil, err
	}
	if budget > 0 && model.EstimateTokens(expanded) > budget {
		return nil, fmt.Errorf("可信片段的渲染结果超出预算")
	}
	return blocks, nil
}

func cloneCaptureSegments(segments []*v1.CaptureSegment) []*v1.CaptureSegment {
	out := make([]*v1.CaptureSegment, len(segments))
	for i, g := range segments {
		out[i] = proto.CloneOf(g)
	}
	return out
}

func (w *Worker) captureRevoked(ctx context.Context, scope capture.Scope, st *session.State, proofs []capture.SegmentEvidence) (bool, error) {
	evaluator := w.cfg.Policy
	if len(proofs) == 0 || (evaluator == nil && !st.HasDisclosureConstraints()) {
		return false, nil
	}
	if evaluator == nil || evaluator.Revocations == nil {
		return false, errors.New("可信片段的撤回校验未配置")
	}
	sources := make([]summary.SourceVersion, len(proofs))
	for i, proof := range proofs {
		sources[i] = summary.SourceVersion{Kind: "capture", ID: proof.Original.GetRef()}
	}
	revoked, _, err := evaluator.Revocations.CheckAuthoritative(ctx, scope.BusinessLine, scope.EndUser, sources)
	if err != nil {
		return false, errors.New("可信片段的撤回校验暂不可用")
	}
	return revoked, nil
}
