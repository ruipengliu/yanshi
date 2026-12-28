package delegation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/artifact"
	"github.com/ruipengliu/yanshi/internal/kernel/lifecycle"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/model"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

// ParentDone 是子 Worker 发现父效果不再等待、自行中断委托执行时的中断方。
const ParentDone = "parent_done"

// Reconcile 在子 Session 的委托执行进行中、父效果却不再等待时中断委托执行，返回 true。
func (d *Delegator) Reconcile(ctx context.Context, child *session.State) (bool, error) {
	p := child.Created.GetParent()
	exec := child.Active()
	if p == nil || exec == nil || exec.ExecID != child.DelegatedExecID {
		return false, nil
	}
	if waiting, err := d.parentWaiting(ctx, p); err != nil || waiting {
		if err != nil {
			d.log().Warn("delegation reconcile skipped", "session", child.SessionID, "parent", p.GetSessionId(), "err_code", tracing.ErrorCode(err))
		}
		return false, nil
	}
	err := d.Service.InterruptExecution(ctx, child.SessionID, exec.ExecID, ParentDone)
	if errors.Is(err, service.ErrNotFound) {
		err = nil
	}
	return true, err
}

func (d *Delegator) parentWaiting(ctx context.Context, p *v2.ParentRef) (bool, error) {
	svc := d.Service
	if gone, err := lifecycle.Deleted(ctx, svc.Deletions, p.GetSessionId()); err != nil || gone {
		return false, err
	}
	st, err := svc.Store.Load(ctx, p.GetSessionId())
	if err != nil {
		return false, err
	}
	if st.Closed != nil {
		return false, nil
	}
	exec := st.Executions.Get(p.GetExecId())
	if exec == nil || exec.Status.Terminal() {
		return false, nil
	}
	if tr, ok := st.EffectStates.Lookup(p.GetEffectId()); ok {
		return tr.OutcomeKnowledge == v2.OutcomeKnowledge_OUTCOME_KNOWLEDGE_PENDING &&
			tr.CancelDisposition == v2.CancelDisposition_CANCEL_DISPOSITION_NONE, nil
	}
	return true, nil
}

// Report 把子 Session 中委托执行的终态写回父效果（重复调用幂等）。
func (d *Delegator) Report(ctx context.Context, child *session.State) error {
	p := child.Created.GetParent()
	if p == nil || child.DelegatedExecID == "" {
		return nil
	}
	exec := child.Executions.Get(child.DelegatedExecID)
	if exec == nil || !exec.Status.Terminal() {
		return nil
	}
	if exec.Status == session.ExecutionDone && len(exec.PendingEffectIDs(child)) > 0 {
		return nil
	}
	text, media, err := d.lastMessage(ctx, child, child.DelegatedExecID)
	if err != nil {
		return err
	}
	req := child.DisclosureRequest(policy.ExitReplyArtifact, p.GetSessionId())
	if evaluator := d.disclosureEvaluator(child); evaluator != nil && (exec.Status == session.ExecutionDone || exec.Status == session.ExecutionFailed) {
		req.Local = true
		for _, item := range media {
			if uri := item.GetUri(); uri != "" && !slices.Contains(req.ArtifactRefs, uri) {
				req.ArtifactRefs = append(req.ArtifactRefs, uri)
			}
		}
		for _, id := range artifactRef.FindAllString(text, -1) {
			uri := artifact.URI(id)
			if !slices.Contains(req.ArtifactRefs, uri) {
				req.ArtifactRefs = append(req.ArtifactRefs, uri)
			}
		}
		decision, err := evaluator.AuthorizeDisclosure(ctx, req)
		if err != nil || decision.Decision != policy.Allow {
			return d.result(ctx, p.GetSessionId(), p.GetExecId(), p.GetEffectId(), policy.ErrDenied.Error(), true)
		}
		parent, err := d.Service.Load(ctx, p.GetSessionId())
		if errors.Is(err, service.ErrNotFound) || errors.Is(err, session.ErrGone) {
			return nil
		}
		if err != nil {
			return err
		}
		parentTaint := parent.SessionTaintContext()
		if decision.RestrictDestinations && (!parentTaint.RestrictDestinations ||
			slices.ContainsFunc(parentTaint.Destinations, func(dest string) bool { return !slices.Contains(decision.Destinations, dest) })) {
			return d.result(ctx, p.GetSessionId(), p.GetExecId(), p.GetEffectId(), policy.ErrDenied.Error(), true)
		}
		if !req.ExpiresAt.IsZero() && (parentTaint.ExpiresAt.IsZero() || parentTaint.ExpiresAt.After(req.ExpiresAt)) {
			return d.result(ctx, p.GetSessionId(), p.GetExecId(), p.GetEffectId(), policy.ErrDenied.Error(), true)
		}
		req.Labels = decision.Labels
		protectedLabel := func(label string) bool { return label != policy.UntrustedExternal && label != policy.NoThirdPartyA2A }
		protected := slices.ContainsFunc(decision.Labels, protectedLabel)
		if slices.ContainsFunc(decision.Labels, func(label string) bool {
			return protectedLabel(label) && !slices.Contains(parentTaint.Labels, label)
		}) || slices.ContainsFunc(decision.ConsentOrigins, func(origin policy.ConsentOrigin) bool {
			return !slices.Contains(parentTaint.ConsentOrigins, origin)
		}) || (protected && slices.ContainsFunc(req.Sources, func(source policy.SourceRef) bool {
			return (source.Kind != "input" || source.ID != InputID(p.GetEffectId())) && !slices.Contains(parentTaint.Sources, source)
		})) {
			return d.result(ctx, p.GetSessionId(), p.GetExecId(), p.GetEffectId(), policy.ErrDenied.Error(), true)
		}
	}
	var inheritedLabels []string
	if slices.Contains(req.Labels, policy.NoThirdPartyA2A) {
		inheritedLabels = []string{policy.NoThirdPartyA2A}
	}
	switch exec.Status {
	case session.ExecutionDone:
		content, copies, err := d.handBack(ctx, child.SessionID, p, text, media)
		if err != nil || content == nil {
			return err
		}
		return d.write(ctx, p.GetSessionId(), p.GetExecId(), p.GetEffectId(), child.DelegatedExecID, content, false, copies, inheritedLabels...)
	case session.ExecutionFailed:
		return d.write(ctx, p.GetSessionId(), p.GetExecId(), p.GetEffectId(), child.DelegatedExecID,
			model.TextBlocks("the delegated target failed: "+text), true, nil, inheritedLabels...)
	default:
		return d.write(ctx, p.GetSessionId(), p.GetExecId(), p.GetEffectId(), child.DelegatedExecID,
			model.TextBlocks("the delegated task was interrupted"), true, nil)
	}
}

func (d *Delegator) lastMessage(ctx context.Context, child *session.State, execID string) (string, []*v2.Media, error) {
	text := ""
	var media []*v2.Media
	err := session.ScanLog(ctx, d.Service.Store.Log, child.SessionID, func(e *v2.Event) bool {
		if out := e.GetOutputDelivered(); out != nil && out.GetExecId() == execID {
			var t string
			if d.DeliveredText != nil {
				t = d.DeliveredText(out)
			} else {
				t = defaultOutputDeliveredText(out)
			}
			m := defaultOutputDeliveredMedia(out)
			if t != "" || len(m) > 0 {
				text, media = t, m
			}
		}
		if pa := e.GetProposalAccepted(); pa != nil && pa.GetExecId() == execID && pa.GetControlKind() == v2.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL {
			if pa.GetFailureCode() != "" {
				text, media = pa.GetFailureCode(), nil
			}
		}
		return e.GetSeq() < child.Seq
	})
	if text == "" {
		if exec := child.Executions.Get(execID); exec != nil && exec.FailureCode != "" {
			text = exec.FailureCode
		} else {
			text = "(no reply)"
		}
	}
	return text, media, err
}

func defaultOutputDeliveredMedia(out *v2.OutputDelivered) []*v2.Media {
	if out == nil || len(out.GetParamsJson()) == 0 {
		return nil
	}
	var payload struct {
		Media []struct {
			URI        string `json:"uri"`
			ArtifactID string `json:"artifact_id"`
		} `json:"media"`
		ArtifactIDs []string `json:"artifact_ids"`
	}
	if json.Unmarshal(out.GetParamsJson(), &payload) != nil {
		return nil
	}
	var outMedia []*v2.Media
	for _, m := range payload.Media {
		uri := strings.TrimSpace(m.URI)
		if uri == "" && strings.TrimSpace(m.ArtifactID) != "" {
			uri = artifact.URI(strings.TrimSpace(m.ArtifactID))
		}
		if uri != "" {
			outMedia = append(outMedia, &v2.Media{Uri: uri})
		}
	}
	for _, id := range payload.ArtifactIDs {
		if id = strings.TrimSpace(id); id != "" {
			outMedia = append(outMedia, &v2.Media{Uri: artifact.URI(id)})
		}
	}
	return outMedia
}

func defaultOutputDeliveredText(out *v2.OutputDelivered) string {
	if out == nil || len(out.GetParamsJson()) == 0 {
		return ""
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(out.GetParamsJson(), &fields) != nil {
		return ""
	}
	for _, key := range []string{"text", "speech_text"} {
		var s string
		if json.Unmarshal(fields[key], &s) == nil && strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}

func (d *Delegator) handBack(ctx context.Context, child string, p *v2.ParentRef, text string, media []*v2.Media) ([]*v2.ContentBlock, []*v2.ArtifactCopied, error) {
	var refs []string
	for _, m := range media {
		if id, ok := artifact.ParseURI(m.GetUri()); ok && !slices.Contains(refs, id) {
			refs = append(refs, id)
		}
	}
	for _, id := range artifactRef.FindAllString(text, -1) {
		if !slices.Contains(refs, id) {
			refs = append(refs, id)
		}
	}
	if len(refs) == 0 || d.Artifacts == nil {
		return model.TextBlocks(text), nil, nil
	}
	if waiting, err := d.parentWaiting(ctx, p); err != nil || !waiting {
		return nil, nil, err
	}
	var blocks []*v2.ContentBlock
	var copies []*v2.ArtifactCopied
	skipped := 0
	for _, src := range refs {
		if _, err := d.Artifacts.Stat(ctx, child, src); errors.Is(err, artifact.ErrNotFound) {
			continue
		} else if err != nil {
			return nil, nil, err
		}
		if len(copies) == MaxArtifacts {
			skipped++
			continue
		}
		m, c, err := d.copy(ctx, child, src, p.GetSessionId(), p.GetEffectId())
		if errors.Is(err, artifact.ErrNotFound) {
			return nil, nil, nil
		}
		if err != nil {
			return nil, nil, err
		}
		text = strings.ReplaceAll(text, src, m.ID)
		blocks = append(blocks, m.Block())
		copies = append(copies, c)
	}
	if skipped > 0 {
		text += fmt.Sprintf("\n\n[%d more artifacts were not handed over: at most %d per delegation]", skipped, MaxArtifacts)
	}
	return append(model.TextBlocks(text), blocks...), copies, nil
}

func (d *Delegator) result(ctx context.Context, sessionID, execID, effectID, text string, isErr bool) error {
	return d.write(ctx, sessionID, execID, effectID, "", model.TextBlocks(text), isErr, nil)
}

func (d *Delegator) write(ctx context.Context, sessionID, execID, effectID, childExecID string, content []*v2.ContentBlock, isErr bool, copies []*v2.ArtifactCopied, labels ...string) error {
	var span *tracing.Span
	if d.Tracer.Enabled() {
		span = d.Tracer.Start(tracing.ToolResult, tracing.Session(sessionID), tracing.Exec(execID), tracing.Call(effectID),
			tracing.Kind(tracing.Delegation), tracing.LinkRun(childExecID))
		ctx = span.Context(ctx)
		defer span.End(tracing.Error)
	}
	err := d.Service.DelegationResult(ctx, sessionID, execID, effectID, content, isErr, copies, labels...)
	switch {
	case err == nil:
		outcome := tracing.OK
		if isErr {
			outcome = tracing.Failed
		}
		span.End(outcome)
		return nil
	case errors.Is(err, session.ErrInvalid):
		span.End(tracing.Lost)
		d.log().Info("delegation result dropped", "session", sessionID, "effect", effectID, "err_code", tracing.ErrorCode(err))
		return nil
	case errors.Is(err, session.ErrGone):
		span.End(tracing.Lost)
		return nil
	}
	return err
}
