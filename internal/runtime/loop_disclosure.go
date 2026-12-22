package runtime

import (
	"context"
	"errors"
	"slices"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/policy"
	"yanshi/internal/session"
)

func (w *Worker) authorizeLoopDisclosure(ctx context.Context, server string, history []*v1.Event) error {
	bl := w.st.Created.GetBusinessLine()
	req := w.st.DisclosureRequest(policy.ExitExternalLoop, bl+"/"+server)
	if req.Provenance == v1.Provenance_PROVENANCE_EXTERNAL_UNTRUSTED && slices.Equal(req.Labels, []string{policy.UntrustedExternal}) &&
		onlyLoopDeviceResults(w.st, server, w.cfg.Loops.DeviceResults(bl, server)) {
		req.AllowUntrusted = true
		req.AllowedLabels = []string{policy.UntrustedExternal}
	}
	for _, fact := range history {
		req.ArtifactRefs = append(req.ArtifactRefs, session.EventArtifactRefs(fact)...)
	}
	if d, err := w.disclosureEvaluator().AuthorizeDisclosure(ctx, req); err != nil || d.Decision != policy.Allow {
		return errors.Join(policy.ErrDenied, err)
	}
	return nil
}

// 只给同一循环自己发起且有真实设备派发记录的调用授权。
// 从只读副本中排除已核实的结果，再用完整的来源推导检查是否混入其他不可信内容。
// 实际披露仍按原始标签、目的端、来源、授权时限与工件检查。
func onlyLoopDeviceResults(st *session.State, server string, allowed []string) bool {
	if len(allowed) == 0 {
		return false
	}
	type call struct{ run, tool string }
	eligible := make(map[string]call)
	for _, r := range st.Runs {
		for _, c := range r.Calls {
			if !c.Done || !c.Started() || c.Background || c.NodeID == "" || capname.IsReservedNode(c.NodeID) {
				continue
			}
			if name := c.Call.GetCapability(); slices.Contains(allowed, name) {
				eligible[c.Call.GetCallId()] = call{r.ID, name}
			}
		}
	}
	if len(eligible) == 0 {
		return false
	}
	remaining := *st
	remaining.History = make([]*v1.Event, 0, len(st.History))
	issued := make(map[string]string)
	for _, e := range st.History {
		if msg := e.GetAssistantMessage(); msg != nil && msg.GetModel() == "loop/"+server {
			for _, c := range msg.GetToolCalls() {
				if key, ok := eligible[c.GetCallId()]; ok && key.run == msg.GetRunId() && key.tool == c.GetCapability() {
					issued[c.GetCallId()] = key.run
				}
			}
		}
		if m := e.GetToolResult(); m != nil && m.GetRunId() != "" && m.GetRunId() == issued[m.GetCallId()] &&
			m.GetAttempt() == 0 && m.GetFromCall() == "" && e.GetEnvelope() == nil &&
			!slices.ContainsFunc(m.GetContent(), func(b *v1.ContentBlock) bool { return b.GetText() == nil }) {
			continue
		}
		remaining.History = append(remaining.History, e)
	}
	if len(remaining.History) == len(st.History) {
		return false
	}
	rest := remaining.SessionTaintContext()
	return !rest.Untrusted() && rest.Provenance != v1.Provenance_PROVENANCE_USER_APPROVED_SCHEDULE
}
