package runtime

import (
	"context"
	"encoding/json"

	"yanshi/internal/capability"
	"yanshi/internal/memory"
	"yanshi/internal/policy"
	"yanshi/internal/session"
)

func (w *Worker) sourceWriteDisclosure(ctx context.Context, r *session.Run, c *session.Call, tool *capability.Tool, params []byte) (policy.DisclosureRequest, string, error) {
	version := toolVersion(*tool)
	if w.cfg.SourceWrite == nil {
		return policy.DisclosureRequest{}, "", policy.ErrDenied
	}
	t, digest, err := w.cfg.SourceWrite.VerifySourceWrite(ctx, w.cfg.Store, w.st, memory.SourceWrite{
		RunID: r.ID, CommandID: c.Call.GetCallId(), Destination: "memory", Capability: version,
		Binding: c.Call.GetSourceBinding(), ConsumedSeq: c.SourceConsumedSeq, Digest: c.SourceBindingSHA256,
		ModelParams: []byte(c.Call.GetArgumentsJson()), Params: params,
	})
	req := policy.DisclosureRequest{
		Exit: policy.ExitMemoryScheduleWrite, TaintContext: t, SessionID: w.st.SessionID,
		BusinessLine: w.st.Created.GetBusinessLine(), EndUser: w.st.Created.GetEndUser(),
		Destination: "memory", Local: true, Capability: version, ArtifactRefs: rawArgumentArtifactRefs(params),
	}
	return req, digest, err
}

func rawArgumentArtifactRefs(params []byte) []string {
	var args any
	if json.Unmarshal(params, &args) != nil {
		return nil
	}
	return argumentArtifactRefs(args)
}

func (w *Worker) startedSourceWrite(runID, callID, digest string) func(context.Context, memory.WriteRequest) (policy.DisclosureRequest, error) {
	return func(ctx context.Context, save memory.WriteRequest) (policy.DisclosureRequest, error) {
		var empty policy.DisclosureRequest
		if save.SessionID != w.st.SessionID || save.CallID != callID || save.HasOptions {
			return empty, policy.ErrDenied
		}
		st, err := w.cfg.Store.Load(ctx, save.SessionID)
		if err != nil {
			return empty, err
		}
		r := st.Run(runID)
		if st.Created == nil || st.Created.GetBusinessLine() != save.BusinessLine || st.Created.GetEndUser() != save.EndUser ||
			r == nil || !w.owns(r) {
			return empty, policy.ErrDenied
		}
		c := r.PendingCall()
		if c == nil || c.Call.GetCallId() != callID || !c.Started() || c.SourceBindingSHA256 != digest ||
			c.StartedAttempts[len(c.StartedAttempts)-1] != w.attempt {
			return empty, policy.ErrDenied
		}
		def, err := w.cfg.Agents.Pinned(st.Agent)
		if err != nil {
			return empty, err
		}
		view := &Worker{cfg: w.cfg, st: st}
		tool, err := view.resolve(ctx, def, c.Call.GetCapability())
		if err != nil {
			return empty, err
		}
		if tool == nil || tool.Local == nil || tool.RequiresApproval() {
			return empty, policy.ErrDenied
		}
		params, _ := json.Marshal(struct {
			Category memory.Category `json:"category"`
			Content  string          `json:"content"`
		}{save.Category, save.Content})
		req, _, err := view.sourceWriteDisclosure(ctx, r, c, tool, params)
		return req, err
	}
}
