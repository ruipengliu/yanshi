package runtime

import (
	"context"
	"errors"
	"slices"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/artifact"
	"yanshi/internal/loop"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/session"
)

func (w *Worker) callLoop(ctx context.Context, r *session.Run, def *agentdef.Def, contextRequest *model.Request) error {
	if w.cfg.Loops == nil {
		return w.fail(ctx, r, "external loop is not configured")
	}
	q := &v1.LoopStepRequest{SessionId: w.st.SessionID, RunId: r.ID, Attempt: w.attempt, Turn: uint32(r.Turns + 1),
		EndUser: w.st.Created.GetEndUser(), Agent: w.st.Agent, State: slices.Clone(r.LoopState)}
	if err := loop.SetContext(q, contextRequest); err != nil {
		return w.fail(ctx, r, "invalid external loop context")
	}
	called := w.now()
	start := time.Now()
	var resp *v1.LoopStepResponse
	err := w.during(ctx, r, func(ctx context.Context) error {
		var err error
		resp, err = w.cfg.Loops.Step(ctx, def.Loop.Server, w.st.Created.GetBusinessLine(), q)
		return err
	})
	outcome := "ok"
	if err != nil {
		outcome = "error"
	}
	metrics.LoopStepDuration.WithLabelValues(outcome).Observe(metrics.Since(start))
	if errors.Is(err, loop.ErrConfig) {
		return w.fail(ctx, r, "external loop is not registered for this business line")
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, errSuperseded) {
		return nil
	}
	if err != nil {
		// 暂时性失败留给下一 Step；连续不可用由 StepErrorBudget 使 Run 失败。
		return err
	}
	if resp == nil {
		return errors.New("external loop returned no response")
	}
	w.cfg.Meter.Loop(ctx, w.usageScope(), "use_"+w.cfg.Store.IDs(), agentdef.Label(w.st.Agent), def.Loop.Server, w.now())
	msg := &v1.AssistantMessage{RunId: r.ID, Attempt: w.attempt, Loop: def.Loop.Server, LoopState: resp.GetState(),
		Content: resp.GetContent(), ToolCalls: resp.GetToolCalls(), DurationMs: millis(w.now().Sub(called))}
	if err := session.ValidateLoopOutput(msg); err != nil {
		return err
	}
	for i, block := range msg.Content {
		if media := block.GetMedia(); media != nil {
			id, _ := artifact.ParseURI(media.GetUri())
			if w.cfg.Artifacts == nil {
				return errors.New("external loop artifact cannot be verified")
			}
			meta, err := w.cfg.Artifacts.Stat(ctx, id)
			if err != nil || meta.SessionID != w.st.SessionID {
				return errors.New("external loop artifact not found in this Session")
			}
			msg.Content[i] = meta.Block()
		}
	}
	for _, tc := range msg.ToolCalls {
		tc.CallId = "call_" + w.cfg.Store.IDs()
	}
	return w.commitAssistant(ctx, r, msg)
}
