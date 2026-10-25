package runtime

import (
	"context"
	"errors"
	"time"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/agentdef"
	"yanshi/internal/metrics"
	"yanshi/internal/model"
	"yanshi/internal/session"
)

// triggerDef 与用户输入一样在开启 Run 时处理撤回；不会继续用已撤回版本的固定输入与静默期。
func (w *Worker) triggerDef(st *session.State) (*agentdef.Def, error) {
	if st.Created == nil || st.Closed != nil || len(st.Captures.Streams) == 0 {
		return &agentdef.Def{}, nil
	}
	if to, ok := w.cfg.Agents.Withdrawn(st.Agent); ok {
		return to, nil
	}
	return w.cfg.Agents.Get(st.Agent)
}

// trigger 在同步路径里决定并写入；冲突后重新看流位置、活跃 Run 与静默截止时间。写入不另行入队，
// 崩溃前后现有租约都留在队列中，接手者从日志中的触发位置恢复（ADR-0040）。
func (w *Worker) trigger(ctx context.Context) error {
	var retryAt time.Time
	written := false
	err := w.cfg.Store.Update(ctx, w.st, func(st *session.State) (session.Decision, error) {
		retryAt, written = time.Time{}, false
		def, err := w.triggerDef(st)
		if err != nil {
			return session.Decision{}, err
		}
		stream, due := def.NextTrigger(st)
		if stream == nil || w.now().Before(due) {
			return session.Decision{}, nil
		}
		if w.cfg.TriggerAdmission != nil {
			retryAt, err = w.cfg.TriggerAdmission.AdmitTrigger(ctx, st)
			if err != nil || !retryAt.IsZero() {
				return session.Decision{}, err
			}
		}
		var events []*v1.Event
		if to, ok := w.cfg.Agents.Withdrawn(st.Agent); ok {
			events = append(events, &v1.Event{Payload: &v1.Event_AgentSwitched{AgentSwitched: &v1.AgentSwitched{From: st.Agent, To: to.Ref(), Reason: "withdrawn"}}})
		}
		seq := st.Captures.Streams[stream.Name].LastSeq
		events = append(events, &v1.Event{Payload: &v1.Event_RunRequested{RunRequested: &v1.RunRequested{
			RunId: "run_" + w.cfg.Store.IDs(), Input: model.TextBlocks(stream.Trigger.Input),
			InputId: session.TriggerInputID(stream.Name, seq), Trigger: &v1.Trigger{Stream: stream.Name, CaptureSeq: seq},
		}}})
		written = true
		return session.Decision{Events: events}, nil
	})
	if errors.Is(err, session.ErrGone) {
		w.drop()
		return nil
	}
	if err != nil {
		return err
	}
	if !retryAt.IsZero() {
		metrics.Triggers.WithLabelValues("deferred").Inc()
		return w.park(ctx, minTime(retryAt, w.now().Add(w.cfg.QuotaRecheck)))
	}
	if written {
		metrics.Triggers.WithLabelValues("started").Inc()
	}
	return nil
}
