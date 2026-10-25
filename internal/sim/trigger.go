package sim

import (
	"fmt"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/session"
)

// 独立重放触发的前置状态：未关闭、没有活跃 Run、同一位置至多一次，且已过最后写入的静默期。
// 时间来自日志而不是当前虚拟时钟，所以之后任意跳动时钟也不能掩盖过早触发。
func (w *World) checkTriggers(sid string, events []*v1.Event) error {
	st := &session.State{}
	seen := map[string]bool{}
	for _, e := range events {
		if t := e.GetRunRequested().GetTrigger(); t != nil {
			def, err := w.agents.Get(st.Agent)
			if err != nil {
				return err
			}
			stream, due := def.NextTrigger(st)
			key := session.TriggerInputID(t.GetStream(), t.GetCaptureSeq())
			if seen[key] || stream == nil || stream.Name != t.GetStream() || e.GetTime().AsTime().Before(due) ||
				st.Captures.Streams[t.GetStream()].LastSeq != t.GetCaptureSeq() {
				return fmt.Errorf("invariant: invalid trigger %s in %s at seq %d", key, sid, e.GetSeq())
			}
			seen[key] = true
		}
		if err := st.Apply(e); err != nil {
			return err
		}
	}
	return nil
}
