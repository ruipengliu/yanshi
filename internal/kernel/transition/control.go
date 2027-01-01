package transition

import (
	"fmt"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// WakeOnEnding 报告结束执行的写入是否同时唤醒 Session：
// 委托派生的子 Session 需要其 Worker 把终态写回父效果；有定时则需重新计算停放时间。
func WakeOnEnding(st *session.State) bool {
	return st.Created.GetParent() != nil || len(st.OpenSchedules()) > 0
}

// PlanInterrupt 纯评估中断指定执行的状态转移。
// 若执行已终态且无未结效果则返回空决策；已处于 Interrupted 时仍返回 shouldCancel=true 以便幂等补撤效果。
func PlanInterrupt(st *session.State, execID, by string) (decision session.Decision, interrupted *v1.Event, shouldCancel bool, err error) {
	exec := st.Executions.Get(execID)
	if exec == nil {
		return session.Decision{}, nil, false, fmt.Errorf("%w: execution %s", ErrNotFound, execID)
	}
	if exec.Status.Terminal() && (exec.Status != session.ExecutionDone || len(exec.PendingEffectIDs(st)) == 0) {
		return session.Decision{}, nil, exec.Status == session.ExecutionInterrupted, nil
	}
	interrupted = &v1.Event{Payload: &v1.Event_ExecutionInterrupted{
		ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: execID, By: by},
	}}
	return session.Decision{Events: []*v1.Event{interrupted}, Wake: WakeOnEnding(st)}, interrupted, true, nil
}

// PlanClose 纯评估关闭 Session 的状态转移：中断全部未终态执行并追加 SessionClosed。
// 会话已关闭或空闲保留策略发现仍有活跃定时时返回空决策。
func PlanClose(st *session.State, by, reason string) (decision session.Decision, interrupted []*v1.Event) {
	if st.Closed != nil {
		return session.Decision{}, nil
	}
	// 在乐观并发决策中复查，避免 Janitor 读取后新建定时被误关。
	if by == "retention" && reason == "idle" {
		if _, active := st.NextScheduleDue(); active {
			return session.Decision{}, nil
		}
	}
	var events []*v1.Event
	for _, exec := range st.Executions.All {
		if !exec.Status.Terminal() {
			ev := &v1.Event{Payload: &v1.Event_ExecutionInterrupted{ExecutionInterrupted: &v1.ExecutionInterrupted{ExecId: exec.ExecID, By: by}}}
			interrupted = append(interrupted, ev)
			events = append(events, ev)
		}
	}
	events = append(events, &v1.Event{Payload: &v1.Event_SessionClosed{SessionClosed: &v1.SessionClosed{By: by, Reason: reason}}})
	return session.Decision{Events: events, Wake: WakeOnEnding(st)}, interrupted
}
