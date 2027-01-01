package transition

import (
	"strconv"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// BarrierTracker 记录单个执行在当前 state_rev 上因 unconsumed_facts 冲突触发的屏障重试状态。
// 作为纯值结构体，供 Worker 零 IO 推进与测试直接校验。
type BarrierTracker struct {
	ExecID   string
	StateRev uint64
	Retries  int
}

// ShouldDebounce 判断当前步骤在重新构建 DecideRequest 之前是否需要等待防抖窗口。
func (b BarrierTracker) ShouldDebounce(execID string, stateRev uint64, debounce time.Duration) bool {
	return b.ExecID == execID && b.StateRev == stateRev && b.Retries > 0 && debounce > 0
}

// RecordConflict 记录一次 unconsumed_facts 屏障冲突并返回更新后的追踪状态与是否允许继续重试。
func (b BarrierTracker) RecordConflict(execID string, stateRev uint64, maxRetries int) (next BarrierTracker, retry bool) {
	if b.ExecID != execID || b.StateRev != stateRev {
		b = BarrierTracker{ExecID: execID, StateRev: stateRev}
	}
	b.Retries++
	return b, b.Retries <= maxRetries
}

// BarrierExhaustionInput 是规划屏障重试耗尽转移所需的纯只读输入。
type BarrierExhaustionInput struct {
	State            *session.State
	Exec             *session.Execution
	ExpectedStateRev uint64
	TrailingEvents   []*v1.Event
	NextExecID       string
}

// PlanBarrierExhaustion 生成屏障重试耗尽时应原子提交的系统事件批：
// 失败当前执行（barrier_exhausted）、记录 OutputBlocked，并在存在待处理 steer 输入时
// 为新执行重排 InputAccepted。当状态已推进（StateRev 不匹配）时返回 (nil, false)。
func PlanBarrierExhaustion(in BarrierExhaustionInput) ([]*v1.Event, bool) {
	if in.State == nil || in.Exec == nil || in.Exec.StateRev != in.ExpectedStateRev {
		return nil, false
	}
	var pendingBlocks []*v1.ContentBlock
	for _, e := range in.TrailingEvents {
		if e.GetSeq() > in.State.Seq {
			break
		}
		if acc := e.GetInputAccepted(); acc != nil && acc.GetSteered() && acc.GetExecId() == in.Exec.ExecID {
			pendingBlocks = append(pendingBlocks, acc.GetInput()...)
		}
	}
	env := ExecutionEnvelope(in.State, in.Exec)
	events := []*v1.Event{
		{
			Envelope: env,
			Payload: &v1.Event_ProposalAccepted{ProposalAccepted: &v1.ProposalAccepted{
				ExecId:      in.Exec.ExecID,
				ExecEpoch:   in.Exec.ExecEpoch,
				ProposalId:  "sys:barrier_exhausted:" + in.Exec.ExecID + ":" + strconv.FormatUint(in.Exec.StateRev, 10),
				StateRev:    in.Exec.StateRev + 1,
				ConsumedSeq: in.Exec.ConsumedSeq,
				ControlKind: v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_FAIL,
				FailureCode: "barrier_exhausted",
			}},
		},
		{
			Envelope: env,
			Payload: &v1.Event_OutputBlocked{OutputBlocked: &v1.OutputBlocked{
				ExecId:    in.Exec.ExecID,
				ExecEpoch: in.Exec.ExecEpoch,
				Reason:    "barrier_exhausted",
			}},
		},
	}
	if len(pendingBlocks) > 0 {
		events = append(events, &v1.Event{
			Payload: &v1.Event_InputAccepted{InputAccepted: &v1.InputAccepted{
				ExecId: in.NextExecID,
				Input:  pendingBlocks,
			}},
		})
	}
	return events, true
}

// PostCommitAction 描述提案提交同步后的下一步确定性动作分类。
type PostCommitAction uint8

const (
	PostCommitNone PostCommitAction = iota
	PostCommitDispatchWaiting
	PostCommitDispatchOrParkDone
	PostCommitFailUnhandledEffects
)

// ClassifyPostCommit 根据最新执行投影判断提交提案后应派发效果、挂起还是收尾失败。
func ClassifyPostCommit(st *session.State, execID string, hasWaitingDispatchWork bool) PostCommitAction {
	if st == nil {
		return PostCommitNone
	}
	updated := st.Executions.Get(execID)
	if updated == nil {
		return PostCommitNone
	}
	if updated.Status == session.ExecutionWaiting && hasWaitingDispatchWork {
		return PostCommitDispatchWaiting
	}
	if updated.Status == session.ExecutionDone {
		if len(updated.PendingEffectIDs(st)) > 0 {
			return PostCommitDispatchOrParkDone
		}
		if len(updated.UnhandledFailedEffects(st)) > 0 {
			return PostCommitFailUnhandledEffects
		}
	}
	return PostCommitNone
}

// EarliestPendingApprovalDeadline 返回执行名下所有未决审批的最早截止时间（不晚于 until）。
func EarliestPendingApprovalDeadline(st *session.State, exec *session.Execution, until time.Time) time.Time {
	if st == nil || exec == nil {
		return until
	}
	for _, id := range exec.PendingEffectIDs(st) {
		tr := st.EffectStates.Get(id)
		if a := tr.Approval; a != nil && tr.Decision == nil && a.Deadline.AsTime().Before(until) {
			until = a.Deadline.AsTime()
		}
	}
	return until
}
