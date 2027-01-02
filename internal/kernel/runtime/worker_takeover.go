package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/eventlog"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// 等待中的执行仍可能有工作。已派发的效果只等回执；未决审批到期时由 Worker 处理超时。
func hasDispatchWork(st *session.State, exec *session.Execution, now time.Time) bool {
	for _, id := range exec.PendingEffectIDs(st) {
		tr := st.EffectStates.Get(id)
		if tr.Dispatched || tr.CancelDisposition != v1.CancelDisposition_CANCEL_DISPOSITION_NONE {
			continue
		}
		if tr.Approval == nil || tr.Decision.GetApproved() ||
			(tr.Decision == nil && !now.Before(tr.Approval.GetDeadline().AsTime())) {
			return true
		}
	}
	return false
}

// waitBeforeStart 在写入新代次前过滤空唤醒。主动移交的运行态执行没有等待期限，
// 需要新 Worker 先取得代次才能恢复，不能在旧代次放行提案。
func waitBeforeStart(st *session.State, exec *session.Execution, now time.Time) (bool, time.Time) {
	if exec.Status != session.ExecutionWaiting {
		return false, time.Time{}
	}
	ready, until := exec.ReadyToResume(st, now)
	if ready || hasDispatchWork(st, exec, now) {
		return false, time.Time{}
	}
	switch exec.ControlKind {
	case v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_UNSPECIFIED, v1.ExecutionControlKind_EXECUTION_CONTROL_KIND_CONTINUE:
		if exec.SuspendedUntil.IsZero() && (exec.SuspendReason == "handoff" || exec.SuspendReason == "backoff") {
			return false, time.Time{}
		}
	}
	return true, until
}

var errInvalidTakeoverLog = errors.New("invalid takeover log")

// takeoversExhausted 判断再接管一次是否会超限。每段的首个 Started 是基线，
// 此后同一执行未推进又启动才算一次。上下文不含这些事件，按投影序号从日志尾部
// 逆向分页，遇到进展或足够多的启动即止，快照恢复与全量重放的判断相同。
func (w *Worker) takeoversExhausted(ctx context.Context, exec *session.Execution) (bool, error) {
	limit := w.cfg.MaxTakeovers
	if limit >= 0 && exec.ExecEpoch <= uint64(limit) {
		return false, nil
	}
	starts := 0
	for end := w.st.Seq; end > exec.ConsumedSeq; {
		n := min(end-exec.ConsumedSeq, 32)
		page, err := w.cfg.Store.ReadHistoryPage(ctx, w.st.SessionID, end-n, int(n))
		if errors.Is(err, eventlog.ErrInvalidPage) || errors.Is(err, session.ErrArchiveCorrupt) {
			return false, errors.Join(errInvalidTakeoverLog, err)
		}
		if err != nil {
			return false, err
		}
		if len(page) == 0 {
			return false, session.ErrGone
		}
		for _, e := range slices.Backward(page) {
			if e.GetSeq() != end || e.GetSessionId() != w.st.SessionID {
				return false, fmt.Errorf("%w at seq %d", errInvalidTakeoverLog, end)
			}
			end--
			if e.GetExecutionStarted().GetExecId() == exec.ExecID {
				starts++
				if starts > limit {
					return true, nil
				}
			} else if executionProgress(e, exec) {
				return false, nil
			}
		}
	}
	return false, nil
}

// 纯审计记录及其他执行的启动不会清空计数。提案必然推进 StateRev。
func executionProgress(e *v1.Event, exec *session.Execution) bool {
	id := exec.ExecID
	switch p := e.GetPayload().(type) {
	case *v1.Event_ProposalAccepted:
		return p.ProposalAccepted.GetExecId() == id
	case *v1.Event_ExecutionSuspended:
		return p.ExecutionSuspended.GetExecId() == id
	case *v1.Event_InputAccepted:
		return p.InputAccepted.GetExecId() == id
	case *v1.Event_ApprovalRequested:
		return p.ApprovalRequested.GetExecId() == id
	case *v1.Event_ApprovalDecided:
		return p.ApprovalDecided.GetExecId() == id
	case *v1.Event_TargetSwitched:
		return true
	case *v1.Event_EffectDispatched:
		return slices.Contains(exec.EffectIDs, p.EffectDispatched.GetEffectId()) ||
			p.EffectDispatched.GetInteraction().GetExecId() == id
	case *v1.Event_EffectEvidenceRecorded:
		return slices.Contains(exec.EffectIDs, p.EffectEvidenceRecorded.GetEffectId()) ||
			p.EffectEvidenceRecorded.GetKind() == v1.EffectKind_EFFECT_KIND_INTERACTION
	case *v1.Event_EffectCancelRequested:
		return slices.Contains(exec.EffectIDs, p.EffectCancelRequested.GetEffectId())
	}
	return false
}
