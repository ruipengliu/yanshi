package runtime

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/effect"
	"github.com/ruipengliu/yanshi/internal/kernel/policy"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/kernel/usage"
)

var errCommitPending = errors.New("proposal commit unresolved")

// pendingCommit 只由持有当前租约的 Worker 使用。任何新事实、执行接管或租约变更
// 都会使它失效。进程丢失后仍以已提交日志和提案回执为准。
type pendingCommit struct {
	proposal *v2.Proposal
	seq      uint64
	deadline time.Time
	failures int
}

func (p *pendingCommit) current(st *session.State, exec *session.Execution) bool {
	return exec != nil && exec.Active && exec.ExecID == p.proposal.ExecId &&
		exec.ExecEpoch == p.proposal.ExecEpoch && exec.StateRev == p.proposal.ExpectedStateRev &&
		st.Seq == p.seq && st.Closed == nil
}

// commitFailure 先核对已提交事实，再区分确定拒绝和没有确认证据的写入。
// 不把存储异常计入模型失败，也不把底层错误文本带到日志或执行事件。
func (w *Worker) commitFailure(ctx context.Context, exec *session.Execution, proposal *v2.Proposal, before uint64, cause error) error {
	if errors.Is(cause, session.ErrGone) || errors.Is(cause, effect.ErrDeleted) {
		return w.releaseAfterGone(ctx)
	}
	if w.pending == nil {
		w.pending = &pendingCommit{proposal: proto.CloneOf(proposal), seq: before, deadline: w.now().Add(w.cfg.StepErrorBudget)}
	}
	if err := w.syncAndNotify(ctx); err != nil {
		if errors.Is(err, session.ErrGone) {
			return w.releaseAfterGone(ctx)
		}
		return errCommitPending
	}
	cur := w.st.Executions.Get(exec.ExecID)
	if !w.owns(cur) || cur.StateRev != exec.StateRev || w.st.Closed != nil {
		w.pending = nil
		w.observeAttempt()
		return nil
	}
	var invalid *v2.ContractDecodeError
	switch {
	case errors.Is(cause, usage.ErrBudgetExceeded):
		w.pending = nil
		return w.failExecution(ctx, exec, "budget_exceeded")
	case errors.Is(cause, policy.ErrDenied):
		w.pending = nil
		return w.failExecution(ctx, exec, "disclosure_denied")
	case errors.Is(cause, service.ErrInvalid), errors.Is(cause, session.ErrInvalid), errors.Is(cause, effect.ErrInvalid),
		errors.Is(cause, service.ErrProposalConflict), errors.As(cause, &invalid):
		w.pending = nil
		return w.failExecution(ctx, exec, "proposal_rejected")
	case errors.Is(cause, service.ErrConflict) || !w.pending.current(w.st, cur):
		w.pending = nil
		if before == w.st.Seq {
			return w.failExecution(ctx, exec, "proposal_rejected")
		}
		return nil
	}
	w.pending.failures++
	w.backoffExecution(ctx, w.pending.failures)
	return errCommitPending
}
