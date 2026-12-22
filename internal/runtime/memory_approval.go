package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability"
	"yanshi/internal/session"
)

const memoryApprovalConstraint = "kernel.memory_approval"

func memoryApproval(name, args string) *v1.MandatoryConstraint {
	digest := sha256.Sum256([]byte(name + "\x00" + args))
	return &v1.MandatoryConstraint{Kind: memoryApprovalConstraint, Version: 1, Value: digest[:]}
}

// memoryApprovalMatches 从日志核对同一 Run 中的申请与决定。历史申请没有摘要时使用已记录的原始调用。
func (w *Worker) memoryApprovalMatches(ctx context.Context, inv capability.Invocation, name string) (bool, error) {
	digest := memoryApproval(name, inv.Arguments).GetValue()
	var original, requested, approved bool
	err := session.ScanLog(ctx, w.cfg.Store.Log, inv.SessionID, func(e *v1.Event) bool {
		if e.GetSeq() > w.st.Seq {
			return false
		}
		if m := e.GetAssistantMessage(); m.GetRunId() == inv.RunID {
			for _, call := range m.GetToolCalls() {
				if call.GetCallId() == inv.CallID {
					original = call.GetCapability() == name && call.GetArgumentsJson() == inv.Arguments
				}
			}
		}
		if a := e.GetApprovalRequested(); a.GetRunId() == inv.RunID && a.GetCallId() == inv.CallID {
			requested = original
			for _, constraint := range e.GetEnvelope().GetMandatory() {
				if constraint.GetKind() == memoryApprovalConstraint {
					requested = requested && constraint.GetVersion() == 1 && bytes.Equal(constraint.GetValue(), digest)
				}
			}
		}
		if d := e.GetApprovalDecided(); d.GetRunId() == inv.RunID && d.GetCallId() == inv.CallID {
			approved = requested && d.GetApproved()
			return false
		}
		return true
	})
	return approved, err
}
