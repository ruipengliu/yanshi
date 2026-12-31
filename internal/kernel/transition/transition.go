// Package transition 实现纯确定性、零 IO 的 L0 会话状态转移内核（Functional Core）。
//
// 本包不依赖任何存储驱动、网络或 context.Context：所有函数仅接收只读投影、输入请求与
// 显式时钟，确定性地校验不变量并产出待提交的事件批与唤醒意图（session.Decision）或结构化冲突响应。
package transition

import (
	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
	"github.com/ruipengliu/yanshi/internal/platform/tracing"
)

var (
	ErrConflict = tracing.NewError("conflict", "conflict")
	ErrInvalid  = tracing.NewError("invalid_argument", "invalid argument")
	ErrNotFound = tracing.NewError("not_found", "not found")
)

// ExecutionEnvelope 构造属于系统控制面且绑定当前执行上下文的事件信封。
func ExecutionEnvelope(st *session.State, exec *session.Execution) *v1.EventEnvelope {
	e := &v1.EventEnvelope{
		BusinessLine: st.Created.GetBusinessLine(),
		EndUser:      st.Created.GetEndUser(),
		Provenance:   v1.Provenance_PROVENANCE_PLATFORM_SYSTEM,
	}
	if exec != nil {
		e.ExecId = exec.ExecID
		e.ExecEpoch = exec.ExecEpoch
		e.BizVersion = exec.BizVersion
	}
	return e
}
