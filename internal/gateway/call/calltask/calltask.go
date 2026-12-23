// Package calltask 将通话编排决策交给内核的持久提交与恢复路径。
package calltask

import (
	"context"

	"google.golang.org/protobuf/proto"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/gateway/call/callapi"
	"github.com/ruipengliu/yanshi/internal/kernel/service"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// Process 处理一条已提交的工具事实；无效请求也必须有持久处置。
func Process(ctx context.Context, svc *service.Service, sid string, fact *v2.Event, action callapi.ToolAction) (*service.SubmitResult, error) {
	if action.Input == "" || action.InvalidReply != "" {
		return svc.RejectCallTool(ctx, sid, fact, v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS)
	}
	return svc.SubmitCallTool(ctx, sid, fact, action.Input)
}

// Recover 在没有在线媒体的情况下恢复待处理事实。
func Recover(ctx context.Context, svc *service.Service, st *session.State, streamID string, policy callapi.ToolPolicy) (bool, error) {
	return svc.RecoverCallToolsWith(ctx, st, streamID, func(req *v2.StreamToolRequested) (string, string) {
		action := policy.OnCallFact(proto.CloneOf(req))
		return action.Input, action.InvalidReply
	})
}
