// Package calltask 将已提交的入口 A 通话工具事实映射到普通任务输入。
package calltask

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/service"
	"yanshi/internal/session"
)

const Name = "run_task"

func Input(fact *v1.StreamToolRequested) (string, string) {
	if fact.GetToolName() != Name {
		return "", fmt.Sprintf("没有名为 %s 的工具；需要做事时用 %s。", fact.GetToolName(), Name)
	}
	var args struct {
		Task string `json:"task"`
	}
	if err := json.Unmarshal(fact.GetParams(), &args); err != nil || strings.TrimSpace(args.Task) == "" {
		return "", "参数错误：task 不能为空，请写清楚要做什么。"
	}
	return args.Task, ""
}

// Process 处理一条已提交的工具事实；无效请求也必须有持久处置。
func Process(ctx context.Context, svc *service.Service, sid string, fact *v1.Event) (*service.SubmitResult, error) {
	text, reply := Input(fact.GetStreamToolRequested())
	if reply != "" {
		return svc.RejectCallTool(ctx, sid, fact, v1.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS)
	}
	return svc.SubmitCallTool(ctx, sid, fact, text)
}

// Recover 在没有在线媒体的情况下恢复待处理事实。
func Recover(ctx context.Context, svc *service.Service, st *session.State, streamID string) (bool, error) {
	var changed bool
	for _, fact := range st.PendingCallToolRequests(streamID) {
		result, err := Process(ctx, svc, st.SessionID, fact)
		if result != nil {
			changed = true
		}
		if errors.Is(err, service.ErrNotFound) || errors.Is(err, service.ErrConflict) {
			// 通话或 Session 已被其他写入方结束。
			return changed, nil
		}
		if err != nil {
			return changed, err
		}
	}
	return changed, nil
}
