package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	v2 "github.com/ruipengliu/yanshi/api/yanshi/v2"
	"github.com/ruipengliu/yanshi/internal/kernel/session"
)

// EncodeCallToolFact 为在线通话和崩溃接管生成相同的 v2 结构化输入。
func EncodeCallToolFact(req *v2.StreamToolRequested) (input string, invalidReason string) {
	if req == nil || strings.TrimSpace(req.GetToolName()) == "" {
		return "", "missing tool name"
	}
	payload := struct {
		Kind          string          `json:"kind"`
		ToolName      string          `json:"tool_name"`
		ToolCallID    string          `json:"tool_call_id"`
		ArgumentsJSON json.RawMessage `json:"arguments_json,omitempty"`
	}{
		Kind:       "stream_tool_requested",
		ToolName:   req.GetToolName(),
		ToolCallID: req.GetProviderToolCallId(),
	}
	if args := strings.TrimSpace(string(req.GetParams())); args != "" {
		if !json.Valid([]byte(args)) {
			return "", "invalid tool arguments json"
		}
		payload.ArgumentsJSON = json.RawMessage(args)
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return "", "cannot encode tool request"
	}
	return string(b), ""
}

// DefaultRecoverCallTools 在没有在线媒体或网关的情况下恢复标准 v2 工具事实。
func (s *Service) DefaultRecoverCallTools(ctx context.Context, st *session.State, streamID string) (bool, error) {
	return s.RecoverCallToolsWith(ctx, st, streamID, EncodeCallToolFact)
}

// RecoverCallToolsWith 按日志顺序处置待处理事实。编码器只读请求，返回空输入或拒绝原因时持久拒绝。
func (s *Service) RecoverCallToolsWith(ctx context.Context, st *session.State, streamID string, encode func(*v2.StreamToolRequested) (string, string)) (bool, error) {
	var changed bool
	for _, fact := range st.PendingCallToolRequests(streamID) {
		input, invalid := encode(fact.GetStreamToolRequested())
		var result *SubmitResult
		var err error
		if input == "" || invalid != "" {
			result, err = s.RejectCallTool(ctx, st.SessionID, fact, v2.StreamToolDisposition_STREAM_TOOL_DISPOSITION_INVALID_PARAMS)
		} else {
			result, err = s.SubmitCallTool(ctx, st.SessionID, fact, input)
		}
		if result != nil {
			changed = true
		}
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrConflict) {
			// 通话或 Session 已被其他写入方结束。
			return changed, nil
		}
		if err != nil {
			return changed, err
		}
	}
	return changed, nil
}
