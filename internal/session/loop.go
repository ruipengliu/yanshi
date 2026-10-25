package session

import (
	"encoding/json"
	"errors"
	"strings"

	v1 "yanshi/gen/yanshi/v1"
)

// MaxLoopState 限制外部循环每步保留的不透明状态；它随 Session 的日志和快照删除。
const MaxLoopState = 64 << 10

// ValidateLoopOutput 同时用于外部服务入口与日志投影：外部循环不能伪造平台专属内容或模型计量。
func ValidateLoopOutput(m *v1.AssistantMessage) error {
	if m.GetLoop() == "" {
		if len(m.GetLoopState()) > 0 {
			return errors.New("loop state requires an external loop")
		}
		return nil
	}
	if len(m.GetLoopState()) > MaxLoopState {
		return errors.New("loop state exceeds 64 KiB")
	}
	if m.GetUsage() != nil || m.GetModel() != "" || m.GetReasoning() != "" {
		return errors.New("external loop cannot supply model usage or reasoning")
	}
	for _, tc := range m.GetToolCalls() {
		if tc == nil || tc.GetCapability() == "" || !json.Valid([]byte(tc.GetArgumentsJson())) || !strings.HasPrefix(strings.TrimSpace(tc.GetArgumentsJson()), "{") {
			return errors.New("external loop supplied an invalid tool call")
		}
	}
	for _, b := range m.GetContent() {
		// UIContext、Card、Capture 与后台调用结果均由平台自己的入口产生。
		if b.GetText() == nil && b.GetMedia() == nil {
			return errors.New("external loop supplied platform-only content")
		}
		if b.GetMedia() != nil && (len(b.GetMedia().GetData()) > 0 || !strings.HasPrefix(b.GetMedia().GetUri(), "artifact://") || b.GetMedia().GetUri() == "artifact://") {
			return errors.New("external loop media must use an artifact reference")
		}
	}
	return nil
}
