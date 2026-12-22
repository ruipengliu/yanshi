package runtime

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	v1 "github.com/ruipengliu/yanshi/api/yanshi/v1"
	"yanshi/internal/capability/capname"
	"yanshi/internal/model"
	"yanshi/internal/session"
)

// tainted 也用于 schedule 与 taint_gated MCP 的现行闸门。
func tainted(st *session.State) bool { return st.MemoryWriteTainted() }

// memoryGate 兜住没有披露评估器的旧装配。
func memoryGate(st *session.State, call *v1.ToolCall, bound bool) bool {
	return call.GetCapability() == capname.MemorySaveCapability && !bound && tainted(st)
}

func memoryApprovalSummary(st *session.State, call *v1.ToolCall) string {
	var in struct {
		Content string `json:"content"`
	}
	if json.Unmarshal([]byte(call.GetArgumentsJson()), &in) != nil || strings.TrimSpace(in.Content) == "" {
		return "" // 参数无效时沿用调用摘要
	}
	summary, _ := model.Truncate(in.Content, 200)
	if slices.ContainsFunc(st.Pieces(), func(p session.Piece) bool { return p.From == session.FromSchedule }) {
		return fmt.Sprintf("助手想记住：%s（这条信息没有绑定到本轮已核验的原话，需要你确认）", summary)
	}
	return fmt.Sprintf("助手想记住：%s（需要你确认）", summary)
}
