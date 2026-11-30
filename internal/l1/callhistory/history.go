// Package callhistory 把通话播放事实呈现为入口 A 的模型上下文。
package callhistory

import (
	"fmt"

	v1 "yanshi/gen/yanshi/v1"
)

// EvidenceText 只用已持久化的播放下界说明打断。
func EvidenceText(f *v1.StreamEvidenceRecorded) string {
	if f.GetEvidenceVersion() != 1 || len(f.GetConfirmedSegments()) != 0 {
		return ""
	}
	switch f.GetEndReason() {
	case "interrupted", "speech_started":
	default:
		return ""
	}
	if !f.GetUpperUnknown() && f.PlayedThrough != nil && f.GetSampleRateHz() > 0 {
		seconds := float64(f.GetPlayedThrough()) / float64(f.GetSampleRateHz())
		return fmt.Sprintf("（语音回复被用户打断，已确认播放约 %.1f 秒，未播出的内容不计入对话）", seconds)
	}
	return "（语音回复被用户打断，未播出的内容不计入对话）"
}
