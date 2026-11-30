// Package callhistory 把通话播放事实呈现为入口 A 的模型上下文。
package callhistory

import (
	"fmt"
	"strings"
	"unicode/utf8"

	v1 "yanshi/gen/yanshi/v1"
	"yanshi/internal/model"
	"yanshi/internal/realtime"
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

// CallPlaybackLabel 是新助手转写的播放标记，历史转写前缀保持不变。
func CallPlaybackLabel(t *v1.CallTranscript) string {
	if t.GetRole() != "assistant" {
		return ""
	}
	switch t.GetPlayback() {
	case v1.CallTranscript_PLAYBACK_CONFIRMED:
		return "（播放已确认）"
	case v1.CallTranscript_PLAYBACK_UNVERIFIED:
		return "（播放未确认）"
	}
	return ""
}

// CallTranscriptText 把 Call 中的一句话呈现为给模型看的文本（docs/design/m3-call.md §4）：
// 通话内容以用户消息的形式进入上下文，前缀注明来自语音通话与说话的一方。
func CallTranscriptText(t *v1.CallTranscript) string {
	who := "用户"
	if t.GetRole() == "assistant" {
		who = "语音助手"
	}
	text := t.GetText()
	if t.GetInterrupted() {
		text += "……（被用户打断）"
	}
	return fmt.Sprintf("[语音通话] %s%s：%s", who, CallPlaybackLabel(t), text)
}

// FromCallNote 附在 Call 中派生的任务之后（docs/design/m3-call.md §5）：任务由通话中的语音助手转述，
// 最终回复会被朗读给用户。
const FromCallNote = "\n[这条任务由语音通话中的语音助手转述，你的最终回复会被朗读给用户：用一两句口语说出结果，不要用 Markdown、列表、表格或链接；细节已经保存在对话中时，提一句即可]"

const FromCallSpeaker = "[语音助手转述的任务]"

const maxHistoryTurns = 20

// RecentTurns 是放入语音模型上下文的近期对话：用户的输入、助手的回复与之前通话中的话（不含调用与结果），
// 每句至多 300 字。之前的对话被压缩过时，以摘要开头。
func RecentTurns(events []*v1.Event, compaction *v1.ContextCompacted) []realtime.Turn {
	clip := func(s string) string {
		s = strings.TrimSpace(s)
		if utf8.RuneCountInString(s) > 300 {
			s = string([]rune(s)[:300]) + "……"
		}
		return s
	}
	var turns []realtime.Turn
	add := func(role, text string) {
		if text = clip(text); text != "" {
			turns = append(turns, realtime.Turn{Role: role, Text: text})
		}
	}
	for _, e := range events {
		switch p := e.GetPayload().(type) {
		case *v1.Event_RunRequested:
			if p.RunRequested.GetFromCall() == "" {
				add("user", model.Text(p.RunRequested.GetInput()))
			}
		case *v1.Event_Steered:
			if p.Steered.GetFromCall() == "" {
				add("user", model.Text(p.Steered.GetInput()))
			}
		case *v1.Event_AssistantMessage:
			add("assistant", model.Text(p.AssistantMessage.GetContent()))
		case *v1.Event_CallTranscript:
			add(p.CallTranscript.GetRole(), CallPlaybackLabel(p.CallTranscript)+p.CallTranscript.GetText())
		case *v1.Event_StreamEvidenceRecorded:
			add("user", EvidenceText(p.StreamEvidenceRecorded))
		}
	}
	if len(turns) > maxHistoryTurns {
		turns = turns[len(turns)-maxHistoryTurns:]
	}
	if compaction != nil {
		turns = append([]realtime.Turn{{Role: "user", Text: "（之前对话的摘要）" + clip(model.Text(compaction.GetSummary()))}}, turns...)
	}
	return turns
}
